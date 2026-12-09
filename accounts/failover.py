"""Predictive pre-handoff, 2-tier peer failover, and verification alerting."""

from __future__ import annotations

import json
import logging
import math
import re
import threading
import time
from typing import Any, Callable

from . import quota_windows

logger = logging.getLogger(__name__)

_VERIFY_ALERT_COOLDOWN_S = 15 * 60.0
_notify_lock = threading.Lock()
_verify_notify_at: dict[str, float] = {}

_URL_RE = re.compile(r"https?://\S+", re.IGNORECASE)
_SECRET_RE = re.compile(
    r"(?:Bearer\s+[A-Za-z0-9._-]+|ya29\.[A-Za-z0-9._-]+|sk-[A-Za-z0-9._-]+)",
    re.IGNORECASE,
)


def model_family_for(model: str | None) -> str:
    """Normalize *model* into a quota family key matching ``accounts/quota_windows.py``."""
    fam = quota_windows.model_family(model)
    return fam if fam else "*"


def _finite_positive(val: Any) -> float | None:
    if isinstance(val, bool) or not isinstance(val, (int, float)):
        return None
    f = float(val)
    if not math.isfinite(f) or f <= 0:
        return None
    return f


_NON_VALIDATION_ERROR_CODES = frozenset({
    "timeout",
    "timed_out",
    "transient_network",
    "network",
    "cancelled",
    "canceled",
    "rate_limited",
    "quota_exhausted",
    "resource_exhausted",
    "process_error",
    "spawn_error",
})

_GENERIC_TURN_CODES = frozenset({
    "",
    "unknown",
    "internal",
    "internal_error",
    "server_error",
    "acp_error",
    "turn_failed",
    "verification_required",
    "auth",
    "permission_denied",
    "forbidden",
})


def _turn_compatible_with_relay_validation(code_low: str, text_low: str) -> bool:
    """Reject relay VALIDATION_REQUIRED attribution when the turn itself failed locally/unrelatedly."""
    if code_low in _NON_VALIDATION_ERROR_CODES:
        return False
    if any(
        tok in text_low
        for tok in (
            "timeout",
            "timed out",
            "econnreset",
            "econnrefused",
            "connection reset",
            "connection refused",
            "broken pipe",
            "proxy",
            "407",
            "429",
            "too many requests",
            "rate limit",
            "quota exceeded",
            "resource_exhausted",
            "sandbox",
            "enoent",
            "sigkill",
            "sigterm",
        )
    ):
        return False
    combined = f"{code_low} {text_low}".strip()
    if any(
        tok in combined
        for tok in ("403", "forbidden", "permission", "validation", "verification", "verify your account")
    ):
        return True
    if not text_low:
        return code_low in _GENERIC_TURN_CODES
    if code_low in _GENERIC_TURN_CODES:
        return any(
            tok in text_low
            for tok in ("403", "permission", "verification", "validation", "failed", "forbidden", "denied")
        )
    return False


def _turn_is_local_proxy_or_transport_error(code_low: str, text_low: str) -> bool:
    """Return True when the turn's own error is a local proxy (407) or transport/timeout failure."""
    turn_blob = f"{code_low} {text_low}"
    return bool(
        re.search(r"(?<!\d)407(?!\d)", turn_blob)
        or any(tok in turn_blob for tok in (
            "proxy",
            "timeout",
            "timed out",
            "connection refused",
            "connection reset",
            "broken pipe",
            "econnrefused",
            "econnreset",
            "dns",
            "unreachable",
            "transient_network",
            "probe_timeout",
        ))
    )


def classify_failure(
    *,
    error_code: str | None = None,
    error_text: str | None = None,
    relay_telemetry: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Classify a turn failure, preferring explicitly correlated ``relay_telemetry['last_error']``."""
    le: dict[str, Any] | None = None
    tel_correlated = False
    if (
        isinstance(relay_telemetry, dict)
        and relay_telemetry.get("correlated") is True
        and relay_telemetry.get("ambiguous") is not True
        and isinstance(relay_telemetry.get("last_error"), dict)
    ):
        tel_correlated = True
        le = relay_telemetry["last_error"]

    http_status: int | None = None
    reason = ""
    retry_after_s: float | None = None

    if le is not None:
        raw_status = le.get("http_status")
        if not isinstance(raw_status, bool) and isinstance(raw_status, (int, float)):
            http_status = int(raw_status)
        reason = str(le.get("error_reason") or "").strip()
        retry_after_s = _finite_positive(le.get("retry_after_s"))
        if retry_after_s is not None:
            retry_after_s = max(5.0, min(86400.0, retry_after_s))

    code_str = str(error_code or "").strip()
    text_str = str(error_text or "").strip()

    reason_low = reason.lower()
    code_low = code_str.lower()
    text_low = text_str.lower()

    # Never let relay telemetry (401/403/429) override a local proxy 407 or timeout/transport failure.
    if _turn_is_local_proxy_or_transport_error(code_low, text_low):
        return {
            "category": "transient_network",
            "cooldown_seconds": 30,
            "retryable_on_peer": False,
            "mark_verification": False,
            "error_code": "transient_network",
        }
    combined_low = " ".join(p for p in (reason_low, code_low, text_low) if p)
    turn_combined_low = " ".join(p for p in (code_low, text_low) if p)

    # 1. Structured telemetry first when present
    if le is not None:
        is_relay_validation = (
            "validation_required" in reason_low
            or "verification_required" in reason_low
            or "verification required" in reason_low
            or "needs_verification" in reason_low
            or "verify your account" in reason_low
            or (
                http_status == 403
                and any(tok in combined_low for tok in ("validation", "verification", "verify your account"))
            )
        )
        if is_relay_validation and tel_correlated is not False and _turn_compatible_with_relay_validation(code_low, text_low):
            return {
                "category": "verification_required",
                "cooldown_seconds": 0,
                "retryable_on_peer": True,
                "mark_verification": True,
                "error_code": "verification_required",
            }

        if http_status == 401 or "unauthenticated" in reason_low or reason_low in ("auth", "unauthorized", "invalid_grant"):
            return {
                "category": "auth",
                "cooldown_seconds": 600,
                "retryable_on_peer": True,
                "mark_verification": False,
                "error_code": "auth",
            }

        if (
            "resource_exhausted" in reason_low
            or "quota_exhausted" in reason_low
            or "quota" in reason_low
            or (
                http_status == 429
                and ("resource_exhausted" in combined_low or "quota_exhausted" in combined_low)
            )
        ):
            return {
                "category": "quota_exhausted",
                "cooldown_seconds": retry_after_s if retry_after_s is not None else 900,
                "retryable_on_peer": True,
                "mark_verification": False,
                "error_code": "quota_exhausted",
            }

        if http_status == 429 or "rate_limit" in reason_low or "rate limit" in reason_low:
            return {
                "category": "rate_limited",
                "cooldown_seconds": retry_after_s if retry_after_s is not None else 120,
                "retryable_on_peer": True,
                "mark_verification": False,
                "error_code": "rate_limited",
            }

        if (
            (http_status is not None and 500 <= http_status <= 599)
            or "upstream_5xx" in reason_low
            or any(tok in reason_low for tok in ("transient", "timeout", "network", "unavailable", "internal", "bad_gateway"))
        ):
            return {
                "category": "transient_network",
                "cooldown_seconds": 30,
                "retryable_on_peer": False,
                "mark_verification": False,
                "error_code": "transient_network",
            }

    # 2. Text / error_code fallback
    if (
        "proxy" not in text_low
        and "407" not in text_low
        and (
            "validation_required" in turn_combined_low
            or "verification_required" in turn_combined_low
            or "verification required" in turn_combined_low
            or "needs_verification" in turn_combined_low
            or "verify your account" in turn_combined_low
        )
    ):
        return {
            "category": "verification_required",
            "cooldown_seconds": 0,
            "retryable_on_peer": True,
            "mark_verification": True,
            "error_code": "verification_required",
        }

    if (
        code_low in ("401", "unauthenticated", "auth", "unauthorized", "invalid_grant")
        or "unauthenticated" in turn_combined_low
        or "http 401" in turn_combined_low
        or "invalid_grant" in turn_combined_low
    ):
        return {
            "category": "auth",
            "cooldown_seconds": 600,
            "retryable_on_peer": True,
            "mark_verification": False,
            "error_code": "auth",
        }

    if (
        "resource_exhausted" in turn_combined_low
        or "quota_exhausted" in turn_combined_low
        or "quota exceeded" in turn_combined_low
        or "limit reached" in turn_combined_low
    ):
        return {
            "category": "quota_exhausted",
            "cooldown_seconds": retry_after_s if retry_after_s is not None else 900,
            "retryable_on_peer": True,
            "mark_verification": False,
            "error_code": "quota_exhausted",
        }

    if (
        code_low in ("429", "rate_limited", "rate_limit")
        or "rate_limited" in turn_combined_low
        or "rate limit" in turn_combined_low
        or "too many requests" in turn_combined_low
        or re.search(r"\b429\b", turn_combined_low) is not None
    ):
        return {
            "category": "rate_limited",
            "cooldown_seconds": retry_after_s if retry_after_s is not None else 120,
            "retryable_on_peer": True,
            "mark_verification": False,
            "error_code": "rate_limited",
        }

    if (
        "upstream_5xx" in turn_combined_low
        or "transient" in turn_combined_low
        or re.search(r"\b50[0234]\b", turn_combined_low) is not None
        or any(tok in turn_combined_low for tok in ("timeout", "timed out", "connection reset", "econnreset", "network"))
    ):
        return {
            "category": "transient_network",
            "cooldown_seconds": 30,
            "retryable_on_peer": False,
            "mark_verification": False,
            "error_code": "transient_network",
        }

    return {
        "category": "unknown",
        "cooldown_seconds": 30,
        "retryable_on_peer": False,
        "mark_verification": False,
        "error_code": "unknown",
    }


def _norm_aid(account_id: str | None) -> str:
    if account_id is None:
        return "system"
    cleaned = str(account_id).strip().lower()
    if not cleaned or cleaned == "system":
        return "system"
    return cleaned


def _extract_family_remaining_pct(entry: Any, model_family: str) -> float | None:
    if entry is None:
        return None
    if not isinstance(entry, bool) and isinstance(entry, (int, float)):
        val = float(entry)
        return val if math.isfinite(val) else None
    if not isinstance(entry, dict):
        return None

    # Direct mapping: {"gemini": 80.0, "claude": 50.0}
    for container in (entry, entry.get("families") if isinstance(entry.get("families"), dict) else None):
        if not isinstance(container, dict):
            continue
        direct = container.get(model_family)
        if not isinstance(direct, bool) and isinstance(direct, (int, float)):
            val = float(direct)
            if math.isfinite(val):
                return val

    # Raw quota snapshot: {"groups": [{"name": ..., "windows": [{"remaining": 0.8}]}]}
    groups = entry.get("groups")
    if isinstance(groups, list):
        target_pool = None if model_family == "*" else model_family
        vals: list[float] = []
        for g in groups:
            if not isinstance(g, dict):
                continue
            pool = quota_windows.group_pool(g)
            if target_pool is not None:
                matches_pool = (pool == target_pool) or (
                    target_pool == "argon"
                    and pool == "gemini"
                    and quota_windows._argon_shared(g)
                )
                if not matches_pool:
                    continue
            for w in g.get("windows") or ():
                if not isinstance(w, dict):
                    continue
                if w.get("disabled") is True:
                    vals.append(0.0)
                    continue
                rem = quota_windows._fraction(w.get("remaining"))
                if rem is not None:
                    vals.append(float(rem) * 100.0)
        if vals:
            return min(vals)
    return None


def pick_failover_candidate(
    store: Any,
    *,
    current_account_id: str,
    model_family: str,
    quota_by_account: dict[str, Any] | None = None,
    min_remaining_pct: float = 20.0,
    now: float | None = None,
) -> str | None:
    """Deterministically pick the best healthy peer account (never round-robin)."""
    ts = float(now) if now is not None else time.time()
    cur_id = _norm_aid(current_account_id)
    fam = (model_family or "*").strip().lower() or "*"
    quota_map = quota_by_account if isinstance(quota_by_account, dict) else {}

    current_hard_blocked = not store.is_account_available(cur_id, fam, now=ts)

    candidates: list[tuple[int, float, str]] = []
    meta_list = store.accounts_meta() if hasattr(store, "accounts_meta") else [
        {"id": a["id"], "priority": 0, "enabled": True} for a in store.accounts()
    ]
    for row in meta_list:
        aid = _norm_aid(row.get("id"))
        if aid == cur_id:
            continue
        if not row.get("enabled", True):
            continue
        if not store.is_account_available(aid, fam, now=ts):
            continue
        rem_pct = _extract_family_remaining_pct(quota_map.get(aid), fam)
        if rem_pct is not None:
            if rem_pct <= 0.0:
                continue
            if rem_pct < min_remaining_pct and not current_hard_blocked:
                continue
        priority = int(row.get("priority") or 0)
        sort_rem = rem_pct if rem_pct is not None else -1.0
        candidates.append((-priority, -sort_rem, aid))

    # 'system' is eligible ONLY when not managed_only and no system identity drift
    if cur_id != "system" and not getattr(store, "managed_only", False):
        drift_fn = getattr(store, "system_drift", None)
        drifted = bool(drift_fn().get("drifted")) if callable(drift_fn) else False
        if not drifted and store.is_account_available("system", fam, now=ts):
            rem_pct = _extract_family_remaining_pct(quota_map.get("system"), fam)
            ok = True
            if rem_pct is not None:
                if rem_pct <= 0.0:
                    ok = False
                elif rem_pct < min_remaining_pct and not current_hard_blocked:
                    ok = False
            if ok:
                sort_rem = rem_pct if rem_pct is not None else -1.0
                candidates.append((0, -sort_rem, "system"))

    if not candidates:
        return None
    candidates.sort()
    return candidates[0][2]


def _default_handoff(
    store: Any,
    hermes_session_id: str,
    candidate_id: str,
) -> dict[str, Any]:
    from . import session_handoff

    dst = None if candidate_id == "system" else candidate_id
    return session_handoff.handoff_session(
        store.profile,
        hermes_session_id,
        dst,
        store=store,
    )


def _run_candidate_handoff(
    *,
    store: Any,
    hermes_session_id: str,
    agy_session_id: str | None,
    from_account_id: str,
    candidate_id: str,
    model_family: str,
    handoff_fn: Callable[..., dict[str, Any]] | None,
    extra_success: dict[str, Any] | None = None,
    failure_id_key: str = "failed_account_id",
    context_label: str = "peer failover",
) -> dict[str, Any]:
    target_home = None
    try:
        target_home = None if candidate_id == "system" else store.account_home(candidate_id)
        if agy_session_id:
            if handoff_fn is not None:
                handoff_res = handoff_fn(
                    store.profile,
                    hermes_session_id,
                    None if candidate_id == "system" else candidate_id,
                    store=store,
                )
            else:
                handoff_res = _default_handoff(store, hermes_session_id, candidate_id)
            out: dict[str, Any] = {
                "switched": True,
                "mode": "handoff",
                "from_account_id": from_account_id,
                "target_account_id": candidate_id,
                "target_home": target_home,
                "model_family": model_family,
                "handoff": handoff_res,
            }
        else:
            out = {
                "switched": True,
                "mode": "fresh_route",
                "from_account_id": from_account_id,
                "target_account_id": candidate_id,
                "target_home": target_home,
                "model_family": model_family,
                "handoff": None,
            }
        if extra_success:
            out.update(extra_success)
        return out
    except Exception as exc:
        if getattr(exc, "applied", False) is True:
            logger.warning(
                "agy %s committed with post-commit warning (%s -> %s): %s",
                context_label,
                from_account_id[:12],
                candidate_id[:12],
                exc,
            )
            out = {
                "switched": True,
                "mode": "handoff",
                "from_account_id": from_account_id,
                "target_account_id": candidate_id,
                "target_home": target_home,
                "model_family": model_family,
                "handoff": None,
                "handoff_warning": "post_commit_cleanup_failed",
                "ledger_pending": bool(getattr(exc, "ledger_pending", False)),
            }
            if extra_success:
                out.update(extra_success)
            return out
        logger.warning(
            "agy %s failed (%s -> %s): %s",
            context_label,
            from_account_id[:12],
            candidate_id[:12],
            exc,
        )
        return {
            "switched": False,
            "reason": f"handoff_failed:{type(exc).__name__}",
            failure_id_key: from_account_id,
            "model_family": model_family,
        }


def maybe_predictive_pre_handoff(
    *,
    store: Any,
    hermes_session_id: str,
    agy_session_id: str | None,
    current_account_id: str,
    model: str | None,
    quota_by_account: dict[str, Any] | None = None,
    low_threshold_pct: float = 5.0,
    handoff_fn: Callable[..., dict[str, Any]] | None = None,
    now: float | None = None,
) -> dict[str, Any]:
    """Pre-emptively hand off before a turn if current account is blocked or <5% quota."""
    ts = float(now) if now is not None else time.time()
    fam = model_family_for(model)
    cur_id = _norm_aid(current_account_id)
    quota_map = quota_by_account if isinstance(quota_by_account, dict) else {}

    unavailable = not store.is_account_available(cur_id, fam, now=ts)
    cur_rem = _extract_family_remaining_pct(quota_map.get(cur_id), fam)
    low_quota = cur_rem is not None and 0.0 <= cur_rem < low_threshold_pct

    if not unavailable and not low_quota:
        return {
            "switched": False,
            "reason": "current_healthy",
            "account_id": cur_id,
            "model_family": fam,
        }

    candidate = pick_failover_candidate(
        store,
        current_account_id=cur_id,
        model_family=fam,
        quota_by_account=quota_map,
        now=ts,
    )
    if candidate is None:
        return {
            "switched": False,
            "reason": "no_healthy_candidate",
            "account_id": cur_id,
            "model_family": fam,
        }

    trigger_reason = "unavailable" if unavailable else "low_quota"
    return _run_candidate_handoff(
        store=store,
        hermes_session_id=hermes_session_id,
        agy_session_id=agy_session_id,
        from_account_id=cur_id,
        candidate_id=candidate,
        model_family=fam,
        handoff_fn=handoff_fn,
        extra_success={"reason": trigger_reason},
        failure_id_key="account_id",
        context_label="predictive pre-handoff",
    )


def try_peer_failover(
    *,
    store: Any,
    hermes_session_id: str,
    agy_session_id: str | None,
    failed_account_id: str,
    model: str | None,
    failure_info: dict[str, Any],
    quota_by_account: dict[str, Any] | None = None,
    already_switched: bool = False,
    handoff_fn: Callable[..., dict[str, Any]] | None = None,
    now: float | None = None,
) -> dict[str, Any]:
    """Record failure health in *store* and perform at most 1 peer failover."""
    ts = float(now) if now is not None else time.time()
    fam = model_family_for(model)
    failed_id = _norm_aid(failed_account_id)
    info = failure_info if isinstance(failure_info, dict) else {}

    if info.get("mark_verification"):
        store.mark_verification_required(failed_id, now=ts)
    else:
        secs = float(info.get("cooldown_seconds") or 30.0)
        reason = str(info.get("category") or "error")
        err_code = info.get("error_code")
        store.mark_cooldown(
            failed_id,
            fam,
            seconds=secs,
            reason=reason,
            error_code=str(err_code) if err_code is not None else None,
            now=ts,
        )

    if already_switched:
        return {
            "switched": False,
            "reason": "already_switched",
            "failed_account_id": failed_id,
            "model_family": fam,
        }
    if not info.get("retryable_on_peer"):
        return {
            "switched": False,
            "reason": "not_retryable_on_peer",
            "failed_account_id": failed_id,
            "model_family": fam,
        }

    candidate = pick_failover_candidate(
        store,
        current_account_id=failed_id,
        model_family=fam,
        quota_by_account=quota_by_account,
        now=ts,
    )
    if candidate is None:
        return {
            "switched": False,
            "reason": "no_healthy_candidate",
            "failed_account_id": failed_id,
            "model_family": fam,
        }

    return _run_candidate_handoff(
        store=store,
        hermes_session_id=hermes_session_id,
        agy_session_id=agy_session_id,
        from_account_id=failed_id,
        candidate_id=candidate,
        model_family=fam,
        handoff_fn=handoff_fn,
        failure_id_key="failed_account_id",
        context_label="peer failover",
    )


def _safe_short_account_id(account_id: str | None) -> str:
    aid = _norm_aid(account_id)
    if aid == "system":
        return "system"
    cleaned = re.sub(r"[^a-z0-9_-]", "", aid)
    return cleaned[:8] if cleaned else "unknown"


def notify_verification_required(
    account_id: str,
    label: str = "",
    *,
    switched: bool = False,
    target_account_id: str | None = None,
    platform: str | None = None,
    session_id: str | None = None,
    now: float | None = None,
) -> bool:
    """Best-effort, atomically rate-limited (15 min per account) Conduit verification alert."""
    del label, platform
    aid = _norm_aid(account_id)
    ts = float(now) if now is not None else time.time()

    with _notify_lock:
        last_ts = _verify_notify_at.get(aid)
        if last_ts is not None and (ts - last_ts) < _VERIFY_ALERT_COOLDOWN_S:
            return False
        _verify_notify_at[aid] = ts

    short_src = _safe_short_account_id(aid)
    title = "AGY 账号需要验证"
    if switched:
        if target_account_id:
            short_dst = _safe_short_account_id(target_account_id)
            body = (
                f"AGY 账号 {short_src} 触发 Verification Required，"
                f"已切换至备用 AGY 账号 {short_dst}，请在桌面端 AGY 面板复检"
            )
        else:
            body = (
                f"AGY 账号 {short_src} 触发 Verification Required，"
                "已切换至备用 AGY 账号，请在桌面端 AGY 面板复检"
            )
    else:
        body = (
            f"AGY 账号 {short_src} 触发 Verification Required，"
            "暂无可用备用 AGY 账号（已交由回退链路处理），请在桌面端 AGY 面板复检"
        )
    key = f"agy-verify-{short_src}"

    try:
        from tools.registry import registry
    except Exception:
        with _notify_lock:
            if _verify_notify_at.get(aid) == ts:
                if last_ts is None:
                    _verify_notify_at.pop(aid, None)
                else:
                    _verify_notify_at[aid] = last_ts
        return False

    try:
        raw_res = registry.dispatch(
            "conduit_notify",
            {"title": title, "body": body, "key": key},
            session_id=session_id,
        )
    except Exception:
        return False

    if isinstance(raw_res, str):
        try:
            parsed = json.loads(raw_res)
            if isinstance(parsed, dict) and (parsed.get("error") or parsed.get("ok") is False):
                return False
        except Exception:
            pass
    elif isinstance(raw_res, dict):
        if raw_res.get("error") or raw_res.get("ok") is False:
            return False

    return True


def _reset_notify_cooldowns_for_tests() -> None:
    """Clear in-memory alert cooldown state (test helper)."""
    with _notify_lock:
        _verify_notify_at.clear()
