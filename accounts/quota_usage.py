"""Native subscription quota adapter for Antigravity CLI (``agy -p /usage``).

Bridges AGY's official zero-turn JSON receipt into Hermes's ``AccountUsageSnapshot``
contract (``agent/account_usage.py``) and formats an always-visible compact summary for
the model picker group subtitle (``model.options`` ``warning``), bypassing the desktop
chip's 20%-remaining alert threshold while keeping the normal ``usage.windows`` telemetry.
"""

from __future__ import annotations

import json
import logging
import os
import signal
import subprocess
import sys
import threading
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Optional

logger = logging.getLogger(__name__)

#: Cache a successful ``agy -p /usage`` read for 5 minutes so picker opens do not respawn CLI.
QUOTA_CACHE_TTL_S = 300.0
#: Cache failures briefly to avoid hammering a signed-out or wedged CLI.
QUOTA_FAILURE_TTL_S = 60.0
#: Strictly below ``agent.account_usage.PLUGIN_USAGE_HOOK_DEADLINE_S`` (10.0 s).
PROBE_TIMEOUT_S = 8.5

_lock = threading.Lock()
_cache: dict[tuple[str, ...], tuple[float, Any]] = {}
_inflight: dict[tuple[str, str], threading.Event] = {}
_generation = 0


def _drop_host_legacy_slot() -> None:
    """Clear the host's identity-less 900s slot so an account switch never mislabels."""
    mod = sys.modules.get("agent.account_usage_cache")
    if mod is None:
        return
    try:
        with mod._lock:
            for slug in ("agy-acp", "antigravity-native"):
                mod._snapshots.pop(mod._key(slug, None, None), None)
                mod._last_try.pop(mod._key(slug, None, None), None)
    except Exception:
        pass


def invalidate() -> None:
    """Clear the cached quota snapshots across all routes."""
    global _generation
    with _lock:
        _generation += 1
        _cache.clear()
    _drop_host_legacy_slot()


def _probe_system_groups(binary: str, timeout: float = PROBE_TIMEOUT_S) -> list[dict[str, Any]]:
    from .quota_windows import windows

    env = {
        k: os.environ[k]
        for k in (
            "HOME", "USER", "LOGNAME", "LANG", "TMPDIR",
            "HTTPS_PROXY", "HTTP_PROXY", "ALL_PROXY", "NO_PROXY",
            "https_proxy", "http_proxy", "all_proxy", "no_proxy",
        )
        if k in os.environ
    }
    env["PATH"] = "/usr/bin:/bin:/usr/sbin:/sbin:/opt/homebrew/bin"
    cmd = [binary, "-p", "/usage", "--output-format", "json"]
    proc = subprocess.Popen(
        cmd,
        cwd=str(Path(binary).parent),
        env=env,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        close_fds=True,
        start_new_session=True,
    )
    try:
        raw, _ = proc.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        proc.communicate()
        raise ValueError("quota probe timed out") from None
    if proc.returncode or not raw or len(raw) > 1_000_000:
        raise ValueError("quota probe unavailable")
    return windows(json.loads(raw))


def _probe_managed_groups(home: Path, timeout: float = PROBE_TIMEOUT_S) -> list[dict[str, Any]]:
    from .account_runtime import _read
    from .quota_windows import windows

    raw = _read(home, ["-p", "/usage", "--output-format", "json"], timeout)
    return windows(json.loads(raw))


def _group_short_name(name: str) -> str:
    from .quota_windows import group_pool

    return {"gemini": "Gemini", "claude": "Claude/GPT", "argon": "Argon"}.get(
        group_pool({"name": name}), name.strip() or "Model")


def _window_label(group_short: str, window: str) -> str:
    mapping = {"5h": "5h", "weekly": "Weekly", "daily": "Daily"}
    suffix = mapping.get(window.strip().lower(), window.strip())
    return f"{group_short} {suffix}"


def _groups_to_snapshot(groups: list[dict[str, Any]], *, identity: str):
    from agent.account_usage import AccountUsageSnapshot, AccountUsageWindow, _parse_dt, _utc_now

    win_list: list[AccountUsageWindow] = []
    for group in groups:
        if not isinstance(group, dict):
            continue
        short = _group_short_name(str(group.get("name") or ""))
        entries = [w for w in (group.get("windows") or []) if isinstance(w, dict)]
        entries.sort(key=lambda w: (str(w.get("window") or "").lower() == "weekly", str(w.get("window") or "")))
        for entry in entries:
            if entry.get("disabled") is True:
                continue  # Hermes's generic usage-window contract has no paused state.
            remaining = entry.get("remaining")
            if type(remaining) not in (int, float) or not 0 <= float(remaining) <= 1:
                continue
            window_name = str(entry.get("window") or "").strip()
            if not window_name:
                continue
            used_percent = round(max(0.0, min(100.0, (1.0 - float(remaining)) * 100.0)), 1)
            reset_at = _parse_dt(entry.get("reset_at"))
            win_list.append(
                AccountUsageWindow(
                    label=_window_label(short, window_name),
                    used_percent=used_percent,
                    reset_at=reset_at,
                    scope="model",
                )
            )
    if not win_list:
        return None
    return AccountUsageSnapshot(
        provider="agy-acp",
        source="agy_cli",
        fetched_at=_utc_now(),
        title="Antigravity quota",
        windows=tuple(win_list),
        identity=identity,
    )


def _system_auth_fingerprint() -> str:
    """Stat fingerprint of system CLI auth files so external sign-in changes invalidate the cache."""
    base = Path.home() / ".gemini"
    parts = []
    for name in ("google_accounts.json", "oauth_creds.json"):
        p = base / name
        try:
            st = p.stat()
            parts.append(f"{st.st_mtime_ns}:{st.st_size}")
        except OSError:
            parts.append("")
    return "|".join(parts)


def _disk_groups(profile: str, account_id: str, *, is_system: bool) -> Optional[list[dict[str, Any]]]:
    """Read the bounded, identity-fenced, last successful receipt."""
    if not profile:
        return None
    path = Path(profile) / "cache" / "agy-quota-cache.json"
    try:
        if not path.is_file():
            return None
        raw = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            return None
        entry = raw.get("system" if is_system else account_id)
        if not isinstance(entry, dict):
            return None
        groups = entry.get("groups")
        checked_at = entry.get("checked_at")
        if not isinstance(groups, list) or not groups:
            return None
        now_ts = time.time()
        if not isinstance(checked_at, (int, float)) or (now_ts - float(checked_at)) > 7 * 86400:
            return None
        if is_system and entry.get("auth_fp") != _system_auth_fingerprint():
            return None
        return groups
    except Exception:
        return None


def group_crossed_reset(group, now=None):
    from agent.account_usage import _parse_dt

    ref = now or datetime.now(UTC)
    for w in group.get("windows") or ():
        if not isinstance(w, dict) or w.get("disabled") is True or w.get("remaining") == 1:
            continue
        reset = _parse_dt(w.get("reset_at"))
        if reset is not None and reset <= ref:
            return True
    return False


def _disk_groups_if_fresh(profile: str, account_id: str, *, is_system: bool) -> Optional[list[dict[str, Any]]]:
    groups = _disk_groups(profile, account_id, is_system=is_system)
    if groups and not any(group_crossed_reset(g) for g in groups if isinstance(g, dict)):
        return groups
    return None


def fetch_account_usage():
    """Return a cached or freshly probed ``AccountUsageSnapshot`` for the active default route."""
    from . import account_runtime, account_store, catalog

    binary = catalog._resolve_binary()
    if not binary:
        return None
    try:
        store = account_store.get_store()
        active_id, revision = store.active()
        profile = str(store.profile)
    except Exception:
        active_id, revision, profile = None, 0, ""
    try:
        account, home = account_runtime.route_for_turn({})
    except Exception:
        return None
    account_id = account or active_id or "system"
    route_tag = str(home) if home is not None else f"system:{_system_auth_fingerprint()}"
    key = (profile, binary, account_id, route_tag, str(revision))
    inflight_key = (profile, account_id)

    while True:
        now = time.monotonic()
        with _lock:
            cached = _cache.get(key)
            if cached is not None:
                at, snap = cached
                ttl = QUOTA_CACHE_TTL_S if snap is not None else QUOTA_FAILURE_TTL_S
                if now - at < ttl:
                    return snap
            wait_ev = _inflight.get(inflight_key)
            if wait_ev is None:
                my_ev = threading.Event()
                _inflight[inflight_key] = my_ev
                my_gen = _generation
                break
        wait_ev.wait(timeout=PROBE_TIMEOUT_S + 2.0)

    try:
        try:
            disk_groups = _disk_groups_if_fresh(profile, account_id, is_system=(home is None))
            if disk_groups is not None:
                groups = disk_groups
            elif home is not None:
                groups = _probe_managed_groups(Path(home))
            else:
                groups = _probe_system_groups(binary)
            snapshot = _groups_to_snapshot(groups, identity=account_id)
        except Exception as exc:
            logger.debug("AGY quota probe failed (%s): %s", account_id, exc)
            snapshot = None

        with _lock:
            if _generation == my_gen:
                _cache[key] = (time.monotonic(), snapshot)
        return snapshot
    finally:
        with _lock:
            if _inflight.get(inflight_key) is my_ev:
                _inflight.pop(inflight_key, None)
        my_ev.set()


def _compact_reset_countdown(reset_at: Optional[datetime], now: Optional[datetime] = None) -> str:
    if reset_at is None:
        return ""
    ref = now or datetime.now(UTC)
    if reset_at.tzinfo is None:
        reset_at = reset_at.replace(tzinfo=UTC)
    if ref.tzinfo is None:
        ref = ref.replace(tzinfo=UTC)
    secs = int((reset_at - ref).total_seconds())
    if secs <= 0:
        return ""
    days, rem = divmod(secs, 86400)
    hours, rem = divmod(rem, 3600)
    mins = rem // 60
    if days > 0:
        return f"{days}d{hours}h" if hours else f"{days}d"
    if hours > 0:
        return f"{hours}h{mins:02d}m" if mins else f"{hours}h"
    return f"{max(1, mins)}m"


def _remaining_pct(window: Any) -> Optional[int]:
    used = getattr(window, "used_percent", None)
    if used is None:
        return None
    try:
        return int(round(max(0.0, min(100.0, 100.0 - float(used)))))
    except (TypeError, ValueError):
        return None


def format_focus_note(focus, *, now=None):
    """Compact picker subtitle for the actual model only, using both reported clocks."""
    from agent.account_usage import _parse_dt
    from .quota_windows import _fraction

    if not focus.get("model"):
        return None
    if focus["status"] == "not_entitled":
        return "当前账号未开通该模型"
    if focus["status"] not in ("ok", "stale"):
        return "当前模型额度未知"
    group = focus["group"]
    labels = {"gemini": "Gemini", "claude": "Claude/GPT", "argon": "Argon"}
    label = labels[focus["pool"]]
    if focus["family"] != focus["pool"]:
        label += "（与 Argon 共用）"
    parts = []
    for w in sorted(group["windows"], key=lambda item: item["window"] == "weekly"):
        name = {"weekly": "周", "daily": "日"}.get(w["window"], w["window"])
        if w.get("disabled") is True:
            parts.append(f"{name} 暂停")
            continue
        rem = _fraction(w.get("remaining"))
        pct = round(100 * rem) if rem is not None else None
        value = "未知" if pct is None else "<1%" if rem > 0 and pct == 0 else f"{pct}%"
        cd = _compact_reset_countdown(_parse_dt(w.get("reset_at")), now=now)
        parts.append(f"{name} {value}" + (f"（{cd}重置）" if cd else ""))
    return f"{label} {' · '.join(parts)}" + (" · 上次" if focus["status"] == "stale" else "")


def cached_catalog_models(profile, account, home, *, revision=None):
    """Peek at the already-held account catalog; a cold/stale one is not negative evidence."""
    from . import catalog

    binary = catalog._resolve_binary()
    key = catalog._entry_key(binary, account, str(home) if home else None, profile=profile, revision=revision)
    with catalog._lock:
        _, names = catalog._cached(key, force_refresh=False)
    return tuple(names or ())


def cached_model_focus(profile, account, home, model, *, revision=None):
    from .quota_windows import resolve_focus

    groups = _disk_groups(profile, account, is_system=(account == "system"))
    models = cached_catalog_models(profile, account, home, revision=revision) if model else ()
    focus = resolve_focus(groups, model, catalog_models=models)
    if focus["status"] == "ok" and group_crossed_reset(focus["group"]):
        focus["status"] = "stale"
    return focus


def picker_focus_note(warning, *, model, scope, profile=None):
    """Reuse the receipt cache for the exact account selected by scoped_catalog."""
    from .account_store import get_store

    account = scope.get("account")
    if not model or not account or scope.get("scope") == "unknown":
        return warning
    store = get_store(profile)
    profile = str(store.profile)
    revision = None
    if scope.get("scope") == "default-account":
        active, revision = store.active()
        if account != (active or "system"):
            return warning
    home = store.account_home(account) if account != "system" else None
    note = format_focus_note(cached_model_focus(profile, account, home, model, revision=revision))
    return f"{warning} · {note}" if warning and note else note or warning


def format_picker_usage_note(
    snapshot: Any,
    existing_warning: Optional[str] = None,
    *,
    now: Optional[datetime] = None,
) -> Optional[str]:
    """Append compact 5h/weekly quota readout onto the AGY picker group subtitle."""
    base = (existing_warning or "").strip()
    ident = str(getattr(snapshot, "identity", "") or "").strip()
    if "本聊天绑定账号" in base:
        if not ident or ident == "system" or ident[:8] not in base:
            return base
    elif "本聊天使用系统登录" in base:
        if ident != "system":
            return base
    elif "未知" in base:
        return base
    elif "新聊天默认账号" in base and "（" in base:
        if not ident or ident == "system" or ident[:8] not in base:
            return base
    elif ident:
        try:
            from . import account_store

            store = account_store.get_store()
            if store.exists:
                active_acct = store.active()[0] or "system"
                if ident != active_acct:
                    return base or None
            elif store.managed_only:
                return base or None
        except Exception:
            pass

    windows = list(getattr(snapshot, "windows", ()) or ())
    if not windows:
        return base or None

    gem_5h = gem_weekly = cg_5h = cg_weekly = None
    for w in windows:
        label = str(getattr(w, "label", "") or "").lower()
        if "gemini" in label:
            if "5h" in label and gem_5h is None:
                gem_5h = w
            elif "weekly" in label and gem_weekly is None:
                gem_weekly = w
        elif ("claude" in label or "gpt" in label):
            if "5h" in label and cg_5h is None:
                cg_5h = w
            elif "weekly" in label and cg_weekly is None:
                cg_weekly = w

    parts: list[str] = []
    if gem_5h is not None and (rem := _remaining_pct(gem_5h)) is not None:
        cd = _compact_reset_countdown(getattr(gem_5h, "reset_at", None), now=now)
        parts.append(f"Gemini 5h {rem}%（{cd}重置）" if cd else f"Gemini 5h {rem}%")
    if gem_weekly is not None and (rem := _remaining_pct(gem_weekly)) is not None:
        parts.append(f"周 {rem}%")

    if cg_5h is not None and (rem := _remaining_pct(cg_5h)) is not None and rem < 100:
        cd = _compact_reset_countdown(getattr(cg_5h, "reset_at", None), now=now)
        parts.append(f"Claude/GPT 5h {rem}%（{cd}重置）" if cd else f"Claude/GPT 5h {rem}%")
    elif cg_weekly is not None and (rem := _remaining_pct(cg_weekly)) is not None and rem < 100:
        parts.append(f"Claude/GPT 周 {rem}%")

    if not parts:
        for w in windows[:2]:
            rem = _remaining_pct(w)
            label = str(getattr(w, "label", "") or "").strip()
            if rem is not None and label:
                parts.append(f"{label} {rem}%")

    if not parts:
        return base or None

    suffix = " · ".join(parts)
    return f"{base} · {suffix}" if base else suffix
