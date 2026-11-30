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
_cache: dict[tuple[str, str, str], tuple[float, Any]] = {}


def invalidate() -> None:
    """Clear the cached quota snapshots across all routes."""
    with _lock:
        _cache.clear()


def _probe_system_groups(binary: str, timeout: float = PROBE_TIMEOUT_S) -> list[dict[str, Any]]:
    from .quota_windows import windows

    env = {
        k: os.environ[k]
        for k in ("HOME", "USER", "LOGNAME", "LANG", "TMPDIR", "HTTPS_PROXY", "HTTP_PROXY", "ALL_PROXY", "NO_PROXY")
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
    lower = name.lower()
    if "gemini" in lower:
        return "Gemini"
    if "claude" in lower or "gpt" in lower:
        return "Claude/GPT"
    return name.strip() or "Model"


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


def fetch_account_usage():
    """Return a cached or freshly probed ``AccountUsageSnapshot`` for the active default route."""
    from . import account_runtime, catalog

    binary = catalog._resolve_binary()
    if not binary:
        return None
    try:
        account, home = account_runtime.route_for_turn({})
    except Exception:
        return None
    account_id = account or "system"
    key = (binary, account_id, str(home) if home is not None else "system")
    now = time.monotonic()

    with _lock:
        cached = _cache.get(key)
        if cached is not None:
            at, snap = cached
            ttl = QUOTA_CACHE_TTL_S if snap is not None else QUOTA_FAILURE_TTL_S
            if now - at < ttl:
                return snap

    try:
        if home is not None:
            groups = _probe_managed_groups(Path(home))
        else:
            groups = _probe_system_groups(binary)
        snapshot = _groups_to_snapshot(groups, identity=account_id)
    except Exception as exc:
        logger.debug("AGY quota probe failed (%s): %s", account_id, exc)
        snapshot = None

    with _lock:
        _cache[key] = (time.monotonic(), snapshot)
    return snapshot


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
