"""Persisted plugin preferences and account tiers stored in ``<profile>/cache/agy-prefs.json``."""

from __future__ import annotations

import json
import os
from pathlib import Path
import re
import threading
from typing import Any

VALID_SUBAGENT_MODES = ("acp", "hermes")
DEFAULT_SUBAGENT_MODE = "acp"
VALID_ACCOUNT_TIERS = ("", "free", "pro", "ultra")
_ACCOUNT_ID_RE = re.compile(r"^[0-9a-f]{32}$")
_PREFS_LOCK = threading.Lock()


def _prefs_path(profile_dir: str | Path) -> Path:
    return Path(profile_dir).resolve() / "cache" / "agy-prefs.json"


def _read_prefs_unlocked(path: Path) -> dict[str, Any]:
    if not path.is_file():
        return {}
    try:
        loaded = json.loads(path.read_text(encoding="utf-8"))
        return loaded if isinstance(loaded, dict) else {}
    except Exception:
        return {}


def _write_prefs_unlocked(path: Path, data: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.{threading.get_ident()}.tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    try:
        os.chmod(tmp, 0o600)
    except OSError:
        pass
    os.replace(tmp, path)


def get_subagent_mode(profile_dir: str | Path | None = None) -> str:
    """Read persisted subagent mode (``'acp'`` or ``'hermes'``); defaults to ``'acp'``."""
    try:
        if profile_dir is None:
            from hermes_constants import get_hermes_home
            profile_dir = get_hermes_home()
        raw = _read_prefs_unlocked(_prefs_path(profile_dir))
        val = str(raw.get("subagent_mode") or "").strip().lower()
        return val if val in VALID_SUBAGENT_MODES else DEFAULT_SUBAGENT_MODE
    except Exception:
        return DEFAULT_SUBAGENT_MODE


def set_subagent_mode(profile_dir: str | Path, mode: str) -> str:
    """Persist ``subagent_mode`` atomically under ``<profile>/cache/agy-prefs.json``."""
    val = str(mode or "").strip().lower()
    if val not in VALID_SUBAGENT_MODES:
        raise ValueError(f"invalid subagent_mode: {mode!r}")
    path = _prefs_path(profile_dir)
    with _PREFS_LOCK:
        data = _read_prefs_unlocked(path)
        data["subagent_mode"] = val
        _write_prefs_unlocked(path, data)
    return val


def get_account_tiers(profile_dir: str | Path | None = None) -> dict[str, str]:
    """Read persisted per-account membership badges (``'ultra'`` / ``'pro'`` / ``'free'``)."""
    try:
        if profile_dir is None:
            from hermes_constants import get_hermes_home
            profile_dir = get_hermes_home()
        raw = _read_prefs_unlocked(_prefs_path(profile_dir))
        tiers = raw.get("account_tiers")
        if not isinstance(tiers, dict):
            return {}
        out: dict[str, str] = {}
        for k, v in tiers.items():
            aid = str(k or "").strip()
            t = str(v or "").strip().lower()
            if (aid == "system" or _ACCOUNT_ID_RE.fullmatch(aid)) and t in VALID_ACCOUNT_TIERS and t:
                out[aid] = t
        return out
    except Exception:
        return {}


def set_account_tier(profile_dir: str | Path, account_id: str, tier: str) -> dict[str, str]:
    """Persist one account's local membership badge atomically under ``agy-prefs.json``."""
    aid = str(account_id or "").strip()
    if aid != "system" and not _ACCOUNT_ID_RE.fullmatch(aid):
        raise ValueError(f"invalid account_id: {account_id!r}")
    t = str(tier or "").strip().lower()
    if t not in VALID_ACCOUNT_TIERS:
        raise ValueError(f"invalid tier: {tier!r}")
    path = _prefs_path(profile_dir)
    with _PREFS_LOCK:
        data = _read_prefs_unlocked(path)
        raw_tiers = data.get("account_tiers")
        tiers = dict(raw_tiers) if isinstance(raw_tiers, dict) else {}
        if t:
            tiers[aid] = t
        else:
            tiers.pop(aid, None)
        data["account_tiers"] = tiers
        _write_prefs_unlocked(path, data)
    return get_account_tiers(profile_dir)


__all__ = [
    "DEFAULT_SUBAGENT_MODE",
    "VALID_ACCOUNT_TIERS",
    "VALID_SUBAGENT_MODES",
    "get_account_tiers",
    "get_subagent_mode",
    "set_account_tier",
    "set_subagent_mode",
]
