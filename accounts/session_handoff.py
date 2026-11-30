"""Seamless per-session AGY account handoff across isolated sandboxes.

When the current conversation's bound account runs low on quota, the user can hand off
the live conversation to another signed-in account without starting over or flattening
the transcript into plain text:

1. Evict any live pooled ACP process holding ``agy_sid`` so SQLite WAL flushes cleanly.
2. Snapshot the source account's unbilled ``PLANNER_RESPONSE`` slice and child subagents
   into ``agy-usage-ledger.json`` under a disjoint handoff key (zero double-counting).
3. Atomically migrate ONLY ``conversations/<agy_sid>.db`` (via ``sqlite3.backup``) and
   ``brain/<agy_sid>/`` (regular files only, refusing symlinks) into the destination
   account's ``.gemini/antigravity-cli/`` tree. Auth, OAuth, Keychain, and settings files
   never cross between homes.
4. Atomically rebind ``sessions.model_config.agy_acp_session`` in Hermes ``state.db``
   with ``account_id``, ``usage_step_offset``, ``handoff_splits``, and ``handoff_child_sids``.
5. Only after the DB commit succeeds, remove the source home's copy of that single session.

Because the destination account resumes the exact same protobuf trajectory DB, the next
turn's prompt prefix stays bit-for-bit identical and can retain implicit KV-cache hits
within the 5-minute warm window.
"""

from __future__ import annotations

import contextlib
import json
import logging
import os
from pathlib import Path
import re
import shutil
import sqlite3
import threading
import time
from typing import Any, Optional

logger = logging.getLogger(__name__)

_UUID_RE = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$", re.I)
_handoff_lock = threading.Lock()


class HandoffError(ValueError):
    """Domain error with an HTTP-friendly status code."""

    def __init__(self, message: str, *, status_code: int = 400) -> None:
        super().__init__(message)
        self.status_code = status_code


def _agy_root(base_home: Path) -> Path:
    return base_home / ".gemini" / "antigravity-cli"


def _confined(parent: Path, target: Path) -> Path:
    parent_res = parent.resolve()
    target_res = target.resolve()
    target_res.relative_to(parent_res)
    return target_res


def _atomic_backup_sqlite(src_db: Path, dst_db: Path) -> None:
    """Copy a SQLite DB (merging any WAL) atomically into *dst_db*."""
    dst_db.parent.mkdir(parents=True, exist_ok=True)
    tmp = dst_db.with_name(f".{dst_db.name}.handoff.{os.getpid()}.{threading.get_ident()}.tmp")
    src_con: Optional[sqlite3.Connection] = None
    dst_con: Optional[sqlite3.Connection] = None
    try:
        src_con = sqlite3.connect(f"file:{src_db}?mode=ro", uri=True, timeout=5.0)
        dst_con = sqlite3.connect(str(tmp), timeout=5.0)
        src_con.backup(dst_con)
        dst_con.commit()
    except Exception:
        with contextlib.suppress(OSError):
            if tmp.exists():
                tmp.unlink()
        raise
    finally:
        if dst_con is not None:
            with contextlib.suppress(Exception):
                dst_con.close()
        if src_con is not None:
            with contextlib.suppress(Exception):
                src_con.close()
    try:
        os.chmod(tmp, 0o600)
    except OSError:
        pass
    os.replace(tmp, dst_db)
    # Clear any stale sidecars at destination from an earlier copy of the same UUID.
    for suffix in ("-wal", "-shm", "-journal"):
        side = dst_db.with_name(dst_db.name + suffix)
        if side.exists() and not side.is_symlink():
            with contextlib.suppress(OSError):
                side.unlink()


def _copy_dir_no_symlinks(src_dir: Path, dst_dir: Path) -> None:
    """Recursively copy regular files from *src_dir* into *dst_dir*, refusing all symlinks."""
    dst_dir.parent.mkdir(parents=True, exist_ok=True)
    stamp = f"{os.getpid()}.{threading.get_ident()}"
    tmp_dir = dst_dir.parent / f".{dst_dir.name}.handoff.{stamp}.tmp"
    old_dir = dst_dir.parent / f".{dst_dir.name}.old.{stamp}.tmp"
    if tmp_dir.exists():
        shutil.rmtree(tmp_dir, ignore_errors=True)
    try:
        tmp_dir.mkdir(parents=True, exist_ok=False)
        src_root = src_dir.resolve()
        for cur_root, dirs, files in os.walk(src_root, followlinks=False):
            cur_path = Path(cur_root)
            rel = cur_path.relative_to(src_root)
            # Prune symlinked directories before descent.
            safe_dirs = []
            for d in dirs:
                cand = cur_path / d
                if not cand.is_symlink():
                    safe_dirs.append(d)
            dirs[:] = safe_dirs
            out_dir = tmp_dir / rel
            out_dir.mkdir(parents=True, exist_ok=True)
            for fname in files:
                src_f = cur_path / fname
                if src_f.is_symlink() or not src_f.is_file():
                    continue
                dst_f = out_dir / fname
                shutil.copy2(src_f, dst_f)
        if dst_dir.exists():
            if dst_dir.is_symlink():
                raise HandoffError("destination brain path is a symlink", status_code=503)
            os.replace(dst_dir, old_dir)
        try:
            os.replace(tmp_dir, dst_dir)
        except Exception:
            if old_dir.exists() and not dst_dir.exists():
                with contextlib.suppress(OSError):
                    os.replace(old_dir, dst_dir)
            raise
        if old_dir.exists():
            shutil.rmtree(old_dir, ignore_errors=True)
    except Exception:
        if tmp_dir.exists():
            shutil.rmtree(tmp_dir, ignore_errors=True)
        raise


def _remove_single_session_files(base_home: Path, agy_sid: str) -> None:
    """Remove only this single *agy_sid*'s DB + brain directory from *base_home*."""
    agy_root = _agy_root(base_home)
    if agy_root.is_symlink() or not agy_root.is_dir():
        return
    conv_dir = agy_root / "conversations"
    if conv_dir.is_dir() and not conv_dir.is_symlink():
        for suffix in ("", "-wal", "-shm", "-journal"):
            cand = conv_dir / f"{agy_sid}.db{suffix}"
            if cand.exists() and not cand.is_symlink():
                with contextlib.suppress(Exception):
                    _confined(conv_dir, cand).unlink()
    brain_dir = agy_root / "brain"
    if brain_dir.is_dir() and not brain_dir.is_symlink():
        cand_dir = brain_dir / agy_sid
        if cand_dir.is_dir() and not cand_dir.is_symlink():
            with contextlib.suppress(Exception):
                shutil.rmtree(_confined(brain_dir, cand_dir))


def handoff_session(
    profile_dir: str | Path,
    hermes_sid: str,
    dst_account_id: str | None,
    *,
    store: Any = None,
) -> dict[str, Any]:
    """Migrate a bound Hermes AGY session from its current account sandbox to *dst_account_id*.

    Returns a summary dict with ``changed``, ``session_id``, ``agy_sid``,
    ``from_account_id``, ``account_id``, ``label``, ``migrated_db``, ``migrated_brain``,
    and ``prior_steps``.
    """
    from . import account_store as store_mod
    from . import account_usage

    profile_path = Path(profile_dir).resolve()
    sid = str(hermes_sid or "").strip()
    if not sid:
        raise HandoffError("session_id is required", status_code=400)

    if store is None:
        store = store_mod.get_store(profile_path)
    try:
        canon_dst = store_mod.canon(dst_account_id)
    except store_mod.InvalidAccountId as exc:
        raise HandoffError(str(exc), status_code=400) from None
    if canon_dst is None and store.managed_only:
        raise HandoffError("system route is unavailable in this managed-only profile", status_code=400)
    if canon_dst is not None:
        if not store_mod.ID_RE.fullmatch(canon_dst):
            raise HandoffError("invalid target account_id", status_code=400)
        if store.label(canon_dst) is None:
            raise HandoffError("target account not found", status_code=404)
    dst_key = canon_dst or "system"
    dst_base = Path.home() if canon_dst is None else store.account_home(canon_dst)
    dst_label = "本机系统登录" if canon_dst is None else (store.label(canon_dst) or canon_dst)

    state_db = profile_path / "state.db"
    if not state_db.is_file():
        raise HandoffError("session store unavailable", status_code=404)

    with _handoff_lock:
        # 1. Read the Hermes session row & current AGY binding.
        con = sqlite3.connect(f"file:{state_db}?mode=ro", uri=True, timeout=5.0)
        try:
            row = con.execute(
                """
                SELECT model, model_config,
                       COALESCE(api_call_count, 0), COALESCE(input_tokens, 0),
                       COALESCE(cache_read_tokens, 0), COALESCE(cache_write_tokens, 0),
                       COALESCE(output_tokens, 0), COALESCE(last_activity_at, ended_at, started_at)
                FROM sessions WHERE id = ?
                """,
                (sid,),
            ).fetchone()
        finally:
            con.close()
        if row is None:
            raise HandoffError("session not found", status_code=404)

        sess_model, raw_cfg, api_calls, s_in, s_cr, s_cw, s_out, ts_s = row
        try:
            mc = json.loads(raw_cfg) if isinstance(raw_cfg, (str, bytes, bytearray)) else dict(raw_cfg or {})
        except Exception as exc:
            raise HandoffError("session config unreadable", status_code=500) from exc
        if not isinstance(mc, dict):
            raise HandoffError("session config invalid", status_code=500)

        agy_state = mc.get("agy_acp_session")
        if not isinstance(agy_state, dict):
            raise HandoffError("session is not bound to an AGY conversation yet", status_code=409)
        agy_sid = str(agy_state.get("session_id") or "").strip()
        if not _UUID_RE.fullmatch(agy_sid):
            raise HandoffError("session has no valid AGY conversation UUID", status_code=409)
        src_key = str(agy_state.get("account_id") or "system").strip() or "system"
        if src_key == dst_key:
            return {
                "status": "ok",
                "changed": False,
                "session_id": sid,
                "agy_sid": agy_sid,
                "from_account_id": src_key,
                "account_id": dst_key,
                "label": dst_label,
                "migrated_db": False,
                "migrated_brain": False,
                "prior_steps": int(agy_state.get("usage_step_offset") or 0),
            }

        src_managed_home = None if src_key == "system" else account_usage._resolve_managed_home(
            profile_path, src_key, homes_dir=getattr(store, "homes_dir", None),
        )
        if src_key != "system" and src_managed_home is None:
            raise HandoffError("source account home unavailable", status_code=404)
        src_base = Path.home() if src_key == "system" else src_managed_home  # type: ignore[assignment]

        # 2. Evict any live pooled ACP process holding this session so WAL flushes cleanly.
        try:
            from ..core import acp_client
            acp_client.evict_pooled_session(agy_sid, close_bridges=True)
        except Exception:
            pass

        # 3. Inspect source transcript & snapshot unbilled segment into ledger under src_key.
        existing_splits = [
            dict(s) for s in (agy_state.get("handoff_splits") or [])
            if isinstance(s, dict) and isinstance(s.get("end"), int)
        ]
        prev_offset = max(
            int(agy_state.get("usage_step_offset") or 0),
            existing_splits[-1]["end"] if existing_splits else 0,
        )
        prev_children = {
            str(c).strip().lower()
            for c in (agy_state.get("handoff_child_sids") or [])
            if isinstance(c, str) and _UUID_RE.fullmatch(c.strip())
        }
        parent_events, _child_events, descendant_sids = account_usage._collect_descendant_transcripts(
            agy_sid, src_managed_home,
        )
        step_count = len(parent_events)
        ts_ms = int(float(ts_s) * 1000) if isinstance(ts_s, (int, float)) and ts_s > 0 else None

        if step_count > prev_offset or (prev_offset == 0 and (api_calls or s_in or s_out)) or (
            set(c.lower() for c in descendant_sids) - prev_children
        ):
            account_usage.snapshot_handoff_segment(
                profile_path,
                account_id=src_key,
                agy_sid=agy_sid,
                hermes_sid=sid,
                sess_model=str(sess_model or ""),
                api_calls=int(api_calls or 0),
                s_in=int(s_in or 0),
                s_cr=int(s_cr or 0),
                s_cw=int(s_cw or 0),
                s_out=int(s_out or 0),
                session_ts_ms=ts_ms,
                managed_home=src_managed_home,
                start_step=prev_offset,
                end_step=step_count if parent_events else None,
                exclude_child_sids=prev_children,
            )
            if step_count > prev_offset:
                existing_splits.append({
                    "account_id": src_key,
                    "start": prev_offset,
                    "end": step_count,
                    "at": int(time.time()),
                })

        all_billed_children = sorted(prev_children | {c.lower() for c in descendant_sids if _UUID_RE.fullmatch(c)})

        # 4. Atomically migrate conversations/<agy_sid>.db + brain/<agy_sid>/ into dst_base.
        src_root = _agy_root(src_base)
        dst_root = _agy_root(dst_base)
        if src_root.is_symlink() or (dst_root.exists() and dst_root.is_symlink()):
            raise HandoffError("antigravity-cli path is a symlink", status_code=503)
        dst_root.mkdir(parents=True, exist_ok=True)

        src_conv = src_root / "conversations"
        src_db = src_conv / f"{agy_sid}.db"
        if src_db.is_symlink() or not src_db.is_file():
            raise HandoffError("source conversation DB missing; cannot hand off losslessly", status_code=404)
        _confined(src_conv, src_db)

        dst_conv = dst_root / "conversations"
        dst_db = dst_conv / f"{agy_sid}.db"
        _atomic_backup_sqlite(src_db, dst_db)
        migrated_db = True

        migrated_brain = False
        src_brain_parent = src_root / "brain"
        src_brain = src_brain_parent / agy_sid
        if src_brain.is_dir() and not src_brain.is_symlink():
            _confined(src_brain_parent, src_brain)
            dst_brain = dst_root / "brain" / agy_sid
            _copy_dir_no_symlinks(src_brain, dst_brain)
            migrated_brain = True

        # 5. Atomically update Hermes state.db binding.
        new_agy_state = dict(agy_state)
        new_agy_state["account_id"] = dst_key
        new_agy_state["usage_step_offset"] = step_count
        if existing_splits:
            new_agy_state["handoff_splits"] = existing_splits[-32:]
        if all_billed_children:
            new_agy_state["handoff_child_sids"] = all_billed_children[-128:]
        mc["agy_acp_session"] = new_agy_state

        rw = sqlite3.connect(str(state_db), timeout=5.0)
        try:
            rw.execute("BEGIN IMMEDIATE")
            rw.execute(
                "UPDATE sessions SET model_config = ? WHERE id = ?",
                (json.dumps(mc, ensure_ascii=False), sid),
            )
            rw.commit()
        except Exception:
            with contextlib.suppress(Exception):
                rw.rollback()
            raise
        finally:
            rw.close()

        # 6. Clear in-process caches & evict stale pooled CLI, then clean source copy.
        with contextlib.suppress(Exception):
            from ..core import adapter as _adp
            _adp._memory.pop((str(profile_path), sid), None)
            _adp._memory.pop(_adp._memory_key(sid), None)
        with contextlib.suppress(Exception):
            with account_usage._lock:
                account_usage._usage_cache.pop(str(profile_path), None)
        with contextlib.suppress(Exception):
            from ..core import acp_client
            acp_client.evict_pooled_session(agy_sid, close_bridges=True)
        if src_base.resolve() != dst_base.resolve():
            _remove_single_session_files(src_base, agy_sid)

        logger.info(
            "agy handoff: session=%s agy_sid=%s %s -> %s (steps=%d, brain=%s)",
            sid[:24], agy_sid[:12], src_key[:12], dst_key[:12], step_count, migrated_brain,
        )
        return {
            "status": "ok",
            "changed": True,
            "session_id": sid,
            "agy_sid": agy_sid,
            "from_account_id": src_key,
            "account_id": dst_key,
            "label": dst_label,
            "migrated_db": migrated_db,
            "migrated_brain": migrated_brain,
            "prior_steps": step_count,
        }
