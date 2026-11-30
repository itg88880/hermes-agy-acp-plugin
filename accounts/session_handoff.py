"""Seamless per-session AGY account handoff across isolated sandboxes.

When the current conversation's bound account runs low on quota, the user can hand off
the live conversation to another signed-in account without starting over or flattening
the transcript into plain text:

1. Evict any live pooled ACP process holding ``agy_sid`` so SQLite WAL flushes cleanly.
2. Validate and atomically migrate ONLY ``conversations/<agy_sid>.db`` (via
   ``sqlite3.backup``) and ``brain/<agy_sid>/`` (regular files only, verified via
   ``dir_fd`` + ``O_NOFOLLOW`` + ``st_nlink == 1``) into the destination account's
   ``.gemini/antigravity-cli/`` tree. Auth, OAuth, Keychain, and settings files never
   cross between homes.
3. Atomically rebind ``sessions.model_config.agy_acp_session`` in Hermes ``state.db``
   via CAS (``WHERE id = ? AND model_config = ?``) with ``binding_epoch``,
   ``account_id``, ``usage_step_offset``, ``handoff_splits``, and ``handoff_child_sids``.
4. ONLY after ``state.db`` commits, snapshot the source account's unbilled
   ``PLANNER_RESPONSE`` slice and child subagents into ``agy-usage-ledger.json`` under
   a disjoint handoff key and remove the source home's copy of that single session.

Because the destination account resumes the exact same protobuf trajectory DB, the next
turn's prompt prefix stays bit-for-bit identical and can retain implicit KV-cache hits
within the 5-minute warm window.
"""

from __future__ import annotations

import contextlib
import fcntl
import json
import logging
import os
from pathlib import Path
import re
import shutil
import sqlite3
import stat
import threading
import time
from typing import Any, Optional

logger = logging.getLogger(__name__)

_UUID_RE = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$", re.I)
_handoff_lock = threading.Lock()
_O_DIR = getattr(os, "O_DIRECTORY", 0)
_O_NOFOLLOW = getattr(os, "O_NOFOLLOW", 0)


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


def _fsync_dir(directory: Path) -> None:
    dir_fd = os.open(directory, os.O_RDONLY | _O_DIR)
    try:
        os.fsync(dir_fd)
    finally:
        os.close(dir_fd)


@contextlib.contextmanager
def _locked_handoff(profile_path: Path):
    lock_path = profile_path / ".agy-handoff.lock"
    with _handoff_lock:
        lock_fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_EX)
            try:
                yield
            finally:
                with contextlib.suppress(OSError):
                    fcntl.flock(lock_fd, fcntl.LOCK_UN)
        finally:
            os.close(lock_fd)


def _open_owned_dir_fd(path: Path, *, missing_status: int = 404) -> int:
    try:
        fd = os.open(path, os.O_RDONLY | _O_NOFOLLOW | _O_DIR | os.O_CLOEXEC)
    except FileNotFoundError:
        raise HandoffError(f"missing directory: {path.name}", status_code=missing_status) from None
    except OSError as exc:
        raise HandoffError(f"unsafe directory path: {path.name}", status_code=503) from exc
    try:
        st = os.fstat(fd)
        if not stat.S_ISDIR(st.st_mode) or st.st_uid != os.getuid():
            raise HandoffError(f"untrusted directory owner or type: {path.name}", status_code=503)
        return fd
    except BaseException:
        os.close(fd)
        raise


def _open_dir_chain(base_home: Path, parts: tuple[str, ...], *, missing_status: int = 404) -> int:
    cur_fd = _open_owned_dir_fd(base_home.resolve(), missing_status=missing_status)
    for part in parts:
        try:
            next_fd = os.open(part, os.O_RDONLY | _O_NOFOLLOW | _O_DIR | os.O_CLOEXEC, dir_fd=cur_fd)
        except FileNotFoundError:
            os.close(cur_fd)
            raise HandoffError(f"missing directory: {part}", status_code=missing_status) from None
        except OSError as exc:
            os.close(cur_fd)
            raise HandoffError(f"unsafe directory component: {part}", status_code=503) from exc
        os.close(cur_fd)
        try:
            st = os.fstat(next_fd)
            if not stat.S_ISDIR(st.st_mode) or st.st_uid != os.getuid():
                raise HandoffError(f"untrusted directory component: {part}", status_code=503)
            cur_fd = next_fd
        except BaseException:
            os.close(next_fd)
            raise
    return cur_fd


def _verify_regular_file_at(dir_fd: int, filename: str, *, required: bool = True) -> bool:
    try:
        fd = os.open(filename, os.O_RDONLY | _O_NOFOLLOW | os.O_CLOEXEC, dir_fd=dir_fd)
    except FileNotFoundError:
        if not required:
            return False
        raise HandoffError(f"source file missing: {filename}", status_code=404) from None
    except OSError as exc:
        raise HandoffError(f"unsafe source file: {filename}", status_code=503) from exc
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode) or st.st_uid != os.getuid() or st.st_nlink != 1:
            raise HandoffError(f"unsafe regular file attributes: {filename}", status_code=503)
        return True
    finally:
        os.close(fd)


def _ensure_safe_dst_tree(dst_base: Path, subdir: str) -> Path:
    base_res = dst_base.resolve()
    cur = base_res
    for part in (".gemini", "antigravity-cli", subdir):
        cur = cur / part
        if cur.is_symlink():
            raise HandoffError(f"destination path is a symlink: {part}", status_code=503)
        if not cur.exists():
            cur.mkdir(mode=0o700, exist_ok=True)
        else:
            st = cur.lstat()
            if not stat.S_ISDIR(st.st_mode) or st.st_uid != os.getuid():
                raise HandoffError(f"destination directory unsafe: {part}", status_code=503)
    return cur


def _atomic_backup_sqlite(src_base: Path, dst_base: Path, agy_sid: str) -> None:
    """Validate source SQLite + sidecars via dir_fd/O_NOFOLLOW and atomically backup into destination."""
    src_conv_fd = _open_dir_chain(src_base, (".gemini", "antigravity-cli", "conversations"), missing_status=404)
    db_name = f"{agy_sid}.db"
    try:
        _verify_regular_file_at(src_conv_fd, db_name, required=True)
        for suffix in ("-wal", "-shm", "-journal"):
            _verify_regular_file_at(src_conv_fd, db_name + suffix, required=False)
    finally:
        os.close(src_conv_fd)

    src_db = (_agy_root(src_base) / "conversations" / db_name).resolve()
    dst_conv = _ensure_safe_dst_tree(dst_base, "conversations")
    dst_db = dst_conv / db_name
    if dst_db.is_symlink():
        raise HandoffError("destination conversation DB is a symlink", status_code=503)

    tmp = dst_db.with_name(f".{dst_db.name}.handoff.{os.getpid()}.{threading.get_ident()}.tmp")
    src_con: Optional[sqlite3.Connection] = None
    dst_con: Optional[sqlite3.Connection] = None
    try:
        src_con = sqlite3.connect(f"{src_db.as_uri()}?mode=ro", uri=True, timeout=5.0)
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
    tfd = os.open(tmp, os.O_RDONLY)
    try:
        os.fsync(tfd)
    finally:
        os.close(tfd)

    # Clear any stale sidecars at destination BEFORE replacing the primary DB file.
    for suffix in ("-wal", "-shm", "-journal"):
        side = dst_db.with_name(dst_db.name + suffix)
        if side.is_symlink():
            with contextlib.suppress(OSError):
                tmp.unlink()
            raise HandoffError("destination sidecar is a symlink", status_code=503)
        if side.exists():
            side.unlink()

    os.replace(tmp, dst_db)
    _fsync_dir(dst_conv)


def _copy_fd_tree(src_dir_fd: int, out_dir: Path) -> None:
    for name in os.listdir(src_dir_fd):
        if name in (".", ".."):
            continue
        try:
            lst = os.lstat(name, dir_fd=src_dir_fd)
        except OSError as exc:
            raise HandoffError("source brain entry unreadable", status_code=503) from exc
        if stat.S_ISLNK(lst.st_mode):
            raise HandoffError("source brain contains a symlink", status_code=503)
        if stat.S_ISDIR(lst.st_mode):
            child_fd = os.open(name, os.O_RDONLY | _O_NOFOLLOW | _O_DIR | os.O_CLOEXEC, dir_fd=src_dir_fd)
            try:
                cst = os.fstat(child_fd)
                if not stat.S_ISDIR(cst.st_mode) or cst.st_uid != os.getuid():
                    raise HandoffError("source brain subdirectory untrusted", status_code=503)
                child_out = out_dir / name
                child_out.mkdir(mode=0o700, exist_ok=True)
                _copy_fd_tree(child_fd, child_out)
                _fsync_dir(child_out)
            finally:
                os.close(child_fd)
        else:
            ffd = os.open(name, os.O_RDONLY | _O_NOFOLLOW | os.O_CLOEXEC, dir_fd=src_dir_fd)
            try:
                fst = os.fstat(ffd)
                if not stat.S_ISREG(fst.st_mode) or fst.st_uid != os.getuid() or fst.st_nlink != 1:
                    raise HandoffError("source brain contains unsafe file", status_code=503)
                dst_file = out_dir / name
                ofd = os.open(dst_file, os.O_WRONLY | os.O_CREAT | os.O_EXCL | _O_NOFOLLOW, 0o600)
                try:
                    with os.fdopen(ofd, "wb") as out_fh:
                        while True:
                            chunk = os.read(ffd, 65536)
                            if not chunk:
                                break
                            out_fh.write(chunk)
                        out_fh.flush()
                        os.fsync(out_fh.fileno())
                except BaseException:
                    raise
                with contextlib.suppress(OSError):
                    os.utime(dst_file, ns=(fst.st_atime_ns, fst.st_mtime_ns))
            finally:
                os.close(ffd)


def _copy_dir_no_symlinks(src_base: Path, dst_base: Path, agy_sid: str) -> bool:
    """Recursively copy regular files from source brain into destination brain via dir_fd/O_NOFOLLOW."""
    try:
        src_brain_fd = _open_dir_chain(src_base, (".gemini", "antigravity-cli", "brain", agy_sid), missing_status=404)
    except HandoffError as exc:
        if exc.status_code == 404:
            return False
        raise

    dst_brain_parent = _ensure_safe_dst_tree(dst_base, "brain")
    dst_dir = dst_brain_parent / agy_sid
    stamp = f"{os.getpid()}.{threading.get_ident()}"
    tmp_dir = dst_brain_parent / f".{agy_sid}.handoff.{stamp}.tmp"
    old_dir = dst_brain_parent / f".{agy_sid}.old.{stamp}.tmp"
    if tmp_dir.exists():
        shutil.rmtree(tmp_dir, ignore_errors=True)
    try:
        tmp_dir.mkdir(mode=0o700, parents=False, exist_ok=False)
        _copy_fd_tree(src_brain_fd, tmp_dir)
        _fsync_dir(tmp_dir)
        if dst_dir.is_symlink():
            raise HandoffError("destination brain path is a symlink", status_code=503)
        if dst_dir.exists():
            os.replace(dst_dir, old_dir)
        try:
            os.replace(tmp_dir, dst_dir)
        except Exception:
            if old_dir.exists() and not dst_dir.exists():
                with contextlib.suppress(OSError):
                    os.replace(old_dir, dst_dir)
            raise
        _fsync_dir(dst_brain_parent)
        if old_dir.exists():
            shutil.rmtree(old_dir, ignore_errors=True)
        return True
    except Exception:
        if tmp_dir.exists():
            shutil.rmtree(tmp_dir, ignore_errors=True)
        raise
    finally:
        os.close(src_brain_fd)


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


def _read_session_row(con: sqlite3.Connection, sid: str) -> tuple[Any, ...]:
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
    if row is None:
        raise HandoffError("session not found", status_code=404)
    return row


def _parse_agy_binding(raw_cfg: Any) -> tuple[dict[str, Any], dict[str, Any], str, str]:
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
    return mc, agy_state, agy_sid, src_key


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

    with _locked_handoff(profile_path):
        # 1. Read the Hermes session row & current AGY binding.
        con = sqlite3.connect(f"{state_db.as_uri()}?mode=ro", uri=True, timeout=5.0)
        try:
            row = _read_session_row(con, sid)
        finally:
            con.close()

        sess_model, raw_cfg, api_calls, s_in, s_cr, s_cw, s_out, ts_s = row
        mc, agy_state, agy_sid, src_key = _parse_agy_binding(raw_cfg)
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

        # 3. Validate & atomically migrate conversations/<agy_sid>.db + brain/<agy_sid>/ FIRST.
        #    Ledger & state.db remain untouched if source DB validation or copy fails.
        dst_conv_existed = (_agy_root(dst_base) / "conversations" / f"{agy_sid}.db").exists()
        dst_brain_existed = (_agy_root(dst_base) / "brain" / agy_sid).exists()
        _atomic_backup_sqlite(src_base, dst_base, agy_sid)
        migrated_db = True
        migrated_brain = _copy_dir_no_symlinks(src_base, dst_base, agy_sid)

        # 4. Atomically update Hermes state.db binding via CAS + binding_epoch retry.
        committed_meta: Optional[dict[str, Any]] = None
        rw = sqlite3.connect(str(state_db), timeout=5.0)
        try:
            for _attempt in range(5):
                rw.execute("BEGIN IMMEDIATE")
                cur_row = _read_session_row(rw, sid)
                c_model, c_raw_cfg, c_api, c_in, c_cr, c_cw, c_out, c_ts = cur_row
                c_mc, c_agy_state, c_agy_sid, c_src_key = _parse_agy_binding(c_raw_cfg)
                if c_src_key == dst_key:
                    rw.rollback()
                    return {
                        "status": "ok",
                        "changed": False,
                        "session_id": sid,
                        "agy_sid": c_agy_sid,
                        "from_account_id": c_src_key,
                        "account_id": dst_key,
                        "label": dst_label,
                        "migrated_db": False,
                        "migrated_brain": False,
                        "prior_steps": int(c_agy_state.get("usage_step_offset") or 0),
                    }
                c_src_home = None if c_src_key == "system" else account_usage._resolve_managed_home(
                    profile_path, c_src_key, homes_dir=getattr(store, "homes_dir", None),
                )
                existing_splits = [
                    dict(s) for s in (c_agy_state.get("handoff_splits") or [])
                    if isinstance(s, dict) and isinstance(s.get("end"), int)
                ]
                prev_offset = max(
                    int(c_agy_state.get("usage_step_offset") or 0),
                    existing_splits[-1]["end"] if existing_splits else 0,
                )
                prev_children = {
                    str(c).strip().lower()
                    for c in (c_agy_state.get("handoff_child_sids") or [])
                    if isinstance(c, str) and _UUID_RE.fullmatch(c.strip())
                }
                parent_events, _child_events, descendant_sids = account_usage._collect_descendant_transcripts(
                    c_agy_sid, c_src_home,
                )
                step_count = len(parent_events)
                next_splits = list(existing_splits)
                if step_count > prev_offset:
                    next_splits.append({
                        "account_id": c_src_key,
                        "start": prev_offset,
                        "end": step_count,
                        "at": int(time.time()),
                    })
                all_billed_children = sorted(
                    prev_children | {c.lower() for c in descendant_sids if _UUID_RE.fullmatch(c)}
                )
                new_agy_state = dict(c_agy_state)
                new_agy_state["account_id"] = dst_key
                new_agy_state["usage_step_offset"] = step_count
                new_agy_state["binding_epoch"] = int(c_agy_state.get("binding_epoch") or 0) + 1
                if next_splits:
                    new_agy_state["handoff_splits"] = next_splits[-32:]
                if all_billed_children:
                    new_agy_state["handoff_child_sids"] = all_billed_children[-128:]
                c_mc["agy_acp_session"] = new_agy_state
                c_mc["agy_acp_binding_epoch"] = max(
                    int(c_mc.get("agy_acp_binding_epoch") or 0) + 1,
                    int(new_agy_state["binding_epoch"]),
                )
                new_raw_cfg = json.dumps(c_mc, ensure_ascii=False)
                if c_raw_cfg is None:
                    cur = rw.execute(
                        "UPDATE sessions SET model_config = ? WHERE id = ? AND model_config IS NULL",
                        (new_raw_cfg, sid),
                    )
                else:
                    cur = rw.execute(
                        "UPDATE sessions SET model_config = ? WHERE id = ? AND model_config = ?",
                        (new_raw_cfg, sid, c_raw_cfg),
                    )
                if cur.rowcount == 1:
                    rw.commit()
                    committed_meta = {
                        "src_key": c_src_key,
                        "agy_sid": c_agy_sid,
                        "src_home": c_src_home,
                        "sess_model": str(c_model or ""),
                        "api_calls": int(c_api or 0),
                        "s_in": int(c_in or 0),
                        "s_cr": int(c_cr or 0),
                        "s_cw": int(c_cw or 0),
                        "s_out": int(c_out or 0),
                        "ts_s": c_ts,
                        "prev_offset": prev_offset,
                        "step_count": step_count,
                        "has_parent_events": bool(parent_events),
                        "prev_children": prev_children,
                        "descendant_sids": descendant_sids,
                    }
                    break
                rw.rollback()
            else:
                raise HandoffError("session state changed concurrently during handoff", status_code=409)
        except Exception:
            with contextlib.suppress(Exception):
                rw.rollback()
            # Roll back newly copied destination artifacts when state.db commit did not land.
            if src_base.resolve() != dst_base.resolve():
                if not dst_conv_existed:
                    with contextlib.suppress(Exception):
                        (_agy_root(dst_base) / "conversations" / f"{agy_sid}.db").unlink(missing_ok=True)
                if migrated_brain and not dst_brain_existed:
                    with contextlib.suppress(Exception):
                        shutil.rmtree(_agy_root(dst_base) / "brain" / agy_sid, ignore_errors=True)
            raise
        finally:
            rw.close()

        assert committed_meta is not None
        final_src_key = committed_meta["src_key"]
        final_agy_sid = committed_meta["agy_sid"]
        final_src_home = committed_meta["src_home"]
        final_step_count = committed_meta["step_count"]
        final_prev_offset = committed_meta["prev_offset"]
        final_ts_s = committed_meta["ts_s"]
        final_ts_ms = int(float(final_ts_s) * 1000) if isinstance(final_ts_s, (int, float)) and final_ts_s > 0 else None

        # 5. ONLY AFTER state.db commit succeeds: write disjoint handoff segment to usage ledger.
        if (
            final_step_count > final_prev_offset
            or (final_prev_offset == 0 and (committed_meta["api_calls"] or committed_meta["s_in"] or committed_meta["s_out"]))
            or (set(c.lower() for c in committed_meta["descendant_sids"]) - committed_meta["prev_children"])
        ):
            try:
                account_usage.snapshot_handoff_segment(
                    profile_path,
                    account_id=final_src_key,
                    agy_sid=final_agy_sid,
                    hermes_sid=sid,
                    sess_model=committed_meta["sess_model"],
                    api_calls=committed_meta["api_calls"],
                    s_in=committed_meta["s_in"],
                    s_cr=committed_meta["s_cr"],
                    s_cw=committed_meta["s_cw"],
                    s_out=committed_meta["s_out"],
                    session_ts_ms=final_ts_ms,
                    managed_home=final_src_home,
                    start_step=final_prev_offset,
                    end_step=final_step_count if committed_meta["has_parent_events"] else None,
                    exclude_child_sids=committed_meta["prev_children"],
                )
            except OSError:
                logger.warning("agy handoff: failed to persist handoff usage segment (non-fatal)", exc_info=True)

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
            acp_client.evict_pooled_session(final_agy_sid, close_bridges=True)
        final_src_base = Path.home() if final_src_key == "system" else (final_src_home or src_base)
        if final_src_base.resolve() != dst_base.resolve():
            _remove_single_session_files(final_src_base, final_agy_sid)

        logger.info(
            "agy handoff: session=%s agy_sid=%s %s -> %s (steps=%d, brain=%s)",
            sid[:24], final_agy_sid[:12], final_src_key[:12], dst_key[:12], final_step_count, migrated_brain,
        )
        return {
            "status": "ok",
            "changed": True,
            "session_id": sid,
            "agy_sid": final_agy_sid,
            "from_account_id": final_src_key,
            "account_id": dst_key,
            "label": dst_label,
            "migrated_db": migrated_db,
            "migrated_brain": migrated_brain,
            "prior_steps": final_step_count,
        }
