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
import hashlib
import json
import logging
import os
from pathlib import Path
import re
import shutil
import sqlite3
import stat
import sys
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

    def __init__(
        self,
        message: str,
        *,
        status_code: int = 400,
        applied: bool = False,
        ledger_pending: bool = False,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.applied = bool(applied)
        self.ledger_pending = bool(ledger_pending)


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
        lock_fd = os.open(lock_path, os.O_CREAT | os.O_RDWR | _O_NOFOLLOW | os.O_CLOEXEC, 0o600)
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_EX)
            try:
                yield
            finally:
                with contextlib.suppress(OSError):
                    fcntl.flock(lock_fd, fcntl.LOCK_UN)
        finally:
            os.close(lock_fd)


def _turn_lease_path(profile_path: Path, hermes_sid: str) -> Path:
    cache_dir = profile_path / "cache"
    if cache_dir.is_symlink():
        raise HandoffError("unsafe cache directory symlink", status_code=503)
    lease_dir = cache_dir / "agy-turn-leases"
    if lease_dir.is_symlink():
        raise HandoffError("unsafe turn-lease directory symlink", status_code=503)
    lease_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    digest = hashlib.sha256(hermes_sid.encode("utf-8")).hexdigest()[:24]
    return lease_dir / f"{digest}.lock"


@contextlib.contextmanager
def acquire_turn_lease(profile_dir: str | Path | None, hermes_sid: str | None):
    """Acquire a cross-process shared turn lease for *hermes_sid* (blocks handoff ``LOCK_EX``)."""
    sid = str(hermes_sid or "").strip()
    if not profile_dir or not sid:
        yield
        return
    profile_path = Path(profile_dir).resolve()
    lock_fd = -1
    try:
        lock_path = _turn_lease_path(profile_path, sid)
        if lock_path.is_symlink():
            yield
            return
        lock_fd = os.open(lock_path, os.O_CREAT | os.O_RDWR | _O_NOFOLLOW | os.O_CLOEXEC, 0o600)
        fcntl.flock(lock_fd, fcntl.LOCK_SH)
    except OSError:
        if lock_fd >= 0:
            with contextlib.suppress(OSError):
                os.close(lock_fd)
        yield
        return
    try:
        yield
    finally:
        with contextlib.suppress(OSError):
            fcntl.flock(lock_fd, fcntl.LOCK_UN)
        with contextlib.suppress(OSError):
            os.close(lock_fd)


@contextlib.contextmanager
def _exclusive_turn_lease(profile_path: Path, hermes_sid: str):
    """Hold an exclusive non-blocking turn lease across handoff staging + CAS + cleanup."""
    sid = str(hermes_sid or "").strip()
    if not sid:
        yield
        return
    lock_path = _turn_lease_path(profile_path, sid)
    if lock_path.is_symlink():
        raise HandoffError("unsafe turn-lease lockfile symlink", status_code=503)
    lock_fd = os.open(lock_path, os.O_CREAT | os.O_RDWR | _O_NOFOLLOW | os.O_CLOEXEC, 0o600)
    try:
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise HandoffError("当前会话正在运行回合，请等待回合完成后再切换账号", status_code=409) from None
        try:
            yield
        finally:
            with contextlib.suppress(OSError):
                fcntl.flock(lock_fd, fcntl.LOCK_UN)
    finally:
        with contextlib.suppress(OSError):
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


def _stage_sqlite_backup(src_base: Path, dst_base: Path, agy_sid: str) -> tuple[Path, Path, Path]:
    """Validate source SQLite + sidecars via dir_fd/O_NOFOLLOW and stage backup into *tmp*."""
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
    for suffix in ("-wal", "-shm", "-journal"):
        side = dst_db.with_name(dst_db.name + suffix)
        if side.is_symlink():
            raise HandoffError("destination sidecar is a symlink", status_code=503)

    tmp = dst_db.with_name(f".{dst_db.name}.handoff.{os.getpid()}.{threading.get_ident()}.tmp")
    if tmp.exists():
        with contextlib.suppress(OSError):
            tmp.unlink()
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
    return dst_conv, dst_db, tmp


def _install_staged_db(dst_conv: Path, dst_db: Path, tmp: Path) -> Optional[Path]:
    """Atomically install staged *tmp* over *dst_db*, returning backup path if *dst_db* existed."""
    for suffix in ("-wal", "-shm", "-journal"):
        side = dst_db.with_name(dst_db.name + suffix)
        if side.is_symlink():
            raise HandoffError("destination sidecar is a symlink", status_code=503)
        if side.exists():
            side.unlink()
    old_db: Optional[Path] = None
    if dst_db.exists():
        cand = dst_db.with_name(f".{dst_db.name}.old.{os.getpid()}.{threading.get_ident()}.tmp")
        if cand.exists():
            cand.unlink()
        os.replace(dst_db, cand)
        old_db = cand
    try:
        os.replace(tmp, dst_db)
        _fsync_dir(dst_conv)
    except Exception:
        if old_db is not None and old_db.exists() and not dst_db.exists():
            with contextlib.suppress(OSError):
                os.replace(old_db, dst_db)
        raise
    return old_db


def _atomic_backup_sqlite(src_base: Path, dst_base: Path, agy_sid: str) -> None:
    """Validate source SQLite + sidecars via dir_fd/O_NOFOLLOW and atomically backup into destination."""
    dst_conv, dst_db, tmp = _stage_sqlite_backup(src_base, dst_base, agy_sid)
    old_db: Optional[Path] = None
    try:
        old_db = _install_staged_db(dst_conv, dst_db, tmp)
    finally:
        if tmp.exists():
            with contextlib.suppress(OSError):
                tmp.unlink()
        if old_db is not None and old_db.exists():
            with contextlib.suppress(OSError):
                old_db.unlink()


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


def _stage_brain_copy(src_base: Path, dst_base: Path, agy_sid: str) -> Optional[tuple[Path, Path, Path]]:
    """Stage recursive regular-file copy from source brain into a temporary dir (no destination swap yet)."""
    try:
        src_brain_fd = _open_dir_chain(src_base, (".gemini", "antigravity-cli", "brain", agy_sid), missing_status=404)
    except HandoffError as exc:
        if exc.status_code == 404:
            return None
        raise

    dst_brain_parent = _ensure_safe_dst_tree(dst_base, "brain")
    dst_dir = dst_brain_parent / agy_sid
    if dst_dir.is_symlink():
        os.close(src_brain_fd)
        raise HandoffError("destination brain path is a symlink", status_code=503)
    stamp = f"{os.getpid()}.{threading.get_ident()}"
    tmp_dir = dst_brain_parent / f".{agy_sid}.handoff.{stamp}.tmp"
    if tmp_dir.exists():
        shutil.rmtree(tmp_dir, ignore_errors=True)
    try:
        tmp_dir.mkdir(mode=0o700, parents=False, exist_ok=False)
        _copy_fd_tree(src_brain_fd, tmp_dir)
        _fsync_dir(tmp_dir)
        return dst_brain_parent, dst_dir, tmp_dir
    except Exception:
        if tmp_dir.exists():
            shutil.rmtree(tmp_dir, ignore_errors=True)
        raise
    finally:
        os.close(src_brain_fd)


def _install_staged_brain(dst_brain_parent: Path, dst_dir: Path, tmp_dir: Path) -> Optional[Path]:
    """Atomically install staged *tmp_dir* over *dst_dir*, returning backup path if *dst_dir* existed."""
    if dst_dir.is_symlink():
        raise HandoffError("destination brain path is a symlink", status_code=503)
    stamp = f"{os.getpid()}.{threading.get_ident()}"
    old_dir: Optional[Path] = None
    if dst_dir.exists():
        cand = dst_brain_parent / f".{dst_dir.name}.old.{stamp}.tmp"
        if cand.exists():
            shutil.rmtree(cand, ignore_errors=True)
        os.replace(dst_dir, cand)
        old_dir = cand
    try:
        os.replace(tmp_dir, dst_dir)
        _fsync_dir(dst_brain_parent)
    except Exception:
        if old_dir is not None and old_dir.exists() and not dst_dir.exists():
            with contextlib.suppress(OSError):
                os.replace(old_dir, dst_dir)
        raise
    return old_dir


def _copy_dir_no_symlinks(src_base: Path, dst_base: Path, agy_sid: str) -> bool:
    """Recursively copy regular files from source brain into destination brain via dir_fd/O_NOFOLLOW."""
    staged = _stage_brain_copy(src_base, dst_base, agy_sid)
    if staged is None:
        return False
    dst_brain_parent, dst_dir, tmp_dir = staged
    old_dir: Optional[Path] = None
    try:
        old_dir = _install_staged_brain(dst_brain_parent, dst_dir, tmp_dir)
        return True
    finally:
        if tmp_dir.exists():
            shutil.rmtree(tmp_dir, ignore_errors=True)
        if old_dir is not None and old_dir.exists():
            shutil.rmtree(old_dir, ignore_errors=True)


def _rollback_installed_artifacts(
    dst_db: Optional[Path],
    old_db: Optional[Path],
    dst_dir: Optional[Path],
    old_dir: Optional[Path],
) -> None:
    """Restore pre-existing destination artifacts or delete newly created ones on failed commit."""
    if dst_db is not None:
        if old_db is not None and old_db.exists():
            with contextlib.suppress(OSError):
                os.replace(old_db, dst_db)
        else:
            with contextlib.suppress(OSError):
                dst_db.unlink(missing_ok=True)
    if dst_dir is not None:
        if old_dir is not None and old_dir.exists():
            if dst_dir.exists():
                shutil.rmtree(dst_dir, ignore_errors=True)
            with contextlib.suppress(OSError):
                os.replace(old_dir, dst_dir)
        elif dst_dir.exists():
            shutil.rmtree(dst_dir, ignore_errors=True)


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


def _sessions_has_cwd(con: sqlite3.Connection) -> bool:
    try:
        return any(row[1] == "cwd" for row in con.execute("PRAGMA table_info(sessions)").fetchall())
    except Exception:
        return False


def _read_session_row(con: sqlite3.Connection, sid: str) -> tuple[Any, ...]:
    cwd_expr = "COALESCE(cwd, '')" if _sessions_has_cwd(con) else "''"
    row = con.execute(
        f"""
        SELECT model, model_config,
               COALESCE(api_call_count, 0), COALESCE(input_tokens, 0),
               COALESCE(cache_read_tokens, 0), COALESCE(cache_write_tokens, 0),
               COALESCE(output_tokens, 0), COALESCE(last_activity_at, ended_at, started_at),
               {cwd_expr}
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


def _profile_sandbox_enabled(profile_path: Path | None) -> bool:
    raw_env = os.environ.get("HERMES_AGY_SANDBOX")
    if isinstance(raw_env, str) and raw_env.strip():
        low = raw_env.strip().lower()
        if low in ("1", "true", "yes", "on"):
            return True
        if low in ("0", "false", "no", "off"):
            return False
    if profile_path is not None:
        cfg_file = Path(profile_path) / "config.yaml"
        if cfg_file.is_file():
            with contextlib.suppress(Exception):
                import yaml
                data = yaml.safe_load(cfg_file.read_text(encoding="utf-8", errors="replace")) or {}
                entry = ((data.get("plugins") or {}).get("entries") or {}).get("agy-acp-spike")
                if isinstance(entry, dict) and isinstance(entry.get("sandbox"), bool):
                    return entry["sandbox"]
    return True


def _validate_managed_workspace(dst_base: Path, raw_cwd: str, *, profile_path: Path | None = None) -> None:
    """Enforce ``account_runtime.command`` workspace rules BEFORE migrating files or state.db."""
    cwd_text = str(raw_cwd or "").strip()
    if not cwd_text:
        return
    if os.name == "posix" and os.path.realpath(cwd_text) == "/":
        cwd_text = os.path.realpath(str(Path.home()))
    try:
        work = Path(cwd_text).expanduser().resolve(strict=True)
    except OSError:
        raise HandoffError(
            "当前会话工作目录无效或不可访问，无法迁入受管账号；请切换到独立项目目录后新建会话。",
            status_code=400,
        ) from None
    restrict_workspace = _profile_sandbox_enabled(profile_path)
    userhomes = {Path.home().resolve()}
    with contextlib.suppress(Exception):
        import pwd
        userhomes.add(Path(pwd.getpwuid(os.getuid()).pw_dir).resolve())
    accounts_root = dst_base.parent.parent.resolve()
    if not restrict_workspace:
        for userhome in userhomes:
            cred_dirs = (
                accounts_root,
                userhome / ".gemini",
                userhome / "Library" / "Keychains",
                Path("/Library/Keychains"),
            )
            if (
                not work.is_dir()
                or "agy-accounts" in work.parts
                or any(work == p or p in work.parents for p in cred_dirs)
            ):
                raise HandoffError(
                    "当前会话工作目录位于凭据或受管账号目录内，无法迁入；请在普通目录中新建会话后再切换账号。",
                    status_code=400,
                )
        return
    for userhome in userhomes:
        private = [
            accounts_root,
            userhome / ".gemini",
            userhome / ".hermes",
            userhome / "Library",
            userhome / ".ssh",
            userhome / ".config",
            userhome / ".aws",
            userhome / ".gnupg",
            userhome / ".kube",
            userhome / ".docker",
            userhome / ".netrc",
            userhome / ".npmrc",
            userhome / ".pypirc",
            Path("/Library/Keychains"),
        ]
        if (
            not work.is_dir()
            or "agy-accounts" in work.parts
            or any(work == p or work in p.parents or p in work.parents for p in private)
        ):
            raise HandoffError(
                "当前会话工作目录（如 HOME、根目录或凭据/配置目录）受受管账号沙箱限制，无法迁入；"
                "请先在独立项目目录中新建会话后再切换账号。",
                status_code=400,
            )


def _iter_loaded_plugin_modules(suffix: str) -> list[Any]:
    """Return every loaded module instance matching *suffix* across all plugin namespace copies."""
    seen_ids: set[int] = set()
    mods: list[Any] = []
    for name, mod in list(sys.modules.items()):
        if mod is None or not name.endswith(suffix):
            continue
        if (
            "agy_acp_spike" not in name
            and "_hermes_agy_acp_spike_runtime" not in name
        ):
            continue
        mid = id(mod)
        if mid not in seen_ids:
            seen_ids.add(mid)
            mods.append(mod)
    return mods


def _evict_pooled_session_all(agy_sid: str) -> None:
    targets = _iter_loaded_plugin_modules(".core.acp_client")
    try:
        from ..core import acp_client
        if id(acp_client) not in {id(m) for m in targets}:
            targets.append(acp_client)
    except Exception:
        pass
    for mod in targets:
        fn = getattr(mod, "evict_pooled_session", None)
        if callable(fn):
            with contextlib.suppress(Exception):
                fn(agy_sid, close_bridges=True)


def _has_active_turn(profile_path: Path, hermes_sid: str, agy_sid: str) -> bool:
    """Return True if an active turn in any loaded copy or process is using *agy_sid* or *hermes_sid*."""
    acp_mods = _iter_loaded_plugin_modules(".core.acp_client")
    try:
        from ..core import acp_client
        if id(acp_client) not in {id(m) for m in acp_mods}:
            acp_mods.append(acp_client)
    except Exception:
        pass
    for mod in acp_mods:
        try:
            pool = getattr(mod, "_POOL", None)
            if pool is not None and hasattr(pool, "_lock") and hasattr(pool, "_checked_out"):
                with pool._lock:
                    if agy_sid and agy_sid in pool._checked_out:
                        return True
        except Exception:
            pass

    adp_mods = _iter_loaded_plugin_modules(".core.adapter")
    try:
        from ..core import adapter
        if id(adapter) not in {id(m) for m in adp_mods}:
            adp_mods.append(adapter)
    except Exception:
        pass
    prof_res = profile_path.resolve()
    for mod in adp_mods:
        try:
            lock = getattr(mod, "_ACTIVE_BRIDGE_LOCK", None)
            turns = getattr(mod, "_ACTIVE_BRIDGE_TURNS", None)
            if lock is not None and turns is not None:
                with lock:
                    for (p_key, s_key), cnt in turns.items():
                        if s_key == hermes_sid and cnt > 0 and Path(p_key).resolve() == prof_res:
                            return True
        except Exception:
            pass
    return False


def _db_baseline_from_splits(agy_state: dict[str, Any], splits: list[dict[str, Any]]) -> dict[str, int]:
    raw: Any = None
    for sp in reversed(splits):
        if isinstance(sp, dict) and isinstance(sp.get("db_usage_baseline"), dict):
            raw = sp["db_usage_baseline"]
            break
    if raw is None and isinstance(agy_state.get("db_usage_baseline"), dict):
        raw = agy_state["db_usage_baseline"]
    if not isinstance(raw, dict):
        return {"api_call_count": 0, "input_tokens": 0, "cache_read_tokens": 0, "cache_write_tokens": 0, "output_tokens": 0}
    return {
        "api_call_count": max(0, int(raw.get("api_call_count") or 0)),
        "input_tokens": max(0, int(raw.get("input_tokens") or 0)),
        "cache_read_tokens": max(0, int(raw.get("cache_read_tokens") or 0)),
        "cache_write_tokens": max(0, int(raw.get("cache_write_tokens") or 0)),
        "output_tokens": max(0, int(raw.get("output_tokens") or 0)),
    }


def _reconcile_pending_splits(
    profile_path: Path,
    state_db: Path,
    sid: str,
    agy_sid: str,
    dst_key: str,
    dst_base: Path,
    store: Any,
    account_usage: Any,
) -> bool:
    """Persist any unpersisted handoff ledger splits and clean up preserved source files."""
    con = sqlite3.connect(f"{state_db.as_uri()}?mode=ro", uri=True, timeout=5.0)
    try:
        row = _read_session_row(con, sid)
    finally:
        con.close()
    _model, raw_cfg, *_rest = row
    mc, agy_state, cur_agy_sid, cur_key = _parse_agy_binding(raw_cfg)
    splits = agy_state.get("handoff_splits")
    if not isinstance(splits, list):
        return False
    pending_indices = [
        idx for idx, sp in enumerate(splits)
        if isinstance(sp, dict) and sp.get("ledger_persisted") is False and isinstance(sp.get("pending_ledger"), dict)
    ]
    if not pending_indices:
        return False

    reconciled_sources: list[tuple[int, str, str, Path]] = []
    for idx in pending_indices:
        seg = splits[idx]["pending_ledger"]
        p_acct = str(seg.get("account_id") or "").strip()
        p_agy_sid = str(seg.get("agy_sid") or cur_agy_sid).strip()
        p_home = None if p_acct == "system" else account_usage._resolve_managed_home(
            profile_path, p_acct, homes_dir=getattr(store, "homes_dir", None),
        )
        p_src_base = Path.home() if p_acct == "system" else p_home
        fallback_home = None if dst_key == "system" else dst_base
        p_excl = frozenset(
            str(c).strip().lower()
            for c in (seg.get("exclude_child_sids") or ())
            if isinstance(c, str) and c.strip()
        )
        try:
            account_usage.snapshot_handoff_segment(
                profile_path,
                account_id=p_acct,
                agy_sid=p_agy_sid,
                hermes_sid=str(seg.get("hermes_sid") or sid),
                sess_model=str(seg.get("sess_model") or ""),
                api_calls=int(seg.get("api_calls") or 0),
                s_in=int(seg.get("s_in") or 0),
                s_cr=int(seg.get("s_cr") or 0),
                s_cw=int(seg.get("s_cw") or 0),
                s_out=int(seg.get("s_out") or 0),
                session_ts_ms=seg.get("ts_ms"),
                managed_home=p_home,
                start_step=int(seg.get("start_step") or 0),
                end_step=seg.get("end_step"),
                exclude_child_sids=p_excl,
                db_baseline=seg.get("db_baseline") if isinstance(seg.get("db_baseline"), dict) else None,
                seg_key_override=str(seg.get("seg_key") or "") or None,
                fallback_home=fallback_home,
            )
        except OSError as exc:
            raise HandoffError(
                "补记历史用量账本失败，已保留源账号会话文件以便重试",
                status_code=503,
                applied=True,
                ledger_pending=True,
            ) from exc
        if p_src_base is not None:
            reconciled_sources.append((idx, p_acct, p_agy_sid, p_src_base))

    _mark_splits_persisted(state_db, sid, [str(splits[i]["pending_ledger"].get("seg_key") or "") for i in pending_indices])
    for _idx, p_acct, p_agy_sid, p_src_base in reconciled_sources:
        if p_acct != cur_key and p_agy_sid == agy_sid and p_src_base.resolve() != dst_base.resolve():
            _remove_single_session_files(p_src_base, p_agy_sid)
    return True


def _mark_splits_persisted(state_db: Path, sid: str, seg_keys: list[str]) -> None:
    key_set = {k for k in seg_keys if k}
    if not key_set:
        return
    with contextlib.suppress(Exception):
        rw = sqlite3.connect(str(state_db), timeout=5.0)
        try:
            for _ in range(3):
                rw.execute("BEGIN IMMEDIATE")
                row = _read_session_row(rw, sid)
                raw_cfg = row[1]
                mc, agy_state, _agy_sid, _src_key = _parse_agy_binding(raw_cfg)
                splits = agy_state.get("handoff_splits")
                if not isinstance(splits, list):
                    rw.rollback()
                    return
                changed = False
                new_splits = []
                for sp in splits:
                    if isinstance(sp, dict) and sp.get("ledger_persisted") is False:
                        pend = sp.get("pending_ledger")
                        if isinstance(pend, dict) and str(pend.get("seg_key") or "") in key_set:
                            sp = dict(sp)
                            sp["ledger_persisted"] = True
                            sp.pop("pending_ledger", None)
                            changed = True
                    new_splits.append(sp)
                if not changed:
                    rw.rollback()
                    return
                agy_state["handoff_splits"] = new_splits
                mc["agy_acp_session"] = agy_state
                new_raw = json.dumps(mc, ensure_ascii=False)
                cur = rw.execute(
                    "UPDATE sessions SET model_config = ? WHERE id = ? AND model_config = ?",
                    (new_raw, sid, raw_cfg),
                )
                if cur.rowcount == 1:
                    rw.commit()
                    return
                rw.rollback()
        finally:
            rw.close()


def handoff_session(
    profile_dir: str | Path,
    hermes_sid: str,
    dst_account_id: str | None,
    *,
    store: Any = None,
    before_commit: Any = None,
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
    dst_label = "本机系统登录" if canon_dst is None else (store.label(canon_dst) or canon_dst)

    state_db = profile_path / "state.db"
    if not state_db.is_file():
        raise HandoffError("session store unavailable", status_code=404)

    with _locked_handoff(profile_path):
        dst_base = Path.home() if canon_dst is None else store.account_home(canon_dst)
        # 1. Read the Hermes session row & current AGY binding.
        con = sqlite3.connect(f"{state_db.as_uri()}?mode=ro", uri=True, timeout=5.0)
        try:
            row = _read_session_row(con, sid)
        finally:
            con.close()

        sess_model, raw_cfg, api_calls, s_in, s_cr, s_cw, s_out, ts_s, db_cwd = row
        mc, agy_state, agy_sid, src_key = _parse_agy_binding(raw_cfg)
        initial_epoch = int(agy_state.get("binding_epoch") or 0)
        initial_top_epoch = int(mc.get("agy_acp_binding_epoch") or 0)

        if src_key == dst_key:
            reconciled = _reconcile_pending_splits(
                profile_path, state_db, sid, agy_sid, dst_key, dst_base, store, account_usage,
            )
            if before_commit is not None:
                before_commit()
            res: dict[str, Any] = {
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
            if reconciled:
                res["reconciled_ledger"] = True
            return res

        with _exclusive_turn_lease(profile_path, sid):
            # Precheck A08: managed workspace policy BEFORE touching files, state.db, or account selection.
            if canon_dst is not None:
                _validate_managed_workspace(dst_base, str(agy_state.get("cwd") or db_cwd or "").strip(), profile_path=profile_path)

            # Precheck A09: refuse handoff while an active turn lease is running.
            if _has_active_turn(profile_path, sid, agy_sid):
                raise HandoffError("当前会话正在运行回合，请等待回合完成后再切换账号", status_code=409)

            src_managed_home = None if src_key == "system" else account_usage._resolve_managed_home(
                profile_path, src_key, homes_dir=getattr(store, "homes_dir", None),
            )
            if src_key != "system" and src_managed_home is None:
                raise HandoffError("source account home unavailable", status_code=404)
            src_base = Path.home() if src_key == "system" else src_managed_home  # type: ignore[assignment]

            # 2. Evict any live pooled ACP process holding this session so WAL flushes cleanly.
            _evict_pooled_session_all(agy_sid)
            if _has_active_turn(profile_path, sid, agy_sid):
                raise HandoffError("当前会话正在运行回合，请等待回合完成后再切换账号", status_code=409)

            # 3. Stage conversations/<agy_sid>.db + brain/<agy_sid>/ in temporary files FIRST.
            #    Destination files, account_store, ledger, and state.db remain untouched if staging fails.
            dst_conv, dst_db, tmp_db = _stage_sqlite_backup(src_base, dst_base, agy_sid)
            staged_brain: Optional[tuple[Path, Path, Path]] = None
            try:
                staged_brain = _stage_brain_copy(src_base, dst_base, agy_sid)
                if before_commit is not None:
                    before_commit()
            except Exception:
                with contextlib.suppress(OSError):
                    if tmp_db.exists():
                        tmp_db.unlink()
                if staged_brain is not None and staged_brain[2].exists():
                    shutil.rmtree(staged_brain[2], ignore_errors=True)
                raise

            # 4. Install staged artifacts into destination (keeping rollback backups until state.db commits).
            old_db: Optional[Path] = None
            old_dir: Optional[Path] = None
            installed_db: Optional[Path] = None
            installed_dir: Optional[Path] = None
            migrated_db = False
            migrated_brain = False
            try:
                old_db = _install_staged_db(dst_conv, dst_db, tmp_db)
                installed_db = dst_db
                migrated_db = True
                if staged_brain is not None:
                    b_parent, b_dir, b_tmp = staged_brain
                    old_dir = _install_staged_brain(b_parent, b_dir, b_tmp)
                    installed_dir = b_dir
                    migrated_brain = True
            except Exception:
                with contextlib.suppress(OSError):
                    if tmp_db.exists():
                        tmp_db.unlink()
                if staged_brain is not None and staged_brain[2].exists():
                    shutil.rmtree(staged_brain[2], ignore_errors=True)
                _rollback_installed_artifacts(installed_db, old_db, installed_dir, old_dir)
                raise

            # 5. Atomically update Hermes state.db binding via CAS + binding_epoch verification.
            committed_meta: Optional[dict[str, Any]] = None
            rw = sqlite3.connect(str(state_db), timeout=5.0)
            try:
                for _attempt in range(5):
                    rw.execute("BEGIN IMMEDIATE")
                    cur_row = _read_session_row(rw, sid)
                    c_model, c_raw_cfg, c_api, c_in, c_cr, c_cw, c_out, c_ts, c_db_cwd = cur_row
                    c_mc, c_agy_state, c_agy_sid, c_src_key = _parse_agy_binding(c_raw_cfg)
                    if c_agy_sid != agy_sid:
                        rw.rollback()
                        raise HandoffError(
                            "会话在迁移期间已重新绑定到新的 AGY 会话，已中止迁移并保留新会话数据",
                            status_code=409,
                        )
                    if (
                        int(c_agy_state.get("binding_epoch") or 0) != initial_epoch
                        or int(c_mc.get("agy_acp_binding_epoch") or 0) != initial_top_epoch
                    ):
                        rw.rollback()
                        raise HandoffError("会话绑定世代在迁移期间已变化，请重试", status_code=409)
                    if _has_active_turn(profile_path, sid, c_agy_sid):
                        rw.rollback()
                        raise HandoffError("当前会话正在运行回合，已中止迁移", status_code=409)
                    if c_src_key == dst_key:
                        rw.rollback()
                        _rollback_installed_artifacts(installed_db, old_db, installed_dir, old_dir)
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
                    if canon_dst is not None:
                        _validate_managed_workspace(dst_base, str(c_agy_state.get("cwd") or c_db_cwd or "").strip(), profile_path=profile_path)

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
                    has_parent_events = bool(parent_events)
                    prev_baseline = _db_baseline_from_splits(c_agy_state, existing_splits)
                    new_baseline = {
                        "api_call_count": max(0, int(c_api or 0)),
                        "input_tokens": max(0, int(c_in or 0)),
                        "cache_read_tokens": max(0, int(c_cr or 0)),
                        "cache_write_tokens": max(0, int(c_cw or 0)),
                        "output_tokens": max(0, int(c_out or 0)),
                    }
                    d_api = max(0, new_baseline["api_call_count"] - prev_baseline["api_call_count"])
                    d_in = max(0, new_baseline["input_tokens"] - prev_baseline["input_tokens"])
                    d_cr = max(0, new_baseline["cache_read_tokens"] - prev_baseline["cache_read_tokens"])
                    d_cw = max(0, new_baseline["cache_write_tokens"] - prev_baseline["cache_write_tokens"])
                    d_out = max(0, new_baseline["output_tokens"] - prev_baseline["output_tokens"])
                    new_children = {c.lower() for c in descendant_sids if _UUID_RE.fullmatch(c)} - prev_children
                    has_db_delta = (not has_parent_events) and (d_api > 0 or d_in > 0 or d_cr > 0 or d_cw > 0 or d_out > 0)
                    needs_ledger = (step_count > prev_offset) or has_db_delta or bool(new_children)

                    c_ts_ms = int(float(c_ts) * 1000) if isinstance(c_ts, (int, float)) and c_ts > 0 else None
                    if has_parent_events:
                        seg_key = f"{c_src_key}:{c_agy_sid}:handoff:{max(0, int(prev_offset))}:{step_count}"
                    else:
                        db_seq = sum(
                            1 for sp in existing_splits
                            if sp.get("account_id") == c_src_key and not sp.get("has_parent_events", True)
                        )
                        base_seg = f"{c_src_key}:{c_agy_sid}:handoff:{max(0, int(prev_offset))}:all"
                        seg_key = base_seg if db_seq == 0 else f"{base_seg}:{db_seq}"

                    next_splits = list(existing_splits)
                    if needs_ledger:
                        next_splits.append({
                            "account_id": c_src_key,
                            "start": prev_offset,
                            "end": step_count,
                            "at": int(time.time()),
                            "has_parent_events": has_parent_events,
                            "db_usage_baseline": new_baseline,
                            "ledger_persisted": False,
                            "pending_ledger": {
                                "seg_key": seg_key,
                                "account_id": c_src_key,
                                "agy_sid": c_agy_sid,
                                "hermes_sid": sid,
                                "sess_model": str(c_model or ""),
                                "api_calls": new_baseline["api_call_count"],
                                "s_in": new_baseline["input_tokens"],
                                "s_cr": new_baseline["cache_read_tokens"],
                                "s_cw": new_baseline["cache_write_tokens"],
                                "s_out": new_baseline["output_tokens"],
                                "ts_ms": c_ts_ms,
                                "start_step": prev_offset,
                                "end_step": step_count if has_parent_events else None,
                                "exclude_child_sids": sorted(prev_children),
                                "db_baseline": prev_baseline,
                            },
                        })
                    elif any(new_baseline.values()) and new_baseline != prev_baseline:
                        next_splits.append({
                            "account_id": c_src_key,
                            "start": prev_offset,
                            "end": step_count,
                            "at": int(time.time()),
                            "has_parent_events": has_parent_events,
                            "db_usage_baseline": new_baseline,
                            "ledger_persisted": True,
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
                            "api_calls": new_baseline["api_call_count"],
                            "s_in": new_baseline["input_tokens"],
                            "s_cr": new_baseline["cache_read_tokens"],
                            "s_cw": new_baseline["cache_write_tokens"],
                            "s_out": new_baseline["output_tokens"],
                            "ts_ms": c_ts_ms,
                            "prev_offset": prev_offset,
                            "step_count": step_count,
                            "has_parent_events": has_parent_events,
                            "prev_children": prev_children,
                            "descendant_sids": descendant_sids,
                            "prev_baseline": prev_baseline,
                            "needs_ledger": needs_ledger,
                            "seg_key": seg_key,
                        }
                        break
                    rw.rollback()
                else:
                    raise HandoffError("session state changed concurrently during handoff", status_code=409)
            except Exception:
                with contextlib.suppress(Exception):
                    rw.rollback()
                if src_base.resolve() != dst_base.resolve():
                    _rollback_installed_artifacts(installed_db, old_db, installed_dir, old_dir)
                raise
            finally:
                rw.close()

            # Safe to delete destination rollback backups once state.db committed.
            if old_db is not None and old_db.exists():
                with contextlib.suppress(OSError):
                    old_db.unlink()
            if old_dir is not None and old_dir.exists():
                shutil.rmtree(old_dir, ignore_errors=True)

            assert committed_meta is not None
            final_src_key = committed_meta["src_key"]
            final_agy_sid = agy_sid  # Never clean an uncopied UUID
            final_src_home = committed_meta["src_home"]
            final_step_count = committed_meta["step_count"]
            final_prev_offset = committed_meta["prev_offset"]
            final_ts_ms = committed_meta["ts_ms"]

            # 6. Clear in-process caches & evict stale pooled CLI across all loaded plugin copies.
            for mod in _iter_loaded_plugin_modules(".core.adapter"):
                with contextlib.suppress(Exception):
                    mod._memory.pop((str(profile_path), sid), None)
                    mod._memory.pop(mod._memory_key(sid), None)
            with contextlib.suppress(Exception):
                from ..core import adapter as _adp
                _adp._memory.pop((str(profile_path), sid), None)
                _adp._memory.pop(_adp._memory_key(sid), None)
            with contextlib.suppress(Exception):
                with account_usage._lock:
                    account_usage._usage_cache.pop(str(profile_path), None)
            _evict_pooled_session_all(final_agy_sid)

            # 7. ONLY AFTER state.db commit succeeds, persist disjoint handoff segment BEFORE cleaning source.
            if committed_meta["needs_ledger"]:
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
                        db_baseline=committed_meta["prev_baseline"],
                        seg_key_override=committed_meta["seg_key"],
                        fallback_home=None if dst_key == "system" else dst_base,
                    )
                except OSError as exc:
                    logger.warning("agy handoff: failed to persist handoff usage segment; keeping source", exc_info=True)
                    raise HandoffError(
                        "会话已切换至目标账号，但用量账本写入失败；源账号会话文件已保留，重试同一目标即可补账并完成清理",
                        status_code=503,
                        applied=True,
                        ledger_pending=True,
                    ) from exc
                _mark_splits_persisted(state_db, sid, [committed_meta["seg_key"]])

            # 8. Remove ONLY the copied source session files AFTER ledger persistence succeeded.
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
