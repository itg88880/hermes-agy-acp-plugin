"""Official native sign-in for one managed AGY account, driven from a Terminal window.

Nothing about a Google login passes through Hermes. The operator types credentials only into
Google's own ``agy acp --login`` running on the Terminal's tty, opens the URL the CLI prints,
and Hermes only reads back what the CLI already wrote on disk. No OAuth code, URL, token or
raw stdout leaves this module: a status reply carries an email address and a short reason code.

The work is split so that no daemon is needed:

* this daemon builds a private, persistent *attempt* (0700/0600) under ``the profile's account-store root ``login/<id>````,
  writes a trusted ``.command`` (explicitly quoted absolute paths, ``env -i``) and opens it in
  Terminal.app;
* the SAME file is the terminal worker (``--worker``): it execs the pinned, sandboxed CLI from
  ``account_runtime.command`` with the Terminal's own tty (so the CLI prints its URL there and
  pastes its code there), persists nothing but exit state, and owns cancellation/timeout of its
  own child without a stale-pid kill;
* a ``GET`` (the UI poll) reads the worker's exit receipt and, once only, verifies identity
  from a fresh isolated account plus an independent zero-turn ``/usage``, then registers it.

An attempt is only actionable while it is the claimed one: ``_set_status`` re-reads the on-disk
metadata, so a superseded, cancelled or expired attempt can never register late.
"""

from __future__ import annotations

import argparse
import contextlib
import importlib.util
import json
import os
import re
import secrets
import shlex
import signal
import stat
import subprocess
import sys
import threading
import time
import types
from pathlib import Path
from typing import Any, Optional

SANDBOX = '/usr/bin/sandbox-exec'
OPEN = '/usr/bin/open'
TERMINALS = (
    '/System/Applications/Utilities/Terminal.app',
    '/Applications/Utilities/Terminal.app',
    '/Applications/Terminal.app',
)
AGY = Path.home() / '.gemini/bin/agy'

ID = re.compile(r'[0-9a-f]{32}\Z')
EMAIL = re.compile(r"[^\s@,;<>()'\"]+@[^\s@,;<>()'\"]+\.[A-Za-z]{2,}")
LIVE = ('running', 'verifying')

#: How long an open attempt may take before it expires (seconds).
TTL = 900
#: How long the worker lets a cancelled CLI wind down before SIGKILL.
GRACE = 6
#: Private material is capped: no attempt file may grow past these.
READ_CAP = 64 * 1024
LOG_TAIL = 128 * 1024
LOG_LINES = 400

_DIR = Path(__file__).resolve().parent
_PKG = 'hermes_agy_acp_login'
#: Reentrant: transitions take it, and a caller holding it may re-enter.
_lock = threading.RLock()
#: In-process active ``_verify`` leases: ``(attempt_id, nonce)``.
_verifying_in_process: set[tuple[str, str]] = set()


class BadRequest(ValueError):
    """A request the operator can correct (400)."""


class Unsupported(RuntimeError):
    """The host cannot run the gated flow at all (503)."""


# ── module loading ────────────────────────────────────────────────────────────────────────────
# This file is loaded twice: as a single plugin file (no package, so no relative import) and as
# ``python login.py --worker``. Siblings are therefore loaded under one synthetic package, which
# keeps their own relative imports (``account_runtime`` -> ``quota_windows``) working.

def _package(name: str) -> str:
    """The namespace siblings are imported through; registered once so ``from .x`` and ``from ..y`` keep working."""
    if __package__:
        return __package__
    root_pkg = _PKG
    if root_pkg not in sys.modules:
        root_mod = types.ModuleType(root_pkg)
        root_mod.__path__ = [str(_DIR.parent)]  # type: ignore[attr-defined]
        root_mod.__package__ = root_pkg
        sys.modules[root_pkg] = root_mod
    sub_pkg = f'{root_pkg}.accounts'
    if sub_pkg not in sys.modules:
        sub_mod = types.ModuleType(sub_pkg)
        sub_mod.__path__ = [str(_DIR)]  # type: ignore[attr-defined]
        sub_mod.__package__ = sub_pkg
        sys.modules[sub_pkg] = sub_mod
    return sub_pkg


def _sibling(name: str):
    full = f'{_package(name)}.{name}'
    module = sys.modules.get(full)
    if module is not None:
        return module
    spec = importlib.util.spec_from_file_location(full, _DIR / f'{name}.py')
    if spec is None or spec.loader is None:
        raise ImportError(f'missing module {name}')
    module = importlib.util.module_from_spec(spec)
    sys.modules[full] = module
    spec.loader.exec_module(module)
    return module


def _runtime():
    return _sibling('account_runtime')


def _now() -> int:
    return int(time.time())


# ── private filesystem core ──────────────────────────────────────────────────────────────────
# Every managed file is reached through a held O_NOFOLLOW directory fd, so a symlink swapped in
# on the final component (or on the attempt directory itself) is never followed. Temps are unique
# and O_EXCL. Reads are bounded at fd level and require an owned regular file. Anything irregular
# reads as absent, which makes every caller fail closed.

_NOFOLLOW = os.O_NOFOLLOW | os.O_CLOEXEC


def _owned(info: os.stat_result, directory: bool) -> bool:
    kind = stat.S_ISDIR(info.st_mode) if directory else stat.S_ISREG(info.st_mode)
    return kind and info.st_uid == os.getuid()


def _ensure_dir(path: Path) -> Path:
    """Create or validate one private directory; an existing symlink is refused, not traversed."""
    try:
        info = path.lstat()
    except FileNotFoundError:
        path.mkdir(mode=0o700, parents=True, exist_ok=True)
        info = path.lstat()
    if not _owned(info, True):
        raise ValueError(f'{path} is not a private directory')
    if info.st_mode & 0o077:
        os.chmod(path, 0o700)
    return path


def _open_dir(path: Path) -> int:
    fd = os.open(path, os.O_RDONLY | _NOFOLLOW | os.O_DIRECTORY)
    try:
        info = os.fstat(fd)
        if not _owned(info, True):
            raise ValueError(f'{path} is not a private directory')
        if info.st_mode & 0o077:
            os.fchmod(fd, 0o700)
    except BaseException:
        os.close(fd)
        raise
    return fd


def _read_at(fd: int, cap: int = READ_CAP) -> Optional[bytes]:
    """Size-bounded read from an open fd; None when it is not an owned regular file of size ≤ cap."""
    info = os.fstat(fd)
    if not _owned(info, False) or info.st_size > cap:
        return None
    chunks, left = [], cap
    while left > 0:
        block = os.read(fd, min(left, 65536))
        if not block:
            break
        chunks.append(block)
        left -= len(block)
    return b''.join(chunks)


def _read_path(path: Path, cap: int = READ_CAP) -> Optional[bytes]:
    """Bounded, symlink-refusing, owner-checked read of one path."""
    try:
        fd = os.open(path, os.O_RDONLY | _NOFOLLOW | os.O_NONBLOCK)
    except OSError:
        return None
    try:
        return _read_at(fd, cap)
    finally:
        os.close(fd)


def _tail_fd(fd: int, cap: int = LOG_TAIL) -> Optional[bytes]:
    """The last *cap* bytes of an owned regular file fd, read by pread (never the whole log)."""
    info = os.fstat(fd)
    if not _owned(info, False):
        return None
    offset, left, chunks = max(0, info.st_size - cap), min(cap, info.st_size), []
    while left > 0:
        block = os.pread(fd, min(left, 65536), offset)
        if not block:
            break
        chunks.append(block)
        offset += len(block)
        left -= len(block)
    return b''.join(chunks)


def _tail_path(path: Path, cap: int = LOG_TAIL) -> Optional[bytes]:
    """The last *cap* bytes of an owned regular file, read by pread (never the whole log)."""
    try:
        fd = os.open(path, os.O_RDONLY | _NOFOLLOW | os.O_NONBLOCK)
    except OSError:
        return None
    try:
        return _tail_fd(fd, cap)
    finally:
        os.close(fd)


def _read_json(path: Path) -> Optional[dict]:
    raw = _read_path(path)
    if raw is None:
        return None
    try:
        value = json.loads(raw)
    except (ValueError, UnicodeError):
        return None
    return value if isinstance(value, dict) else None


class _At:
    """One verified attempt directory, held open, with no-follow relative file operations."""

    def __init__(self, fd: int):
        self.fd = fd

    def close(self) -> None:
        with contextlib.suppress(OSError):
            os.close(self.fd)

    def write(self, name: str, data: bytes, mode: int = 0o600) -> None:
        tmp = f'.{name}.{secrets.token_hex(8)}.tmp'
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | _NOFOLLOW, mode, dir_fd=self.fd)
        try:
            try:
                view = memoryview(data)
                while view:
                    view = view[os.write(fd, view):]
                os.fchmod(fd, mode)
                os.fsync(fd)
            finally:
                os.close(fd)
            os.replace(tmp, name, src_dir_fd=self.fd, dst_dir_fd=self.fd)
        except BaseException:
            with contextlib.suppress(OSError):
                os.unlink(tmp, dir_fd=self.fd)
            raise

    def write_json(self, name: str, value: Any) -> None:
        self.write(name, json.dumps(value, sort_keys=True).encode('utf-8'))

    def read(self, name: str, cap: int = READ_CAP) -> Optional[bytes]:
        try:
            fd = os.open(name, os.O_RDONLY | _NOFOLLOW | os.O_NONBLOCK, dir_fd=self.fd)
        except OSError:
            return None
        try:
            return _read_at(fd, cap)
        finally:
            os.close(fd)

    def json(self, name: str) -> Optional[dict]:
        raw = self.read(name)
        if raw is None:
            return None
        try:
            value = json.loads(raw)
        except (ValueError, UnicodeError):
            return None
        return value if isinstance(value, dict) else None

    def exists(self, name: str) -> bool:
        try:
            os.stat(name, dir_fd=self.fd, follow_symlinks=False)
        except OSError:
            return False
        return True

    def flag(self, name: str) -> None:
        if not self.exists(name):
            self.write(name, b'')

    def unlink(self, name: str) -> None:
        with contextlib.suppress(OSError):
            os.unlink(name, dir_fd=self.fd)


def _attempt(store: Any, attempt_id: str) -> Path:
    if not isinstance(attempt_id, str) or not ID.fullmatch(attempt_id):
        raise BadRequest('invalid attempt id')
    return Path(store.root) / 'login' / attempt_id


# ── host support ─────────────────────────────────────────────────────────────────────────────

def _terminal() -> Optional[str]:
    return next((path for path in TERMINALS if Path(path).is_dir()), None)


def status_support(store: Any = None) -> tuple[bool, str]:
    """``(supported, note)``. A private loopback IP alone is never the answer: the flow needs
    macOS process isolation, the pinned CLI, a GUI Terminal and the parent's runtime."""
    if sys.platform != 'darwin':
        return False, 'macOS only'
    if not os.access(SANDBOX, os.X_OK):
        return False, 'sandbox-exec missing'
    if not os.access(AGY, os.X_OK):
        return False, 'official agy missing'
    if _terminal() is None:
        return False, 'Terminal.app unavailable'
    try:
        if not _runtime().supported():
            return False, 'account runtime unsupported'
    except Exception:
        return False, 'account runtime unavailable'
    return True, ''


# ── attempt metadata ─────────────────────────────────────────────────────────────────────────

def _meta(store: Any, attempt_id: str) -> tuple[_At, dict]:
    """Open the attempt (fail closed) and its metadata; KeyError for anything irregular."""
    directory = _attempt(store, attempt_id)
    try:
        at = _At(_open_dir(directory))
    except (OSError, ValueError):
        raise KeyError(attempt_id) from None
    meta = at.json('meta.json')
    if meta is None or meta.get('id') != attempt_id:
        at.close()
        raise KeyError(attempt_id)
    return at, meta


def _view(meta: dict) -> dict:
    """The public shape: no link, no path, no raw output."""
    view = {
        'id': meta.get('id'),
        'status': meta.get('status'),
        'label': meta.get('label') or '',
        'created_at': meta.get('created_at'),
        'expires_at': meta.get('expires_at'),
    }
    if meta.get('identity'):
        view['identity'] = meta['identity']
    if meta.get('account_id'):
        view['account_id'] = meta['account_id']
    if meta.get('detail'):
        view['detail'] = meta['detail']
    return view


def _set_status(at: _At, meta: dict, status: str, *, detail: str = '',
                identity: Optional[str] = None, account_id: Optional[str] = None,
                only_from: tuple[str, ...] = ()) -> bool:
    """CAS one metadata transition. False when the attempt moved on (stale cannot publish)."""
    with _lock:
        fresh = at.json('meta.json')
        if fresh is None or fresh.get('nonce') != meta.get('nonce'):
            return False
        if only_from and fresh.get('status') not in only_from:
            return False
        fresh['status'] = status
        fresh['detail'] = detail
        if identity:
            fresh['identity'] = identity
        if account_id:
            fresh['account_id'] = account_id
        at.write_json('meta.json', fresh)
        meta.clear()
        meta.update(fresh)
    if status in ('verified', 'failed', 'cancelled', 'expired'):
        # The native CLI keeps its own log in the home; the attempt keeps only state + receipt.
        at.unlink('worker.log')
        at.unlink('verify_receipt.json')
    return True


def _registered_by_id(store: Any, attempt_id: str) -> Optional[dict]:
    """Return the persisted roster row for *attempt_id* if already committed, else None."""
    connector = getattr(store, '_connect', None)
    if callable(connector):
        try:
            conn = connector(create=False)
        except Exception:
            conn = None
        if conn is not None:
            try:
                row = conn.execute('SELECT id, label, identity FROM accounts WHERE id = ?', (attempt_id,)).fetchone()
                return dict(row) if row is not None else None
            except Exception:
                return None
            finally:
                conn.close()
    try:
        for acct in store.accounts():
            if isinstance(acct, dict) and acct.get('id') == attempt_id:
                return dict(acct)
    except Exception:
        pass
    return None


def _valid_receipt(at: _At, fresh: dict) -> Optional[dict]:
    receipt = at.json('result.json')
    if receipt is None:
        return None
    expected = fresh.get('nonce')
    if 'nonce' not in receipt:  # a worker started before the nonce was added to job.json
        expected = (at.json('job.json') or {}).get('nonce')
    if receipt.get('nonce') != expected:
        return None  # never unlink: the live worker may already have replaced it
    return receipt


def _receipt_on_time(receipt: dict, deadline: int, expired: bool) -> bool:
    if not expired:
        return True
    receipt_at = receipt.get('at')
    return (
        isinstance(receipt_at, (int, float))
        and not isinstance(receipt_at, bool)
        and receipt_at <= deadline
    )


# ── start ────────────────────────────────────────────────────────────────────────────────────

def _new_id(login_root: Path, store: Any = None) -> str:
    while True:
        candidate = secrets.token_hex(16)
        if not (login_root / candidate).exists() and (store is None or _registered_by_id(store, candidate) is None):
            return candidate


def _cleanup_staging_home(store: Any, attempt_id: str, meta: Optional[dict] = None) -> None:
    """Remove an unregistered staging HOME after a terminal non-verified login outcome."""
    if not ID.fullmatch(str(attempt_id or '')):
        return
    homes_dir = getattr(store, 'homes_dir', None)
    discard = getattr(store, 'discard_home', None)
    if not homes_dir or not callable(discard):
        return
    if meta is not None and meta.get('home'):
        try:
            if Path(str(meta['home'])) != Path(homes_dir) / attempt_id:
                return
        except Exception:
            return
    if _registered_by_id(store, attempt_id) is not None:
        return
    with contextlib.suppress(OSError, ValueError, RuntimeError):
        discard(attempt_id)


def _command_file(at: _At, directory: Path, home: Path, job: Path) -> Path:
    """The trusted Terminal entry: quoted absolute paths only, no user shell text."""
    python = sys.executable if os.path.isabs(sys.executable or '') and os.access(sys.executable, os.X_OK) else '/usr/bin/python3'
    env = [('HOME', home), ('TMPDIR', directory), ('PATH', '/usr/bin:/bin:/usr/sbin:/sbin'),
           ('LANG', os.environ.get('LANG') if re.fullmatch(r'[A-Za-z0-9_.@-]+', os.environ.get('LANG', '')) else 'en_US.UTF-8')]
    assignments = ' '.join(shlex.quote(f'{key}={value}') for key, value in env)
    body = (
        '#!/bin/zsh\n'
        f'# agy sign-in {directory.name}: generated by Hermes, safe to delete\n'
        'umask 077\n'
        f'cd -P -- {shlex.quote(str(home))} || exit 70\n'
        f'exec /usr/bin/env -i {assignments} {shlex.quote(python)} -I -B '
        f'{shlex.quote(str(_DIR / "login.py"))} --worker {shlex.quote(str(job))}\n'
    )
    name = 'signin.command'
    at.write(name, body.encode('utf-8'), 0o700)
    return directory / name


def _open_env() -> dict:
    env = {key: os.environ[key] for key in ('HOME', 'USER', 'LOGNAME', 'LANG', 'TMPDIR')
           if key in os.environ}
    env['PATH'] = '/usr/bin:/bin:/usr/sbin:/sbin'
    return env


def start(store: Any, attempt_id: Optional[str] = None, label: Optional[str] = None) -> dict:
    """Create (or reopen) one attempt and open the official CLI in Terminal.

    ``attempt_id`` makes a retried POST idempotent: while that attempt is live the same metadata
    comes back and nothing is launched twice.
    """
    supported, note = status_support(store)
    if not supported:
        raise Unsupported(note)
    if label is not None and (not isinstance(label, str) or len(label) > 120):
        raise BadRequest('invalid label')
    login_root = _ensure_dir(Path(store.root) / 'login')
    if attempt_id is not None and (not isinstance(attempt_id, str) or not ID.fullmatch(attempt_id)):
        raise BadRequest('invalid attempt id')

    with _lock, contextlib.closing(_At(_open_dir(login_root))) as root:
        attempt_id = attempt_id or _new_id(login_root, store)
        directory = login_root / attempt_id
        created = True
        try:
            os.mkdir(attempt_id, mode=0o700, dir_fd=root.fd)
        except FileExistsError:
            created = False
        at = _At(_open_dir(directory))  # refuses a symlinked attempt directory
        try:
            meta = None if created else at.json('meta.json')
            if meta is not None:
                if meta.get('status') in LIVE and _now() <= int(meta.get('expires_at') or 0):
                    return _view(meta)  # duplicate start: one live attempt, one Terminal
                if meta.get('status') == 'verified':
                    return _view(meta)
            if _registered_by_id(store, attempt_id) is not None:
                if created:
                    at.close()
                    with contextlib.suppress(OSError):
                        os.rmdir(attempt_id, dir_fd=root.fd)
                raise BadRequest('attempt id belongs to a registered account')
            if meta is not None:
                at.unlink('cancel.flag')
                at.unlink('result.json')
                at.unlink('worker.log')
            return _start_locked(store, at, directory, attempt_id, label)
        finally:
            at.close()


def _start_locked(store: Any, at: _At, directory: Path, attempt_id: str, label: Optional[str]) -> dict:
    """Materialise one attempt: home, job, trusted command, then the Terminal window."""
    try:
        home = Path(store.account_home(attempt_id, allow_unregistered=True))
    except Exception:
        raise Unsupported('account home unavailable') from None
    now = _now()
    deadline = now + TTL
    nonce = secrets.token_hex(8)
    record = {
        'id': attempt_id,
        'status': 'running',
        'nonce': nonce,
        'home': str(home),
        'label': (label or '').strip(),
        'created_at': now,
        'expires_at': deadline,
    }
    try:
        config = _ensure_dir(home / '.gemini')  # explicit trusted config, not an ambient default
        argv, env = _runtime().command(home, ['acp', '--disable-telemetry', '--login', '--gemini-dir', str(config)])
        if not isinstance(argv, list) or not all(isinstance(item, str) for item in argv) or not argv:
            raise ValueError('empty command')
        if not os.path.isabs(argv[0]) or not isinstance(env, dict) or not all(
                isinstance(key, str) and isinstance(value, str) for key, value in env.items()):
            raise ValueError('untrusted command')
        at.write_json('job.json', {'argv': argv, 'env': env, 'home': str(home),
                                   'deadline': deadline, 'nonce': nonce,
                                   'attempt': str(directory),
                                   'cancel': str(directory / 'cancel.flag'),
                                   'result': str(directory / 'result.json')})
        command = _command_file(at, directory, home, directory / 'job.json')
    except Exception:
        record['status'], record['detail'] = 'failed', 'launch_failed'
        at.write_json('meta.json', record)
        _cleanup_staging_home(store, attempt_id, record)
        return _view(record)

    at.write_json('meta.json', record)
    try:
        done = subprocess.run([OPEN, '-a', 'Terminal', str(command)], stdin=subprocess.DEVNULL,
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                              env=_open_env(), timeout=15, check=False)
        failed = done.returncode != 0
    except (OSError, subprocess.SubprocessError):
        failed = True
    if failed:
        record['status'], record['detail'] = 'failed', 'launch_failed'
        at.write_json('meta.json', record)
        _cleanup_staging_home(store, attempt_id, record)
    return _view(record)


# ── identity (bounded, fixed native shapes only) ─────────────────────────────────────────────

def _valid_email(value: Any) -> Optional[str]:
    if not isinstance(value, str):
        return None
    text = value.strip()
    return text.lower() if len(text) <= 254 and EMAIL.fullmatch(text) else None


def _log_dirs(home: Path) -> list[Path]:
    """The explicit ``--gemini-dir`` first, the HOME fallback second."""
    return [home / '.gemini/antigravity-cli/log', home / 'antigravity-cli/log']


def _log_identity(home: Path) -> Optional[str]:
    """Last fixed sign-in line of the newest native log; bounded names, bytes and lines."""
    newest_raw: Optional[bytes] = None
    newest_at = -1.0
    o_dir = getattr(os, 'O_DIRECTORY', 0)
    o_nofollow = getattr(os, 'O_NOFOLLOW', _NOFOLLOW)
    for log_dir in _log_dirs(home):
        try:
            dir_fd = os.open(log_dir, os.O_RDONLY | o_nofollow | o_dir)
        except OSError:
            continue
        try:
            if not _owned(os.fstat(dir_fd), True):
                continue
            names = sorted((name for name in os.listdir(dir_fd) if name.endswith('.log')), reverse=True)[:200]
            for name in names:
                try:
                    fd = os.open(name, os.O_RDONLY | o_nofollow | os.O_NONBLOCK, dir_fd=dir_fd)
                except OSError:
                    continue
                try:
                    info = os.fstat(fd)
                    if not _owned(info, False):
                        continue
                    if info.st_mtime > newest_at:
                        raw = _tail_fd(fd)
                        if raw is not None:
                            newest_raw, newest_at = raw, info.st_mtime
                finally:
                    os.close(fd)
        except OSError:
            continue
        finally:
            os.close(dir_fd)
    if newest_raw is None:
        return None
    found = None
    for line in newest_raw.decode('utf-8', 'replace').splitlines()[-LOG_LINES:]:
        for pattern in (r'applyAuthResult: email=([^\s,]+)', r'authenticated successfully as (\S+)'):
            match = re.search(pattern, line)
            candidate = _valid_email(match.group(1)) if match else None
            if candidate:
                found = candidate
    return found


def _identity(home: Path) -> Optional[str]:
    """The active Google identity the NEW isolated home reports. A label proves nothing."""
    for candidate in (home / '.gemini/google_accounts.json', home / 'google_accounts.json'):
        raw = _read_path(candidate)
        if raw is None:
            continue
        try:
            index = json.loads(raw)
        except (ValueError, UnicodeError):
            continue
        active = _valid_email(index.get('active')) if isinstance(index, dict) else None
        if active:
            return active
    return _log_identity(home)


def _payload_emails(value: Any, depth: int = 0) -> set[str]:
    if depth > 8:
        return set()
    if isinstance(value, str):
        return {match.group(0).lower() for match in EMAIL.finditer(value)}
    if isinstance(value, dict):
        return set().union(*(_payload_emails(item, depth + 1) for item in value.values()), set())
    if isinstance(value, list):
        return set().union(*(_payload_emails(item, depth + 1) for item in value), set())
    return set()


# ── verification ────────────────────────────────────────────────────────────────────────────

def _verify(store: Any, at: _At, meta: dict, receipt: dict) -> None:
    """Publish exactly once: fresh isolated identity + independent zero-turn /usage."""
    state = receipt.get('state')
    if state == 'cancelled':
        _set_status(at, meta, 'cancelled', detail='cancelled_by_operator', only_from=('verifying',))
        _cleanup_staging_home(store, meta['id'], meta)
        return
    if state == 'timeout':
        _set_status(at, meta, 'expired', detail='timed_out', only_from=('verifying',))
        _cleanup_staging_home(store, meta['id'], meta)
        return
    if state != 'exited' or receipt.get('exit') != 0:
        _set_status(at, meta, 'failed', detail='sign_in_failed', only_from=('verifying',))
        _cleanup_staging_home(store, meta['id'], meta)
        return
    if at.exists('cancel.flag'):
        _set_status(at, meta, 'cancelled', detail='cancelled_by_operator', only_from=('verifying',))
        _cleanup_staging_home(store, meta['id'], meta)
        return

    home = Path(str(meta.get('home') or ''))
    email = _identity(home)
    if not email:
        _set_status(at, meta, 'failed', detail='identity_unreadable', only_from=('verifying',))
        _cleanup_staging_home(store, meta['id'], meta)
        return
    if at.exists('cancel.flag'):
        _set_status(at, meta, 'cancelled', detail='cancelled_by_operator', only_from=('verifying',))
        _cleanup_staging_home(store, meta['id'], meta)
        return
    rt = _runtime()
    payload = None
    for attempt in range(2):  # bounded reread: propagation right after sign-in may lag once
        try:
            payload = rt.quota_payload(home)
            break
        except Exception:
            if attempt:
                break
            time.sleep(1.5)
    if payload is None:
        if at.exists('cancel.flag'):
            _set_status(at, meta, 'cancelled', detail='cancelled_by_operator', only_from=('verifying',))
        else:
            _set_status(at, meta, 'failed', detail='usage_unverified', only_from=('verifying',))
        _cleanup_staging_home(store, meta['id'], meta)
        return
    reported = _payload_emails(payload)
    if reported and email not in reported:
        _set_status(at, meta, 'failed', detail='identity_mismatch', only_from=('verifying',))
        _cleanup_staging_home(store, meta['id'], meta)
        return
    model_listing_fn = getattr(rt, 'model_listing', None)
    if callable(model_listing_fn):
        try:
            raw_models = model_listing_fn(home)
        except Exception:
            raw_models = None
        if not raw_models or not _sibling('catalog').parse_listing(raw_models):
            if at.exists('cancel.flag'):
                _set_status(at, meta, 'cancelled', detail='cancelled_by_operator', only_from=('verifying',))
            else:
                _set_status(at, meta, 'failed', detail='models_unverified', only_from=('verifying',))
            _cleanup_staging_home(store, meta['id'], meta)
            return

    # Atomic boundary: re-check cancel.flag + nonce under _lock, register once, and publish meta atomically.
    with _lock:
        fresh = at.json('meta.json')
        if fresh is None or fresh.get('nonce') != meta.get('nonce') or fresh.get('status') != 'verifying':
            return
        if at.exists('cancel.flag'):
            _set_status(at, meta, 'cancelled', detail='cancelled_by_operator', only_from=('verifying',))
            _cleanup_staging_home(store, meta['id'], meta)
            return
        label = (meta.get('label') or '').strip() or email
        try:
            try:
                registered = store.add_verified(meta['id'], label, identity=email)
            except TypeError:
                registered = store.add_verified(meta['id'], label, email=email)
        except Exception:
            if at.exists('cancel.flag'):
                _set_status(at, meta, 'cancelled', detail='cancelled_by_operator', only_from=('verifying',))
            else:
                _set_status(at, meta, 'failed', detail='register_failed', only_from=('verifying',))
            _cleanup_staging_home(store, meta['id'], meta)
            return
        # A duplicate identity is adopted onto the row that already owns it, never a second row.
        adopted = registered if isinstance(registered, str) and ID.fullmatch(registered) else meta['id']
        with contextlib.suppress(OSError):
            at.write_json(
                'verify_receipt.json',
                {'nonce': meta.get('nonce'), 'account_id': adopted, 'identity': email},
            )
        if adopted != meta['id']:
            try:
                if home != store.homes_dir / meta['id']:
                    raise ValueError('unexpected staging directory')
                if (store.homes_dir / meta['id']).exists():
                    store.discard_home(meta['id'])
            except (OSError, ValueError, RuntimeError):
                _set_status(at, meta, 'failed', detail='staging_cleanup_failed', account_id=adopted,
                            only_from=('verifying',))
                return
        if at.exists('cancel.flag'):  # too late to stop it: the row is real, say how it landed
            detail = 'cancelled_during_verify'
        elif adopted != meta['id']:
            detail = 'duplicate_identity_existing_kept'
        else:
            detail = ''
        _set_status(
            at, meta, 'verified',
            detail=detail,
            identity=email,
            account_id=(adopted if adopted != meta.get('id') else None),
            only_from=('verifying',),
        )


def _recover_verifying_locked(store: Any, at: _At, meta: dict, fresh: dict, *, cancelled_intent: bool = False) -> tuple[bool, Optional[dict]]:
    """Recover a ``verifying`` attempt that is not actively executing in this process.

    Returns ``(should_reverify, receipt)``. Caller holds ``_lock``.
    """
    attempt_id = str(fresh.get('id') or '')
    nonce = str(fresh.get('nonce') or '')
    v_rec = at.json('verify_receipt.json')
    if isinstance(v_rec, dict) and v_rec.get('nonce') == fresh.get('nonce'):
        adopted = str(v_rec.get('account_id') or attempt_id)
        email = v_rec.get('identity')
        if cancelled_intent or at.exists('cancel.flag'):
            detail = 'cancelled_during_verify'
        elif adopted != attempt_id:
            detail = 'duplicate_identity_existing_kept'
        else:
            detail = ''
        _set_status(
            at, meta, 'verified',
            detail=detail,
            identity=email if isinstance(email, str) else None,
            account_id=(adopted if adopted != attempt_id else None),
            only_from=('verifying',),
        )
        return False, None

    reg = _registered_by_id(store, attempt_id)
    if reg is not None:
        email = reg.get('identity') or _identity(Path(str(fresh.get('home') or '')))
        detail = 'cancelled_during_verify' if (cancelled_intent or at.exists('cancel.flag')) else ''
        _set_status(
            at, meta, 'verified',
            detail=detail,
            identity=email if isinstance(email, str) else None,
            only_from=('verifying',),
        )
        return False, None

    if cancelled_intent or at.exists('cancel.flag'):
        _set_status(at, meta, 'cancelled', detail='cancelled_by_operator', only_from=('verifying',))
        if at.exists('result.json') or _now() > int(fresh.get('expires_at') or 0) + GRACE:
            _cleanup_staging_home(store, attempt_id, fresh)
        return False, None

    deadline = int(fresh.get('expires_at') or 0)
    expired = _now() > deadline
    receipt = _valid_receipt(at, fresh)
    home = Path(str(fresh.get('home') or ''))
    if receipt is not None and home.is_dir():
        if not _receipt_on_time(receipt, deadline, expired):
            _set_status(at, meta, 'expired', detail='timed_out', only_from=('verifying',))
            _cleanup_staging_home(store, attempt_id, fresh)
            return False, None
        _verifying_in_process.add((attempt_id, nonce))
        return True, receipt
    if expired:
        _set_status(at, meta, 'expired', detail='timed_out', only_from=('verifying',))
        if receipt is not None or _now() > deadline + GRACE:
            _cleanup_staging_home(store, attempt_id, fresh)
        return False, None
    _set_status(at, meta, 'failed', detail='verify_interrupted', only_from=('verifying',))
    if receipt is not None or _now() > deadline + GRACE:
        _cleanup_staging_home(store, attempt_id, fresh)
    return False, None


def status(store: Any, attempt_id: str) -> dict:
    """Current snapshot; drives the one verification when the worker is done. KeyError: unknown."""
    at, meta = _meta(store, attempt_id)
    try:
        claimed = False
        lease_key: Optional[tuple[str, str]] = None
        receipt: Optional[dict] = None
        with _lock:
            fresh = at.json('meta.json')
            if fresh is None or fresh.get('id') != attempt_id:
                raise KeyError(attempt_id)
            meta.clear()
            meta.update(fresh)
            state = fresh.get('status')
            if state not in LIVE:
                return _view(fresh)
            nonce = str(fresh.get('nonce') or '')
            if state == 'running':
                deadline = int(fresh.get('expires_at') or 0)
                expired = _now() > deadline
                receipt = _valid_receipt(at, fresh)
                if at.exists('cancel.flag'):
                    _set_status(at, meta, 'cancelled', detail='cancelled_by_operator', only_from=('running',))
                    if receipt is not None or _now() > deadline + GRACE:
                        _cleanup_staging_home(store, attempt_id, fresh)
                elif receipt is None:
                    if expired:
                        at.flag('cancel.flag')
                        _set_status(at, meta, 'expired', detail='timed_out', only_from=('running',))
                        if _now() > deadline + GRACE:
                            _cleanup_staging_home(store, attempt_id, fresh)
                else:
                    if not _receipt_on_time(receipt, deadline, expired):
                        _set_status(at, meta, 'expired', detail='timed_out', only_from=('running',))
                        _cleanup_staging_home(store, attempt_id, fresh)
                    elif _set_status(at, meta, 'verifying', only_from=('running',)):
                        lease_key = (attempt_id, nonce)
                        _verifying_in_process.add(lease_key)
                        claimed = True
            elif state == 'verifying':
                cand_lease = (attempt_id, nonce)
                if cand_lease not in _verifying_in_process:
                    reverify, rec = _recover_verifying_locked(store, at, meta, fresh)
                    if reverify:
                        lease_key = cand_lease
                        receipt = rec
                        claimed = True
        if claimed:
            assert receipt is not None
            try:
                _verify(store, at, meta, receipt)  # verification runs outside the lock
            finally:
                if lease_key is not None:
                    with _lock:
                        _verifying_in_process.discard(lease_key)
        latest = at.json('meta.json') or meta
        return _view(latest)
    finally:
        at.close()


def settle_completed(store: Any, *, limit: int = 5) -> list[dict]:
    """Verify & register any finished Terminal sign-in attempts whose popover stopped polling."""
    settled: list[dict] = []
    login_dir = Path(store.root) / 'login'
    if login_dir.is_symlink() or not login_dir.is_dir():
        return settled
    try:
        entries = sorted(login_dir.iterdir(), key=lambda p: p.stat().st_mtime, reverse=True)
    except OSError:
        return settled
    homes_dir = getattr(store, 'homes_dir', None)
    now_wall = time.time()
    for child in entries:
        aid = child.name
        if child.is_symlink() or not child.is_dir() or not ID.fullmatch(aid):
            continue
        meta_path = child / 'meta.json'
        res_path = child / 'result.json'
        if not meta_path.is_file():
            continue
        try:
            meta = json.loads(meta_path.read_text(encoding='utf-8'))
        except Exception:
            continue
        if not isinstance(meta, dict):
            continue
        st = meta.get('status')
        if st in ('failed', 'cancelled', 'expired') and homes_dir:
            try:
                if (Path(homes_dir) / aid).exists():
                    if res_path.is_file() or (now_wall - meta_path.stat().st_mtime) > (GRACE + 2):
                        _cleanup_staging_home(store, aid, meta)
            except OSError:
                pass
            continue
        if len(settled) >= limit:
            continue
        if st not in LIVE:
            continue
        if st == 'running' and not res_path.is_file():
            continue
        try:
            settled.append(status(store, aid))
        except Exception:
            continue
    return settled


def cancel(store: Any, attempt_id: str) -> dict:
    """Stop an attempt from the operator side; no pid is guessed, the worker watches the flag."""
    at, meta = _meta(store, attempt_id)
    try:
        with _lock:
            fresh = at.json('meta.json')
            if fresh is None or fresh.get('id') != attempt_id:
                raise KeyError(attempt_id)
            meta.clear()
            meta.update(fresh)
            if fresh.get('status') not in LIVE:
                return _view(fresh)
            at.flag('cancel.flag')
            if fresh.get('status') == 'running':
                _set_status(at, meta, 'cancelled', detail='cancelled_by_operator', only_from=('running',))
                if at.exists('result.json') or _now() > int(fresh.get('expires_at') or 0) + GRACE:
                    _cleanup_staging_home(store, attempt_id, fresh)
            else:
                lease_key = (attempt_id, str(fresh.get('nonce') or ''))
                if lease_key in _verifying_in_process:
                    # The live verifier re-checks the flag before registering; until then the state is honest.
                    _set_status(at, meta, 'verifying', detail='cancelling', only_from=('verifying',))
                else:
                    _recover_verifying_locked(store, at, meta, fresh, cancelled_intent=True)
            latest = at.json('meta.json') or meta
            return _view(latest)
    finally:
        at.close()


# ── the terminal worker ─────────────────────────────────────────────────────────────────────

def _stop_group(process: subprocess.Popen) -> None:
    if process.poll() is not None:
        return
    try:
        os.killpg(process.pid, signal.SIGTERM)
    except ProcessLookupError:
        return
    try:
        process.wait(GRACE)
    except subprocess.TimeoutExpired:
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass


def _say(text: str = '') -> None:
    try:
        print(text, flush=True)
    except (OSError, ValueError):
        pass


def worker(job_path: Path) -> int:
    """Run the official CLI on the Terminal tty; only exit state is persisted.

    The CLI's own output (including the complete authorization URL) is written straight to the
    tty, never teed into the attempt, so no raw login text is stored by Hermes.
    """
    job = _read_json(job_path)
    if not job:
        return 70
    try:
        at = _At(_open_dir(Path(job['attempt'])))
    except (OSError, ValueError, KeyError):
        return 70
    at.unlink('result.json')
    at.unlink('worker.log')  # an older attempt may still carry the tee
    stopped: list[str] = []

    def on_signal(_signum, _frame):
        stopped.append('cancelled')

    for name in ('SIGTERM', 'SIGHUP', 'SIGINT'):
        if hasattr(signal, name):
            signal.signal(getattr(signal, name), on_signal)

    def record(state: str, code: Optional[int], detail: str = '') -> None:
        payload = {'state': state, 'exit': code, 'at': _now(), 'detail': detail}
        if job.get('nonce'):
            payload['nonce'] = job['nonce']
        with contextlib.suppress(OSError):
            at.write_json('result.json', payload)

    _say('[Hermes] Sign in with Google in this window. Finish when the CLI exits.')
    try:
        process = subprocess.Popen(job['argv'], cwd=job['home'], env=job['env'],
                                   stdin=sys.stdin, stdout=sys.stdout, stderr=sys.stderr,
                                   close_fds=True, start_new_session=True)
    except (OSError, ValueError) as exc:
        _say(f'[Hermes] The CLI could not start: {exc}')
        record('launch_error', None, str(exc)[:120])
        at.close()
        return 71

    reason = ''
    while process.poll() is None:
        if stopped or at.exists('cancel.flag'):
            reason = 'cancelled'
        elif time.time() > float(job['deadline']):
            reason = 'timeout'
        if reason:
            break
        time.sleep(0.2)
    if process.poll() is None:
        _stop_group(process)
    code = process.wait()

    record(reason or 'exited', code)
    at.close()
    tail = {'cancelled': 'Sign-in cancelled.', 'timeout': 'Sign-in timed out.'}.get(
        reason, 'Sign-in finished.' if code == 0 else f'Sign-in exited with {code}.')
    _say(f'\n[Hermes] {tail} You can close this window.')
    return code if code is not None else 0


# ── isolated CLI shortcut (bypasses the gateway, never a generic shell) ────────────────────

def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(description='AGY official sign-in driver')
    parser.add_argument('--worker', type=Path)
    parser.add_argument('--profile', type=Path, help='profile dir to act for')
    parser.add_argument('--id')
    parser.add_argument('--label')
    parser.add_argument('--cancel', action='store_true')
    parser.add_argument('--wait', type=float, default=0.0, help='seconds to poll after --start')
    args = parser.parse_args(argv)
    if args.worker is not None:
        return worker(args.worker)
    if args.profile is None:
        parser.error('--profile is required outside --worker')
    store = _sibling('account_store').get_store(profile_dir=args.profile)
    supported, note = status_support(store)
    if not supported:
        print(json.dumps({'supported': False, 'note': note}))
        return 2
    if args.cancel:
        if not args.id:
            parser.error('--cancel needs --id')
        cancelled = cancel(store, args.id)
        print(json.dumps(cancelled, indent=1))
        return 0 if cancelled.get('status') == 'cancelled' else 1
    view = start(store, args.id, args.label)
    print(json.dumps(view, indent=1))
    deadline = time.time() + args.wait
    while args.wait and view['status'] in LIVE and time.time() < deadline:
        time.sleep(1)
        view = status(store, view['id'])
        print(json.dumps(view, indent=1))
    return 0 if view['status'] == 'verified' else 1


if __name__ == '__main__':
    raise SystemExit(main())
