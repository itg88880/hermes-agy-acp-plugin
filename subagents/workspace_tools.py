"""Auto-approved file tools for exactly one host-issued AGY task worktree.

The root is opened once and every operation is relative to that descriptor with
``O_NOFOLLOW`` on each component, so neither a replaced root nor a symlink can
widen the grant. Only text files are served; every path segment refuses
``.git`` and local credential material, and reads refuse hard links (their other
name may live outside the grant). Everything fails closed with a short code.
"""

from __future__ import annotations

from collections.abc import Callable
from contextlib import contextmanager
import errno
import hashlib
import logging
import os
from pathlib import Path
import secrets
import stat
import sys
from threading import RLock

logger = logging.getLogger(__name__)

MAX_DEPTH = 40
MAX_PATH = 4096
MAX_SEGMENT = 255
MAX_LIST_ENTRIES = 200
MAX_LIST_SCAN = 2000
MAX_FILE_SIZE = 8 * 1024 * 1024
MAX_READ = 256 * 1024
DEFAULT_READ = 128 * 1024
MAX_WRITE = 512 * 1024
MAX_TOTAL_WRITE = 8 * 1024 * 1024
MAX_CALLS = 400
TEMP_PREFIX = '.agy-tmp-'

_DIR_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | getattr(os, 'O_CLOEXEC', 0)
_FILE_FLAGS = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | getattr(os, 'O_CLOEXEC', 0)
_TEMP_FLAGS = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | getattr(os, 'O_CLOEXEC', 0)

# Credential and local-configuration names that carry no project value. Matching is
# case-insensitive and applies to any segment, so a parent hides its children.
_SENSITIVE = frozenset({
    '.ssh', '.hermes', '.netrc', '.git-credentials', '.npmrc', '.pypirc', '.aws',
    '.gnupg', '.docker', '.kube', '.htpasswd', '.config', '.pgpass', '.vault-token', '.terraformrc',
    '.s3cfg', '.boto', '.bash_history', '.zsh_history', '.sh_history', '.python_history',
    'id_rsa', 'id_ed25519', 'id_ecdsa', 'id_dsa',
    'credentials', 'oauth_creds.json',
    'credentials.json', 'application_default_credentials.json', 'service-account.json', 'service_account.json',
    'secrets.json', 'secrets.yaml', 'secrets.yml', 'auth.json',
})
_SENSITIVE_SUFFIXES = ('.pem', '.key', '.p12', '.pfx', '.tfstate', '.tfstate.backup', '.keystore', '.jks', '.kdbx')
_KEY_PREFIXES = ('id_rsa', 'id_ed25519', 'id_ecdsa', 'id_dsa')

_HEX = frozenset('0123456789abcdef')


class WorkspaceError(ValueError):
    """A short, system-content-free failure code."""

    def __init__(self, code):
        self.code = code
        super().__init__(code)


def _fail(code, **extra):
    return {'error': code, **extra}


def _sensitive(name):
    folded = name.casefold()
    return (
        folded in _SENSITIVE
        or folded.startswith('.env')
        or folded.endswith(_SENSITIVE_SUFFIXES)
        or (folded.startswith(_KEY_PREFIXES) and not folded.endswith('.pub'))
    )


def _segments(path, *, empty_ok: bool) -> tuple[str, ...]:
    if not isinstance(path, str):
        raise WorkspaceError('INVALID_ARGUMENTS')
    try:
        if len(path.encode('utf-8')) > MAX_PATH:
            raise WorkspaceError('INVALID_PATH')
    except UnicodeEncodeError:
        raise WorkspaceError('INVALID_PATH') from None
    if not path:
        if empty_ok:
            return ()
        raise WorkspaceError('INVALID_PATH')
    if path.startswith('/'):
        raise WorkspaceError('INVALID_PATH')
    parts = path.split('/')
    if len(parts) > MAX_DEPTH:
        raise WorkspaceError('INVALID_PATH')
    for part in parts:
        if not part or part in ('.', '..') or '\0' in part:
            raise WorkspaceError('INVALID_PATH')
        try:
            too_long = len(part.encode('utf-8')) > MAX_SEGMENT
        except UnicodeEncodeError:
            raise WorkspaceError('INVALID_PATH') from None
        if too_long:
            raise WorkspaceError('INVALID_PATH')
        if part.casefold() == '.git':
            raise WorkspaceError('GIT_DIR')
        if _sensitive(part):
            raise WorkspaceError('SENSITIVE')
    return tuple(parts)


def _lstat(fd, name):
    try:
        return os.stat(name, dir_fd=fd, follow_symlinks=False)
    except FileNotFoundError:
        raise WorkspaceError('NOT_FOUND') from None
    except OSError as exc:
        if exc.errno == errno.ENOTDIR:
            raise WorkspaceError('NOT_DIRECTORY') from None
        raise


def _same(left, right):
    return (left.st_dev, left.st_ino) == (right.st_dev, right.st_ino)


class _Service:
    def __init__(self, root_fd, device):
        self.root_fd = root_fd
        self.device = device
        self.lock = RLock()
        self.closed = False
        self.calls = 0
        self.written = 0
        self.methods: dict[str, Callable[[dict], dict]] = {}

    # ── traversal ─────────────────────────────────────────────────────────

    def _walk(self, parts: tuple[str, ...]):
        """Return the directory fd for *parts* plus the fds the caller must close."""
        fd, owned = self.root_fd, []
        try:
            for part in parts:
                info = _lstat(fd, part)
                if stat.S_ISLNK(info.st_mode):
                    raise WorkspaceError('SYMLINK')
                if not stat.S_ISDIR(info.st_mode):
                    raise WorkspaceError('NOT_DIRECTORY')
                if info.st_dev != self.device:
                    raise WorkspaceError('CROSS_DEVICE')
                opened = os.open(part, _DIR_FLAGS, dir_fd=fd)
                owned.append(opened)
                if not _same(os.fstat(opened), info):
                    raise WorkspaceError('IO_ERROR')
                fd = opened
        except BaseException:
            for opened in reversed(owned):
                os.close(opened)
            raise
        return fd, owned

    @staticmethod
    def _close(owned):
        for fd in reversed(owned):
            os.close(fd)

    def _open_file(self, parent, name):
        info = _lstat(parent, name)
        if stat.S_ISLNK(info.st_mode):
            raise WorkspaceError('SYMLINK')
        if stat.S_ISDIR(info.st_mode):
            raise WorkspaceError('IS_DIRECTORY')
        if not stat.S_ISREG(info.st_mode):
            raise WorkspaceError('NOT_REGULAR')
        if info.st_dev != self.device:
            raise WorkspaceError('CROSS_DEVICE')
        try:
            fd = os.open(name, _FILE_FLAGS, dir_fd=parent)
        except OSError as exc:
            if exc.errno == errno.ELOOP:
                raise WorkspaceError('SYMLINK') from None
            if exc.errno == errno.ENOENT:
                raise WorkspaceError('NOT_FOUND') from None
            raise
        try:
            actual = os.fstat(fd)
            if not stat.S_ISREG(actual.st_mode) or actual.st_dev != self.device or not _same(actual, info):
                raise WorkspaceError('IO_ERROR')
        except BaseException:
            os.close(fd)
            raise
        return fd, actual

    # ── tools ─────────────────────────────────────────────────────────────

    def list(self, args):
        if set(args) - {'path'}:
            raise WorkspaceError('INVALID_ARGUMENTS')
        parts = _segments(args.get('path', ''), empty_ok=True)
        fd, owned = self._walk(parts)
        try:
            found, truncated, scanned = [], False, 0
            with os.scandir(fd) as children:
                for child in children:
                    scanned += 1
                    if scanned > MAX_LIST_SCAN:
                        truncated = True
                        break
                    name = child.name
                    if name.casefold() == '.git' or _sensitive(name):
                        continue
                    try:
                        info = child.stat(follow_symlinks=False)
                    except OSError:
                        continue
                    if stat.S_ISLNK(info.st_mode):
                        kind = 'symlink'
                    elif stat.S_ISDIR(info.st_mode):
                        kind = 'dir' if info.st_dev == self.device else 'other'
                    elif stat.S_ISREG(info.st_mode):
                        kind = 'file'
                    else:
                        kind = 'other'
                    entry: dict[str, object] = {'name': name, 'type': kind}
                    if kind == 'file':
                        entry['size'] = info.st_size
                    found.append(entry)
        finally:
            self._close(owned)
        found.sort(key=lambda entry: (entry['name'].casefold(), entry['name']))
        if len(found) > MAX_LIST_ENTRIES:
            found, truncated = found[:MAX_LIST_ENTRIES], True
        return {'path': '/'.join(parts), 'entries': found, 'truncated': truncated}

    def read(self, args):
        if set(args) - {'path', 'offset', 'limit'} or 'path' not in args:
            raise WorkspaceError('INVALID_ARGUMENTS')
        parts = _segments(args['path'], empty_ok=False)
        offset, limit = args.get('offset', 0), args.get('limit', DEFAULT_READ)
        if type(offset) is not int or offset < 0 or type(limit) is not int or not 0 < limit <= MAX_READ:
            raise WorkspaceError('INVALID_ARGUMENTS')
        parent, owned = self._walk(parts[:-1])
        try:
            fd, info = self._open_file(parent, parts[-1])
            try:
                if info.st_nlink != 1:
                    raise WorkspaceError('HARDLINK')
                if info.st_size > MAX_FILE_SIZE:
                    raise WorkspaceError('TOO_LARGE')
                size = info.st_size
                want = min(limit, MAX_READ, max(0, size - offset))
                chunks, left, at = [], want, offset
                while left:
                    chunk = os.pread(fd, left, at)
                    if not chunk:
                        break
                    chunks.append(chunk)
                    at += len(chunk)
                    left -= len(chunk)
                raw = b''.join(chunks)
                if b'\0' in raw:
                    raise WorkspaceError('NOT_TEXT')
                try:
                    text = raw.decode('utf-8')
                except UnicodeDecodeError:
                    raise WorkspaceError('NOT_TEXT') from None
                out = {'path': '/'.join(parts), 'offset': offset, 'limit': limit,
                       'bytes': len(raw), 'size': size, 'content': text,
                       'truncated': offset + len(raw) < size}
                if offset == 0 and not out['truncated']:
                    out['sha256'] = hashlib.sha256(raw).hexdigest()
                return out
            finally:
                os.close(fd)
        finally:
            self._close(owned)

    def write(self, args):
        if set(args) - {'path', 'content', 'expected_sha256'} or not {'path', 'content'} <= set(args):
            raise WorkspaceError('INVALID_ARGUMENTS')
        parts = _segments(args['path'], empty_ok=False)
        expected = args.get('expected_sha256')
        text = args['content']
        if not isinstance(text, str):
            raise WorkspaceError('INVALID_ARGUMENTS')
        if expected is not None and (not isinstance(expected, str) or len(expected) != 64
                                     or set(expected) - _HEX):
            raise WorkspaceError('INVALID_ARGUMENTS')
        try:
            data = text.encode('utf-8')
        except UnicodeEncodeError:
            raise WorkspaceError('INVALID_ARGUMENTS') from None
        if len(data) > MAX_WRITE:
            raise WorkspaceError('TOO_LARGE')
        if self.written + len(data) > MAX_TOTAL_WRITE:
            self.written = MAX_TOTAL_WRITE
            raise WorkspaceError('WRITE_BUDGET')
        self.written += len(data)

        parent, owned = self._walk(parts[:-1])
        temp: str | None = None
        temp_fd: int | None = None
        try:
            try:
                info = _lstat(parent, parts[-1])
            except WorkspaceError as exc:
                if exc.code != 'NOT_FOUND':
                    raise
                info = None
            if info is None and expected is not None:
                raise WorkspaceError('NOT_FOUND')
            mode = 0o644
            if info is not None:
                if stat.S_ISLNK(info.st_mode):
                    raise WorkspaceError('SYMLINK')
                if stat.S_ISDIR(info.st_mode):
                    raise WorkspaceError('IS_DIRECTORY')
                if not stat.S_ISREG(info.st_mode):
                    raise WorkspaceError('NOT_REGULAR')
                if info.st_dev != self.device:
                    raise WorkspaceError('CROSS_DEVICE')
                if not info.st_mode & stat.S_IWUSR:
                    raise WorkspaceError('READ_ONLY')
                mode = info.st_mode & 0o777  # keep exec/owner-only bits, never setuid
                if expected is not None:
                    fd, actual = self._open_file(parent, parts[-1])
                    try:
                        if actual.st_nlink != 1:
                            raise WorkspaceError('HARDLINK')
                        if actual.st_size > MAX_FILE_SIZE:
                            raise WorkspaceError('TOO_LARGE')
                        digest = hashlib.sha256()
                        left = actual.st_size
                        while left:
                            chunk = os.read(fd, min(left, 256 * 1024))
                            if not chunk:
                                break
                            digest.update(chunk)
                            left -= len(chunk)
                    finally:
                        os.close(fd)
                    if left:
                        raise WorkspaceError('IO_ERROR')
                    current = digest.hexdigest()
                    if current != expected:
                        return _fail('HASH_MISMATCH', sha256=current)

            for _ in range(3):
                name = TEMP_PREFIX + secrets.token_hex(8)
                try:
                    temp_fd = os.open(name, _TEMP_FLAGS, 0o600, dir_fd=parent)
                    temp = name
                    break
                except FileExistsError:
                    continue
            if temp is None:
                raise WorkspaceError('IO_ERROR')
            view, left = memoryview(data), len(data)
            while left:
                written = os.write(temp_fd, view[len(data) - left:])
                if not written:
                    raise WorkspaceError('IO_ERROR')
                left -= written
            os.fchmod(temp_fd, mode)
            os.fsync(temp_fd)
            os.close(temp_fd)
            temp_fd = None
            os.replace(temp, parts[-1], src_dir_fd=parent, dst_dir_fd=parent)
            temp = None
            try:
                os.fsync(parent)
            except OSError:
                pass
            return {'path': '/'.join(parts), 'bytes': len(data),
                    'sha256': hashlib.sha256(data).hexdigest(),
                    'created': info is None, 'mode': mode}
        finally:
            if temp_fd is not None:
                os.close(temp_fd)
            if temp is not None:
                try:
                    os.unlink(temp, dir_fd=parent)
                except OSError:
                    pass
            self._close(owned)

    def call(self, name, args):
        with self.lock:
            if self.closed:
                return _fail('CLOSED')
            self.calls += 1
            if self.calls > MAX_CALLS:
                return _fail('CALL_BUDGET')
            method = self.methods.get(name)
            if method is None:
                return _fail('UNKNOWN_TOOL')
            if not isinstance(args, dict):
                return _fail('INVALID_ARGUMENTS')
            if name != 'workspace_test':
                try:
                    return method(args)
                except WorkspaceError as exc:
                    return _fail(exc.code)
                except Exception:
                    logger.debug('AGY workspace tool %s failed', name)
                    return _fail('IO_ERROR')
        # Run workspace_test outside self.lock so close() never deadlocks waiting for a running check.
        try:
            return method(args)
        except WorkspaceError as exc:
            return _fail(exc.code)
        except Exception:
            logger.debug('AGY workspace tool %s failed', name)
            return _fail('IO_ERROR')

    def close(self):
        with self.lock:
            if not self.closed:
                self.closed = True
                os.close(self.root_fd)


def _schema(description, properties=(), required=()):
    return description, {'type': 'object', 'additionalProperties': False,
                         'properties': dict(properties), 'required': list(required)}


_PATH = {'type': 'string', 'maxLength': MAX_PATH}


def _schemas(allow_read, allow_write, has_test):
    schemas = {}
    if allow_read:
        schemas['workspace_list'] = _schema(
            'List one directory of this task workspace (no recursion, no .git or credential files). '
            'Omit path for the root. Entries are typed; symlinks cannot be traversed.',
            {'path': _PATH})
        schemas['workspace_read'] = _schema(
            'Read a UTF-8 text file by relative path from this task workspace. Returns content plus '
            'sha256 when the whole file is returned; page large text with offset/limit.',
            {'path': _PATH, 'offset': {'type': 'integer', 'minimum': 0},
             'limit': {'type': 'integer', 'minimum': 1, 'maximum': MAX_READ}}, {'path'})
    if allow_write:
        schemas['workspace_write'] = _schema(
            'Atomically create or replace a UTF-8 text file under this task workspace. The parent '
            'directory must already exist. Pass expected_sha256 (from workspace_read) to overwrite '
            'only if unchanged. Executable bits are kept; setuid is dropped.',
            {'path': _PATH,
             'content': {'type': 'string', 'maxLength': MAX_WRITE},
             'expected_sha256': {'type': 'string', 'pattern': '^[0-9a-f]{64}$'}},
            {'path', 'content'})
    if has_test:
        schemas['workspace_test'] = _schema(
            'Run the task’s configured offline check against a snapshot of this workspace. Takes no arguments.')
    return schemas


def _open_stepwise_dir(path_str: str, *, repo_root: str | os.PathLike[str] | None = None) -> tuple[int, os.stat_result]:
    """Open *path_str* component-by-component with ``O_NOFOLLOW | O_DIRECTORY`` and verify ``(st_dev, st_ino)``."""
    target = Path(path_str)
    if not target.is_absolute() or '..' in target.parts:
        raise WorkspaceError('INVALID_ROOT')

    def _step_open(base_fd: int, parts: tuple[str, ...]) -> tuple[int, os.stat_result]:
        cur = base_fd
        try:
            for part in parts:
                if not part or part in ('.', '..') or '\0' in part:
                    raise WorkspaceError('INVALID_ROOT')
                linfo = os.stat(part, dir_fd=cur, follow_symlinks=False)
                if stat.S_ISLNK(linfo.st_mode) or not stat.S_ISDIR(linfo.st_mode):
                    raise WorkspaceError('The workspace root must be a real directory.')
                nxt = os.open(part, _DIR_FLAGS, dir_fd=cur)
                try:
                    ninfo = os.fstat(nxt)
                    if not stat.S_ISDIR(ninfo.st_mode) or not _same(ninfo, linfo):
                        raise WorkspaceError('The workspace root must be a real directory.')
                except BaseException:
                    os.close(nxt)
                    raise
                if cur != base_fd:
                    os.close(cur)
                cur = nxt
            return cur, os.fstat(cur)
        except BaseException:
            if cur != base_fd:
                os.close(cur)
            raise

    if repo_root is not None:
        repo_path = Path(os.fspath(repo_root))
        if not repo_path.is_absolute() or '..' in repo_path.parts:
            raise WorkspaceError('INVALID_ROOT')
        try:
            rel = target.relative_to(repo_path)
        except ValueError:
            raise WorkspaceError('INVALID_ROOT') from None
        base_fd, base_info = _open_stepwise_dir(os.fspath(repo_path), repo_root=None)
        try:
            if not rel.parts:
                fd, info = base_fd, base_info
                base_fd = -1
            else:
                fd, info = _step_open(base_fd, rel.parts)
        finally:
            if base_fd >= 0:
                os.close(base_fd)
    else:
        parts = target.parts[1:]  # strip leading '/'
        # On macOS, /var, /tmp, /etc are system symlinks to /private/{var,tmp,etc}.
        if (sys.platform == 'darwin' and parts and parts[0] in ('var', 'tmp', 'etc')
                and os.path.realpath('/' + parts[0]) == '/private/' + parts[0]):
            parts = ('private', *parts)
        root_fd = os.open('/', _DIR_FLAGS)
        try:
            if not parts:
                fd, info = root_fd, os.fstat(root_fd)
                root_fd = -1
            else:
                fd, info = _step_open(root_fd, parts)
        finally:
            if root_fd >= 0:
                os.close(root_fd)

    try:
        expected = os.stat(target, follow_symlinks=False)
        if not stat.S_ISDIR(expected.st_mode) or not _same(info, expected):
            raise WorkspaceError('The workspace root must be a real directory.')
        if info.st_uid != os.getuid():
            raise WorkspaceError('The workspace root is not a directory owned by this account.')
    except BaseException:
        os.close(fd)
        raise
    return fd, info


@contextmanager
def workspace_service(root, *, allow_read, allow_write, test_callback=None, repo_root=None):
    """Yield ``(schemas, handler)`` confined to the trusted *root* directory."""
    if not isinstance(allow_read, bool) or not isinstance(allow_write, bool):
        raise WorkspaceError('INVALID_ARGUMENTS')
    if test_callback is not None and not callable(test_callback):
        raise WorkspaceError('INVALID_ARGUMENTS')
    if not isinstance(root, (str, os.PathLike)):
        raise WorkspaceError('INVALID_ROOT')
    path = os.fspath(root)
    if not os.path.isabs(path):
        raise WorkspaceError('INVALID_ROOT')
    try:
        fd, info = _open_stepwise_dir(path, repo_root=repo_root)
    except WorkspaceError:
        raise
    except OSError:
        raise WorkspaceError('The workspace root must be a real directory.') from None

    schemas = _schemas(allow_read, allow_write, test_callback is not None)
    if not schemas:
        os.close(fd)
        raise WorkspaceError('No workspace capability was granted.')
    service = _Service(fd, info.st_dev)
    if allow_read:
        service.methods.update(workspace_list=service.list, workspace_read=service.read)
    if allow_write:
        service.methods['workspace_write'] = service.write
    if test_callback is not None:
        def test_tool(args):
            if args:
                raise WorkspaceError('INVALID_ARGUMENTS')
            try:
                report = test_callback()
            except Exception:
                logger.debug('AGY workspace check failed')
                raise WorkspaceError('TEST_FAILED') from None
            if not isinstance(report, dict):
                raise WorkspaceError('TEST_FAILED')
            return dict(report)

        service.methods['workspace_test'] = test_tool
    try:
        yield schemas, service.call
    finally:
        service.close()
