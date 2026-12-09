"""Execute Google's own CLI in a separate identity context for each managed account.

A different HOME alone does not isolate a macOS login: the login keychain can still be
shared. Managed invocations therefore use an additional default-deny OS sandbox (also
for --login, models and /usage). The legacy system route stays unchanged. No token is
imported, parsed, copied, returned to a UI or written by this module.
"""
from __future__ import annotations

import ctypes
import fcntl
import hashlib
import json
import logging
import os
from pathlib import Path
import re
import secrets
import selectors
import signal
import stat
import subprocess
import sys
import threading
import time
import urllib.parse

logger = logging.getLogger(__name__)

SANDBOX = '/usr/bin/sandbox-exec'
ID = re.compile(r'[0-9a-f]{32}\Z')
SANDBOX_MODES = ('strict', 'identity', 'off')
_SANDBOX_STRICTNESS = {'off': 0, 'identity': 1, 'strict': 2}
FORCE_FILE_TOKEN_STORAGE_ENV = 'AGY_CLI_FORCE_FILE_TOKEN_STORAGE'
_FORCE_FILE_TOKEN_MARKER = b'AGY_CLI_FORCE_FILE_TOKEN_STORAGE'
_OFFICIAL_CODESIGN_REQUIREMENT = (
    'anchor apple generic and certificate leaf[subject.OU] = "EQHXZ8M8AV" and identifier "cli"'
)
_MAX_FALLBACK_COPY_BYTES = 1_048_576
_PIN_RETENTION_SECONDS = 86400.0
_PIN_KEEP_RECENT = 3
_FORCE_FILE_SUPPORT_LOCK = threading.Lock()
_FORCE_FILE_SUPPORT_CACHE: dict[tuple[str, int, int, int, int, int], bool] = {}
_SIGNATURE_VERIFY_LOCK = threading.Lock()
_SIGNATURE_VERIFY_CACHE: dict[tuple[int, int, int, int, int], bool] = {}
_PINNED_VERIFIED_LOCK = threading.Lock()
_PINNED_VERIFIED_CACHE: set[tuple[int, int, int, int, int]] = set()
_UNSET_SANDBOX = object()
_ENV_UNSET = object()
_LIBC_CLONE = None
_LIBC_CLONE_INIT = False


def more_restrictive_sandbox_mode(a: str, b: str) -> str:
    ma = normalize_sandbox_mode(a, default='strict')
    mb = normalize_sandbox_mode(b, default='strict')
    return ma if _SANDBOX_STRICTNESS[ma] >= _SANDBOX_STRICTNESS[mb] else mb


def _get_fclonefileat():
    global _LIBC_CLONE, _LIBC_CLONE_INIT
    if _LIBC_CLONE_INIT:
        return _LIBC_CLONE
    _LIBC_CLONE_INIT = True
    if sys.platform != 'darwin':
        return None
    try:
        libc = ctypes.CDLL('/usr/lib/libSystem.B.dylib', use_errno=True)
        fn = libc.fclonefileat
        fn.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint32]
        fn.restype = ctypes.c_int
        _LIBC_CLONE = fn
    except Exception:
        _LIBC_CLONE = None
    return _LIBC_CLONE


def _parse_sandbox_mode(raw):
    """Parse a 3-tier sandbox value into ``strict``/``identity``/``off``, ``None`` if unset, or ``_UNSET_SANDBOX`` if invalid."""
    if raw is None:
        return None
    if isinstance(raw, bool):
        return 'strict' if raw else 'off'
    if isinstance(raw, int):
        if raw == 1:
            return 'strict'
        if raw == 0:
            return 'off'
        return _UNSET_SANDBOX
    if isinstance(raw, str):
        tok = raw.strip().lower()
        if not tok:
            return None
        if tok in ('1', 'true', 'yes', 'on', 'strict'):
            return 'strict'
        if tok in ('identity', 'identity-only', 'identity_only'):
            return 'identity'
        if tok in ('0', 'false', 'no', 'off', 'none', 'disabled'):
            return 'off'
        return _UNSET_SANDBOX
    return _UNSET_SANDBOX


def normalize_sandbox_mode(raw, *, default: str = 'strict') -> str:
    """Normalize a sandbox value into ``'strict'``, ``'identity'``, or ``'off'`` (fail-closed on unknown values)."""
    parsed = _parse_sandbox_mode(raw)
    if parsed is None:
        return default
    if parsed is _UNSET_SANDBOX:
        return 'strict'
    return parsed


def resolve_sandbox_mode(env_raw, cfg_raw, *, default: str = 'strict') -> str:
    """Resolve effective 3-tier sandbox mode with env override and fail-closed handling for invalid values."""
    env_parsed = _parse_sandbox_mode(env_raw)
    if env_parsed is _UNSET_SANDBOX:
        logger.warning('Invalid HERMES_AGY_SANDBOX value %r; failing closed to strict', env_raw)
        return 'strict'
    if env_parsed is not None:
        return env_parsed
    cfg_parsed = _parse_sandbox_mode(cfg_raw)
    if cfg_parsed is _UNSET_SANDBOX:
        logger.warning('Invalid agy-acp-spike sandbox config %r; failing closed to strict', cfg_raw)
        return 'strict'
    if cfg_parsed is not None:
        return cfg_parsed
    return default


def read_sandbox_mode_from_yaml_file(cfg_file: Path) -> tuple[str | None, bool]:
    """Read raw YAML scalar for ``plugins.entries.agy-acp-spike.sandbox``.

    Returns ``(mode_or_None_if_absent, ok)``. ``ok=False`` indicates the file exists
    but is unreadable, invalid UTF-8, malformed YAML, uses unsupported custom tags, or
    contains an unrecognized scalar (e.g. YAML 1.1 ``n``/``y``); callers MUST fail closed
    to ``'strict'``.
    """
    p = Path(cfg_file)
    if not p.exists():
        return None, True
    try:
        raw_text = p.read_text(encoding='utf-8')
    except (OSError, UnicodeDecodeError) as exc:
        logger.warning('Failed to read %s for sandbox config (%s); failing closed to strict', p, exc)
        return None, False
    try:
        import yaml
        # Validate full document with SafeLoader first so unknown/custom YAML tags anywhere
        # in the file fail closed identically to Hermes's safe loader.
        yaml.safe_load(raw_text)
        root = yaml.compose(raw_text, Loader=yaml.SafeLoader)
    except Exception as exc:
        logger.warning('Failed to parse %s for sandbox config (%s); failing closed to strict', p, exc)
        return None, False
    if root is None:
        return None, True
    if not isinstance(root, yaml.MappingNode) or root.tag != 'tag:yaml.org,2002:map':
        return None, False

    def _lookup(mapping_node, key_name, _seen=None):
        """Resolve *key_name* in a YAML MappingNode honoring ``<<`` merge keys (explicit > earlier merge)."""
        if _seen is None:
            _seen = set()
        nid = id(mapping_node)
        if nid in _seen:
            return None
        _seen.add(nid)
        explicit = None
        merge_nodes = []
        for k_node, v_node in mapping_node.value:
            if isinstance(k_node, yaml.ScalarNode) and k_node.tag == 'tag:yaml.org,2002:merge' and k_node.value == '<<':
                if isinstance(v_node, yaml.MappingNode) and v_node.tag == 'tag:yaml.org,2002:map':
                    merge_nodes.append(v_node)
                elif isinstance(v_node, yaml.SequenceNode):
                    for item in v_node.value:
                        if isinstance(item, yaml.MappingNode) and item.tag == 'tag:yaml.org,2002:map':
                            merge_nodes.append(item)
            elif isinstance(k_node, yaml.ScalarNode) and k_node.value == key_name:
                explicit = v_node
        if explicit is not None:
            return explicit
        for mnode in merge_nodes:
            val = _lookup(mnode, key_name, _seen)
            if val is not None:
                return val
        return None

    cur = root
    for seg in ('plugins', 'entries', 'agy-acp-spike'):
        nxt = _lookup(cur, seg)
        if nxt is None:
            return None, True
        if isinstance(nxt, yaml.ScalarNode) and nxt.tag == 'tag:yaml.org,2002:null' and nxt.style is None:
            return None, True
        if not isinstance(nxt, yaml.MappingNode) or nxt.tag != 'tag:yaml.org,2002:map':
            return None, False
        cur = nxt

    sbx_node = _lookup(cur, 'sandbox')
    if sbx_node is None:
        return None, True
    if not isinstance(sbx_node, yaml.ScalarNode):
        logger.warning('Non-scalar agy-acp-spike sandbox config in %s; failing closed to strict', p)
        return None, False
    if sbx_node.tag not in (
        'tag:yaml.org,2002:str',
        'tag:yaml.org,2002:bool',
        'tag:yaml.org,2002:int',
        'tag:yaml.org,2002:null',
    ):
        logger.warning('Unsupported YAML tag %r on sandbox config in %s; failing closed to strict', sbx_node.tag, p)
        return None, False
    if sbx_node.tag == 'tag:yaml.org,2002:null' and sbx_node.style is None:
        return None, True
    parsed = _parse_sandbox_mode(sbx_node.value)
    if parsed is _UNSET_SANDBOX:
        logger.warning('Invalid agy-acp-spike sandbox scalar %r in %s; failing closed to strict', sbx_node.value, p)
        return None, False
    return parsed, True


def resolve_profile_sandbox_mode(
    profile_path: Path | None = None,
    *,
    cfg_file: Path | None = None,
    env_raw=_ENV_UNSET,
    fallback_cfg=None,
    default: str = 'strict',
) -> str:
    """Single source of truth for startup and handoff 3-tier sandbox resolution."""
    actual_env = os.environ.get('HERMES_AGY_SANDBOX') if env_raw is _ENV_UNSET else env_raw
    env_parsed = _parse_sandbox_mode(actual_env)
    if env_parsed is _UNSET_SANDBOX:
        logger.warning('Invalid HERMES_AGY_SANDBOX value %r; failing closed to strict', actual_env)
        return 'strict'
    if env_parsed is not None:
        return env_parsed

    target_cfg = cfg_file
    if target_cfg is None and profile_path is not None:
        target_cfg = Path(profile_path) / 'config.yaml'
    if target_cfg is not None:
        mode, ok = read_sandbox_mode_from_yaml_file(target_cfg)
        if not ok:
            return 'strict'
        return mode if mode is not None else default

    if fallback_cfg is not None:
        if type(fallback_cfg).__name__ == 'FailedConfigRead' or not isinstance(fallback_cfg, dict):
            return 'strict'
        entry = ((fallback_cfg.get('plugins') or {}).get('entries') or {}).get('agy-acp-spike')
        if isinstance(entry, dict) and 'sandbox' in entry:
            return resolve_sandbox_mode(None, entry.get('sandbox'), default=default)
    return default


def _stat_fingerprint(path_str: str, st: os.stat_result) -> str:
    return f'{path_str}:{st.st_dev}:{st.st_ino}:{st.st_size}:{st.st_mtime_ns}:{st.st_ctime_ns}'


def _scan_fd_for_marker(fd: int) -> bool:
    overlap = len(_FORCE_FILE_TOKEN_MARKER) - 1
    tail = b''
    try:
        os.lseek(fd, 0, os.SEEK_SET)
        while True:
            chunk = os.read(fd, 1024 * 1024)
            if not chunk:
                return False
            buf = tail + chunk
            if _FORCE_FILE_TOKEN_MARKER in buf:
                return True
            tail = buf[-overlap:] if len(buf) >= overlap else buf
    except OSError:
        return False


def _open_verified_exe(exe: Path | str | None = None) -> tuple[int, Path, os.stat_result] | None:
    try:
        target = Path(exe if exe is not None else (Path.home() / '.gemini/bin/agy')).resolve(strict=True)
        fd = os.open(str(target), os.O_RDONLY | os.O_CLOEXEC)
    except OSError:
        return None
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode) or st.st_size <= 0:
            os.close(fd)
            return None
        return fd, target, st
    except OSError:
        try:
            os.close(fd)
        except OSError:
            pass
        return None


def exe_fingerprint(exe: Path | str | None = None) -> str:
    """Return an unforgeable stat fingerprint (including ``st_ctime_ns``) for the installed ``agy`` binary."""
    opened = _open_verified_exe(exe)
    if opened is None:
        return ''
    fd, target, st = opened
    try:
        return _stat_fingerprint(str(target), st)
    finally:
        os.close(fd)


def supports_force_file_token_storage(exe: Path | str | None = None) -> bool:
    """Verify via open ``fd`` + ``fstat`` that ``agy`` advertises ``AGY_CLI_FORCE_FILE_TOKEN_STORAGE``."""
    opened = _open_verified_exe(exe)
    if opened is None:
        return False
    fd, target, st = opened
    try:
        cache_key = (str(target), st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns)
        with _FORCE_FILE_SUPPORT_LOCK:
            cached = _FORCE_FILE_SUPPORT_CACHE.get(cache_key)
        if cached is not None:
            return cached
        found = _scan_fd_for_marker(fd)
        with _FORCE_FILE_SUPPORT_LOCK:
            if len(_FORCE_FILE_SUPPORT_CACHE) >= 16:
                _FORCE_FILE_SUPPORT_CACHE.clear()
            _FORCE_FILE_SUPPORT_CACHE[cache_key] = found
        return found
    finally:
        os.close(fd)


def _private_directory_fd(dir_fd: int) -> bool:
    try:
        info = os.fstat(dir_fd)
    except OSError:
        return False
    return stat.S_ISDIR(info.st_mode) and info.st_uid == os.getuid() and (info.st_mode & 0o077) == 0


def _verify_official_binary_signature(path: Path, st: os.stat_result | None = None) -> bool:
    """Cryptographically verify *path* is an Apple-chained Google-signed official ``agy`` CLI."""
    if sys.platform != 'darwin':
        return False
    try:
        actual_st = st if st is not None else path.stat()
    except OSError:
        return False
    cache_key = (actual_st.st_dev, actual_st.st_ino, actual_st.st_size, actual_st.st_mtime_ns, actual_st.st_ctime_ns)
    with _SIGNATURE_VERIFY_LOCK:
        cached = _SIGNATURE_VERIFY_CACHE.get(cache_key)
    if cached is not None:
        return cached
    try:
        res = subprocess.run(
            ['/usr/bin/codesign', '--verify', '--strict', f'-R={_OFFICIAL_CODESIGN_REQUIREMENT}', str(path)],
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )
        ok = res.returncode == 0
    except Exception:
        ok = False
    with _SIGNATURE_VERIFY_LOCK:
        if len(_SIGNATURE_VERIFY_CACHE) >= 32:
            _SIGNATURE_VERIFY_CACHE.clear()
        _SIGNATURE_VERIFY_CACHE[cache_key] = ok
    return ok


def _verify_managed_cred_tree(home: Path) -> bool:
    """Verify managed account credential paths contain no symlinks, hardlinked tokens, or out-of-home escapes."""
    try:
        home_real = home.resolve(strict=True)
    except OSError:
        return False
    uid = os.getuid()
    checked_rel = (
        ('.gemini', False),
        ('.gemini/antigravity-cli', False),
        ('.gemini/antigravity-cli/antigravity-oauth-token', True),
        ('.gemini/antigravity-cli/cache', False),
        ('.gemini/cache', False),
        ('.gemini/config', False),
    )
    for rel, strict_private in checked_rel:
        cand = home_real / rel
        try:
            st = cand.lstat()
        except FileNotFoundError:
            continue
        except OSError:
            return False
        if stat.S_ISLNK(st.st_mode):
            logger.warning('Refusing sandbox=off: symlink detected in managed credential path %s', cand)
            return False
        if st.st_uid != uid:
            logger.warning('Refusing sandbox=off: unexpected owner on %s', cand)
            return False
        if strict_private:
            if not stat.S_ISREG(st.st_mode) or (st.st_mode & 0o077) != 0 or st.st_nlink != 1:
                logger.warning('Refusing sandbox=off: insecure or hardlinked token file %s', cand)
                return False
        else:
            if not stat.S_ISDIR(st.st_mode) or (st.st_mode & 0o022) != 0:
                logger.warning('Refusing sandbox=off: unexpected dir type/perms on %s', cand)
                return False
        try:
            resolved = cand.resolve(strict=True)
        except OSError:
            return False
        if not _inside(resolved, home_real):
            logger.warning('Refusing sandbox=off: credential path %s escapes managed home', cand)
            return False

    cli_dir = home_real / '.gemini' / 'antigravity-cli'
    if cli_dir.is_dir():
        try:
            with os.scandir(cli_dir) as entries:
                for ent in entries:
                    low = ent.name.lower()
                    is_cred = any(k in low for k in ('token', 'auth', 'cred', 'oauth', 'keyring'))
                    if is_cred or low in ('settings.json', 'cache', 'mcp'):
                        if ent.is_symlink():
                            logger.warning('Refusing sandbox=off: symlink %s in managed antigravity-cli dir', ent.path)
                            return False
                        if is_cred:
                            est = ent.stat(follow_symlinks=False)
                            if stat.S_ISREG(est.st_mode) and est.st_nlink != 1:
                                logger.warning('Refusing sandbox=off: hardlinked credential file %s', ent.path)
                                return False
        except OSError:
            return False
    return True


def _launcher_pin_dir(accounts_root: Path) -> Path:
    """Launcher-owned binary pin directory inside ``accounts_root`` (outside every worker's ``ROOT0``)."""
    return accounts_root / '.verified-bins'


def _pin_dir_healthy(accounts_root: Path) -> bool:
    pin_dir = _launcher_pin_dir(accounts_root)
    try:
        st = pin_dir.lstat()
    except FileNotFoundError:
        return os.access(accounts_root, os.R_OK | os.W_OK | os.X_OK)
    except OSError:
        return False
    return (
        not stat.S_ISLNK(st.st_mode)
        and stat.S_ISDIR(st.st_mode)
        and st.st_uid == os.getuid()
        and (st.st_mode & 0o777) == 0o700
        and os.access(pin_dir, os.R_OK | os.W_OK | os.X_OK)
    )


def _can_pin_off_binary(src_st: os.stat_result, accounts_root: Path) -> bool:
    if not _pin_dir_healthy(accounts_root):
        return False
    if _get_fclonefileat() is not None:
        try:
            if src_st.st_dev == accounts_root.stat().st_dev:
                return True
        except OSError:
            pass
    return src_st.st_size <= _MAX_FALLBACK_COPY_BYTES


def _clone_fd_into_dir(src_fd: int, src_st: os.stat_result, dir_fd: int, tmp_name: str) -> bool:
    fclone = _get_fclonefileat()
    if fclone is not None:
        rc = fclone(src_fd, dir_fd, tmp_name.encode('utf-8'), 0)
        if rc == 0:
            return True
    if src_st.st_size > _MAX_FALLBACK_COPY_BYTES:
        return False
    out_fd = -1
    try:
        out_fd = os.open(
            tmp_name,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC,
            0o600,
            dir_fd=dir_fd,
        )
        os.lseek(src_fd, 0, os.SEEK_SET)
        remaining = src_st.st_size + 1
        written = 0
        while True:
            buf = os.read(src_fd, 262144)
            if not buf:
                break
            written += len(buf)
            if written > _MAX_FALLBACK_COPY_BYTES or written > remaining:
                raise OSError('source binary grew beyond fallback copy limit')
            mv = memoryview(buf)
            while mv:
                n = os.write(out_fd, mv)
                mv = mv[n:]
        return True
    except OSError:
        if out_fd >= 0:
            try:
                os.close(out_fd)
            except OSError:
                pass
            out_fd = -1
        try:
            os.unlink(tmp_name, dir_fd=dir_fd)
        except OSError:
            pass
        return False
    finally:
        if out_fd >= 0:
            try:
                os.close(out_fd)
            except OSError:
                pass


def _pin_verified_off_binary(accounts_root: Path, exe: Path, *, hold_lease: bool = False) -> tuple[Path, str, int | None] | None:
    """Bind codesign + marker verification to an immutable ``0500`` clone in launcher-only ``.verified-bins``.

    Lives inside ``accounts_root/.verified-bins`` (kernel-blocked to every ``strict`` and ``identity``
    worker because it sits outside ``ROOT0``), serialized with ``flock``. When *hold_lease* is True,
    returns an open ``O_CLOEXEC`` descriptor holding ``LOCK_SH`` on the pinned binary so concurrent
    retention pruning cannot unlink it before ``Popen`` executes; caller closes the fd after ``Popen``.
    Returns ``None`` on any failure.
    """
    opened = _open_verified_exe(exe)
    if opened is None:
        return None
    src_fd, target, src_st = opened
    dir_fd = -1
    lock_fd = -1
    lease_fd: int | None = None
    result_meta: tuple[Path, str] | None = None
    try:
        try:
            if not _can_pin_off_binary(src_st, accounts_root):
                return None
            src_fp = _stat_fingerprint(str(target), src_st)
            sig_hex = hashlib.sha256(src_fp.encode('utf-8')).hexdigest()[:24]
            pin_dir = _launcher_pin_dir(accounts_root)
            pin_dir.mkdir(mode=0o700, exist_ok=True)
            try:
                _private_directory(pin_dir)
            except (OSError, ValueError):
                return None
            dir_fd = os.open(str(pin_dir), os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC)
            if not _private_directory_fd(dir_fd):
                return None
            lock_fd = os.open('.pin.lock', os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_CLOEXEC, 0o600, dir_fd=dir_fd)
            fcntl.flock(lock_fd, fcntl.LOCK_EX)

            final_name = f'agy-{sig_hex}'
            final_path = pin_dir / final_name

            # Fast path: reuse existing 0500 pinned clone if verified on its open fd + codesign
            try:
                pfd = os.open(final_name, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC, dir_fd=dir_fd)
            except FileNotFoundError:
                pfd = -1
            except OSError:
                return None
            if pfd >= 0:
                try:
                    pst = os.fstat(pfd)
                    uid = os.getuid()
                    if stat.S_ISREG(pst.st_mode) and pst.st_uid == uid and (pst.st_mode & 0o777) == 0o500 and pst.st_nlink == 1:
                        pkey = (pst.st_dev, pst.st_ino, pst.st_size, pst.st_mtime_ns, pst.st_ctime_ns)
                        with _PINNED_VERIFIED_LOCK:
                            already = pkey in _PINNED_VERIFIED_CACHE
                        if already or (_verify_official_binary_signature(final_path, pst) and _scan_fd_for_marker(pfd)):
                            if not already:
                                with _PINNED_VERIFIED_LOCK:
                                    if len(_PINNED_VERIFIED_CACHE) >= 32:
                                        _PINNED_VERIFIED_CACHE.clear()
                                    _PINNED_VERIFIED_CACHE.add(pkey)
                            if hold_lease:
                                fcntl.flock(pfd, fcntl.LOCK_SH)
                                lease_fd = pfd
                                pfd = -1
                            result_meta = (final_path, src_fp)
                    if result_meta is None:
                        try:
                            os.unlink(final_name, dir_fd=dir_fd)
                        except OSError:
                            return None
                finally:
                    if pfd >= 0:
                        os.close(pfd)

            if result_meta is None:
                tmp_name = f'.agy-pin-{os.getpid()}-{secrets.token_hex(6)}'
                tmp_path = pin_dir / tmp_name
                if not _clone_fd_into_dir(src_fd, src_st, dir_fd, tmp_name):
                    return None
                cfd = -1
                try:
                    cfd = os.open(tmp_name, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC, dir_fd=dir_fd)
                    os.fchmod(cfd, 0o500)
                    cst = os.fstat(cfd)
                    if (
                        not stat.S_ISREG(cst.st_mode)
                        or cst.st_uid != os.getuid()
                        or (cst.st_mode & 0o777) != 0o500
                        or cst.st_nlink != 1
                        or not _verify_official_binary_signature(tmp_path, cst)
                        or not _scan_fd_for_marker(cfd)
                    ):
                        try:
                            os.unlink(tmp_name, dir_fd=dir_fd)
                        except OSError:
                            pass
                        return None
                    os.replace(tmp_name, final_name, src_dir_fd=dir_fd, dst_dir_fd=dir_fd)
                    ckey = (cst.st_dev, cst.st_ino, cst.st_size, cst.st_mtime_ns, cst.st_ctime_ns)
                    with _PINNED_VERIFIED_LOCK:
                        if len(_PINNED_VERIFIED_CACHE) >= 32:
                            _PINNED_VERIFIED_CACHE.clear()
                        _PINNED_VERIFIED_CACHE.add(ckey)
                    if hold_lease:
                        fcntl.flock(cfd, fcntl.LOCK_SH)
                        lease_fd = cfd
                        cfd = -1
                except OSError:
                    try:
                        os.unlink(tmp_name, dir_fd=dir_fd)
                    except OSError:
                        pass
                    return None
                finally:
                    if cfd >= 0:
                        os.close(cfd)

                # Conservative retention: keep recent clones, anything <24h old, AND skip any file with an active launch lease
                try:
                    now_ts = time.time()
                    aged: list[tuple[float, str]] = []
                    for ent in os.scandir(pin_dir):
                        if ent.name == final_name or not ent.name.startswith('agy-'):
                            continue
                        try:
                            est = ent.stat(follow_symlinks=False)
                        except OSError:
                            continue
                        aged.append((est.st_ctime, ent.name))
                    aged.sort(reverse=True)
                    for idx, (ctime, name) in enumerate(aged):
                        if idx >= _PIN_KEEP_RECENT - 1 and (now_ts - ctime) > _PIN_RETENTION_SECONDS:
                            cand_fd = -1
                            try:
                                cand_fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC, dir_fd=dir_fd)
                                fcntl.flock(cand_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                                os.unlink(name, dir_fd=dir_fd)
                            except OSError:
                                pass
                            finally:
                                if cand_fd >= 0:
                                    try:
                                        os.close(cand_fd)
                                    except OSError:
                                        pass
                except OSError:
                    pass
                result_meta = (final_path, src_fp)
        finally:
            try:
                os.close(src_fd)
            finally:
                try:
                    if lock_fd >= 0:
                        try:
                            fcntl.flock(lock_fd, fcntl.LOCK_UN)
                        except OSError:
                            pass
                        try:
                            os.close(lock_fd)
                        except OSError:
                            pass
                finally:
                    if dir_fd >= 0:
                        os.close(dir_fd)
        if result_meta is None:
            return None
        ret_lease_fd = lease_fd
        lease_fd = None
        return result_meta[0], result_meta[1], ret_lease_fd
    except (OSError, ValueError):
        return None
    finally:
        if lease_fd is not None:
            try:
                os.close(lease_fd)
            except OSError:
                pass


def _dir_identities(paths) -> set[tuple[int, int]]:
    ids: set[tuple[int, int]] = set()
    for p in paths:
        try:
            st = Path(p).stat()
            ids.add((st.st_dev, st.st_ino))
        except OSError:
            pass
    return ids


def _path_case_inside(path: Path, parent: Path) -> bool:
    if sys.platform != 'darwin':
        return _inside(path, parent)
    p_low = str(path).lower().rstrip('/')
    par_low = str(parent).lower().rstrip('/')
    return p_low == par_low or p_low.startswith(par_low + '/')


def _path_case_overlaps(a: Path, b: Path) -> bool:
    return _path_case_inside(a, b) or _path_case_inside(b, a)


def validate_managed_workspace(home, workspace, *, sandbox_mode: str = 'strict') -> Path:
    """Enforce managed-account workspace restrictions using filesystem identity + case-safe path checks."""
    eff_mode = normalize_sandbox_mode(sandbox_mode, default='strict')
    work = Path(workspace).resolve(strict=True)
    if not work.is_dir():
        raise ValueError('Choose a project folder separate from AGY credentials and Hermes profiles')
    home_path = Path(home).resolve()
    accounts_root = home_path.parent.parent.resolve() if home_path.parent.name == 'homes' else home_path
    userhomes = {Path.home().resolve()}
    try:
        import pwd
        userhomes.add(Path(pwd.getpwuid(os.getuid()).pw_dir).resolve())
    except Exception:
        pass
    work_chain = [work, *work.parents]
    work_ids = _dir_identities(work_chain)
    if 'agy-accounts' in {part.lower() for part in work.parts}:
        raise ValueError('Choose a project folder separate from AGY credentials and Hermes profiles')
    if eff_mode in ('identity', 'off'):
        forbidden: list[Path] = [accounts_root, Path('/Library/Keychains')]
        for userhome in userhomes:
            forbidden.extend((userhome / '.gemini', userhome / 'Library' / 'Keychains'))
        forb_ids = _dir_identities(forbidden)
        if (work_ids & forb_ids) or any(_path_case_inside(work, p) for p in forbidden):
            raise ValueError('Choose a project folder separate from AGY credentials and Hermes profiles')
    else:
        forbidden = [accounts_root, Path('/Library/Keychains')]
        for userhome in userhomes:
            forbidden.extend((
                userhome / '.gemini', userhome / '.hermes', userhome / 'Library',
                userhome / '.ssh', userhome / '.config', userhome / '.aws',
                userhome / '.gnupg', userhome / '.kube', userhome / '.docker',
                userhome / '.netrc', userhome / '.npmrc', userhome / '.pypirc',
            ))
        forb_ids = _dir_identities(forbidden)
        if work_ids & forb_ids:
            raise ValueError('Choose a project folder separate from AGY credentials and Hermes profiles')
        # Also reject when `work` is an ancestor of any existing forbidden dir (overlap in either direction)
        work_self_id = _dir_identities([work])
        for p in forbidden:
            try:
                p_real = p.resolve(strict=True)
                if work_self_id & _dir_identities([p_real, *p_real.parents]):
                    raise ValueError('Choose a project folder separate from AGY credentials and Hermes profiles')
            except OSError:
                pass
            if _path_case_overlaps(work, p):
                raise ValueError('Choose a project folder separate from AGY credentials and Hermes profiles')
    return work


def ensure_managed_cred_tree_integrity(home) -> Path:
    """Verify managed account home exists and its credential tree has no symlinks/hardlinks/escapes."""
    home_raw = Path(home)
    if home_raw.is_symlink():
        raise ValueError('Invalid managed account home')
    try:
        home_p = home_raw.resolve(strict=True)
    except OSError as exc:
        raise ValueError('Invalid managed account home') from exc
    if not _verify_managed_cred_tree(home_p):
        raise ValueError('Managed AGY account credential tree failed integrity check (symlink or hardlinked credential)')
    return home_p


def effective_sandbox_state(
    requested_mode,
    *,
    managed_home=None,
    workspace=None,
    exe: Path | str | None = None,
) -> tuple[str, str]:
    """Compute ``(actual_effective_sandbox_mode, exe_fingerprint)`` for pool/prewarm keying."""
    req = normalize_sandbox_mode(requested_mode, default='strict')
    home_p: Path | None = None
    if managed_home is not None:
        # Credential integrity applies across ALL managed modes; compromise raises ValueError
        # rather than downgrading to identity.
        home_p = ensure_managed_cred_tree_integrity(managed_home)
    opened = _open_verified_exe(exe)
    if opened is None:
        if home_p is None:
            return ('strict' if req in ('strict', 'identity') else 'off'), ''
        eff = 'strict' if req == 'strict' else 'identity'
        return eff, ''
    fd, target, st = opened
    try:
        fp = _stat_fingerprint(str(target), st)
        if home_p is None:
            # System route has no managed Seatbelt; identity fails closed to strict (--sandbox)
            return ('strict' if req in ('strict', 'identity') else 'off'), fp
        if req == 'strict' or workspace is None:
            return 'strict', fp
        if req == 'identity':
            return 'identity', fp
        accounts_root = home_p.parent.parent.resolve() if home_p.parent.name == 'homes' else home_p
        if (
            supported()
            and _can_pin_off_binary(st, accounts_root)
            and _verify_official_binary_signature(target, st)
            and supports_force_file_token_storage(target)
        ):
            return 'off', fp
        return 'identity', fp
    finally:
        os.close(fd)


def supported():
    return sys.platform == 'darwin' and os.access(SANDBOX, os.X_OK) and os.access(Path.home()/'.gemini/bin/agy', os.X_OK)


def _private_directory(path):
    info = path.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
        raise ValueError('AGY account directory is not private')


def _overlaps(a, b):
    return a == b or a in b.parents or b in a.parents


def _inside(path: Path, parent: Path) -> bool:
    return path == parent or parent in path.parents


def _merge_no_proxy(base: str | None, required: str) -> str:
    parts = [part.strip() for part in (base or '').split(',') if part.strip()]
    for item in required.split(','):
        tok = item.strip()
        if tok and tok not in parts:
            parts.append(tok)
    return ','.join(parts)


def resolve_command(home, argv, *, workspace=None, restrict_workspace: bool = True, sandbox_mode: str | None = None, path_env: str | None = None, proxy_url: str | None = None, hold_pin_lease: bool = False):
    """Build an account-isolated process invocation and return ``(argv, env, actual_mode, actual_exe_fp, lease_fd)`` when *hold_pin_lease* else 4-tuple.

    * ``sandbox_mode='strict'`` (default; also forced for ``workspace=None`` probes): default-deny
      OS sandbox confining filesystem access to ``home`` + ``workspace`` while blocking cross-profile
      ``agy-accounts`` stores inside any workspace.
    * ``sandbox_mode='identity'`` (also the legacy default when ``sandbox_mode is None`` and
      ``restrict_workspace=False``): pure kernel-enforced identity-only Seatbelt blocking macOS
      Keychain, all host ``~/.gemini`` & ``Library/Keychains`` paths (and their symlink targets),
      every profile's ``agy-accounts`` store, external-process signals, and setuid binaries while
      permitting normal filesystem, PTY, Home sessions, and user ``PATH``.
    * ``sandbox_mode='off'`` (when operator sets ``sandbox: false`` / ``'off'``): runs without
      ``sandbox-exec`` using isolated ``HOME`` + ``AGY_CLI_FORCE_FILE_TOKEN_STORAGE=true`` after
      pinning a Google-signed ``0500`` clone of the verified ``agy`` binary in launcher-only
      ``.verified-bins`` and verifying symlink/hardlink-free managed credential paths. Binary
      verification/pinning failures fail closed to ``'identity'``; compromised credential integrity
      (symlinks/hardlinked tokens) raises ``ValueError`` rather than falling back.
    """
    if not supported():
        raise RuntimeError('Managed AGY accounts require macOS process isolation and the official CLI')
    home = Path(home)
    if not home.is_absolute() or not ID.fullmatch(home.name) or home.parent.name != 'homes' or home.is_symlink() or home.parent.is_symlink():
        raise ValueError('Invalid managed account home')
    _private_directory(home)
    home = home.resolve(strict=True)
    tmp = home / '.runtime-tmp'; tmp.mkdir(mode=0o700, exist_ok=True); _private_directory(tmp)
    exe = (Path.home() / '.gemini/bin/agy').resolve(strict=True)
    actual_exe_fp = exe_fingerprint(exe)
    import pwd
    real_userhome = Path(pwd.getpwuid(os.getuid()).pw_dir).resolve()
    userhomes = {Path.home().resolve(), real_userhome}
    accounts_root = home.parent.parent.resolve()
    roots = [home]
    if sandbox_mode is not None:
        eff_mode = normalize_sandbox_mode(sandbox_mode, default='strict')
        if workspace is None:
            eff_mode = 'strict'
    else:
        eff_mode = 'identity' if (workspace is not None and not restrict_workspace) else 'strict'
    use_relaxed_workspace = eff_mode in ('identity', 'off')
    if workspace is not None:
        work = validate_managed_workspace(home, workspace, sandbox_mode=eff_mode)
        roots.append(work)

    # Reject compromised managed credential integrity (symlinks / hardlinked tokens) across ALL
    # managed modes: even Seatbelt ROOT0 permits reading a pre-existing hardlinked token file.
    if not _verify_managed_cred_tree(home):
        raise ValueError('Managed AGY account credential tree failed integrity check (symlink or hardlinked credential)')

    pinned_exe: Path | None = None
    lease_fd: int | None = None
    try:
        if eff_mode == 'off':
            pinned = _pin_verified_off_binary(accounts_root, exe, hold_lease=hold_pin_lease)
            if pinned is None:
                logger.warning(
                    'AGY binary %s could not be verified/pinned for %s; failing closed from sandbox=off to identity Seatbelt',
                    exe,
                    FORCE_FILE_TOKEN_STORAGE_ENV,
                )
                eff_mode = 'identity'
            else:
                pinned_exe, actual_exe_fp, lease_fd = pinned
            # Re-verify credential tree after binary verification/pinning on BOTH success
            # and downgrade-to-identity paths so TOCTOU credential tampering never launches.
            if not _verify_managed_cred_tree(home):
                raise ValueError('Managed AGY account credential tree failed integrity check (symlink or hardlinked credential)')

        if eff_mode == 'off' and pinned_exe is not None:
            final_argv = [str(pinned_exe), *argv]
        elif eff_mode == 'identity':
            sorted_homes = sorted(userhomes, key=str)
            deny_subpaths = [
                '    (subpath "/Library/Keychains")',
                '    (subpath (param "ACCOUNTS_ROOT"))',
                '    (regex #"/[Aa][Gg][Yy]-[Aa][Cc][Cc][Oo][Uu][Nn][Tt][Ss](/|$)")',
            ]
            args = [
                SANDBOX,
                '-D', 'EXE=' + str(exe),
                '-D', 'ROOT0=' + str(home),
                '-D', 'ACCOUNTS_ROOT=' + str(accounts_root),
            ]
            seen_deny_targets: set[str] = {'/Library/Keychains', str(accounts_root)}
            p_idx = 0
            for uh in sorted_homes:
                for base_cand in (uh / 'Library' / 'Keychains', uh / '.gemini'):
                    variants = [str(base_cand)]
                    try:
                        resolved_cand = str(base_cand.resolve(strict=True))
                        if resolved_cand not in variants:
                            variants.append(resolved_cand)
                    except OSError:
                        pass
                    for v in variants:
                        if v in seen_deny_targets:
                            continue
                        seen_deny_targets.add(v)
                        pname = f'DENY_PATH_{p_idx}'
                        p_idx += 1
                        deny_subpaths.append(f'    (subpath (param "{pname}"))')
                        args.extend(['-D', f'{pname}={v}'])
            profile = '''(version 1)
(allow default)
(deny signal)
(allow signal (target same-sandbox))
(deny mach-lookup
    (global-name "com.apple.SecurityServer")
    (global-name "com.apple.securityd")
    (global-name-prefix "com.apple.securityd.")
    (global-name "com.apple.secd")
    (global-name-prefix "com.apple.security.")
    (global-name "com.apple.authd")
    (global-name "com.apple.SecurityAgent")
    (global-name-prefix "com.apple.SecurityAgent.")
    (global-name-prefix "com.apple.CoreAuthentication.")
    (global-name-prefix "com.apple.LocalAuthentication."))
(deny file-read* file-write*
%s)
(allow file-read-metadata file-test-existence)
(allow file-read* file-map-executable (literal (param "EXE")))
(allow file-read* file-write* file-map-executable (subpath (param "ROOT0")))
''' % ('\n'.join(deny_subpaths),)
            final_argv = [*args, '-p', profile, str(exe), *argv]
        else:
            # Use -D parameters rather than interpolating user paths in the sandbox language. No
            # Keychain/LaunchServices Mach lookups or filesystem user-home grants. Cross-profile
            # agy-accounts deny overrides workspace ROOT1 while re-allowing only this account's ROOT0.
            areas = ' '.join('(subpath (param "ROOT%d"))' % i for i in range(len(roots)))
            profile = '''(version 1)
(deny default)
(allow mach-bootstrap syscall* process-exec process-fork sysctl-read pseudo-tty)
(allow signal (target same-sandbox))
(allow file-read-metadata file-test-existence)
(allow file-read-data (literal "/") (literal "/private/var/db/DarwinDirectory/local/recordStore.data"))
(allow file-read* file-map-executable (subpath "/System") (subpath "/usr/lib") (subpath "/usr/share") (subpath "/usr/bin") (subpath "/bin") (subpath "/sbin") (subpath "/Library/Apple") (literal (param "EXE")) %s)
(allow file-read* (subpath "/private/etc") (subpath "/dev") (subpath "/opt/homebrew/opt/ca-certificates") (subpath "/private/var/db/timezone"))
(allow file-write* (literal "/dev/null") (literal "/dev/tty") (literal "/dev/ptmx") (regex #"^/dev/ttys[0-9]+$") %s)
(deny file-read* file-write* (regex #"/[Aa][Gg][Yy]-[Aa][Cc][Cc][Oo][Uu][Nn][Tt][Ss](/|$)"))
(allow file-read* file-write* file-map-executable (subpath (param "ROOT0")))
(allow file-ioctl (literal "/dev/tty") (literal "/dev/ptmx") (regex #"^/dev/ttys[0-9]+$"))
(allow network-outbound (literal "/private/var/run/mDNSResponder") (remote ip "*:*") (local ip "localhost:*"))
(allow mach-lookup (global-name "com.apple.SystemConfiguration.DNSConfiguration"))
(allow network-inbound (local ip "localhost:*"))
(allow network-bind (local ip "localhost:*"))
(allow mach-lookup (global-name "com.apple.trustd.agent") (global-name "com.apple.system.opendirectoryd.libinfo") (global-name "com.apple.SystemConfiguration.configd") (global-name "com.apple.dnssd.service") (global-name "com.apple.bsd.dirhelper"))
''' % (areas, areas)
            args = [SANDBOX, '-D', 'EXE=' + str(exe)]
            for i, path in enumerate(roots):
                args.extend(['-D', 'ROOT%d=%s' % (i, path)])
            final_argv = [*args, '-p', profile, str(exe), *argv]
        env = {
            k: os.environ[k]
            for k in (
                'USER', 'LOGNAME', 'LANG', 'LC_ALL', 'LC_CTYPE',
                'HTTPS_PROXY', 'HTTP_PROXY', 'ALL_PROXY', 'NO_PROXY',
                'https_proxy', 'http_proxy', 'all_proxy', 'no_proxy',
            )
            if k in os.environ
        }
        loc_blob = f"{env.get('LC_ALL', '')} {env.get('LC_CTYPE', '')} {env.get('LANG', '')}".upper()
        if 'UTF-8' not in loc_blob and 'UTF8' not in loc_blob:
            env.setdefault('LANG', 'en_US.UTF-8')
            env.setdefault('LC_CTYPE', 'UTF-8')
        effective_path = path_env if (use_relaxed_workspace and path_env) else (
            os.environ.get('PATH', '/usr/bin:/bin:/usr/sbin:/sbin') if use_relaxed_workspace else '/usr/bin:/bin:/usr/sbin:/sbin'
        )
        from .account_store import validate_proxy_url
        validated_proxy = validate_proxy_url(proxy_url)
        if validated_proxy is not None:
            env.pop('ALL_PROXY', None)
            env.pop('all_proxy', None)
            env['HTTPS_PROXY'] = validated_proxy
            env['HTTP_PROXY'] = validated_proxy
            env['https_proxy'] = validated_proxy
            env['http_proxy'] = validated_proxy
            upper_base = env.get('NO_PROXY') or env.get('no_proxy')
            lower_base = env.get('no_proxy') or env.get('NO_PROXY')
            env['NO_PROXY'] = _merge_no_proxy(upper_base, 'localhost,127.0.0.1,::1')
            env['no_proxy'] = _merge_no_proxy(lower_base, 'localhost,127.0.0.1,::1')
        env.update(HOME=str(home), CFFIXED_USER_HOME=str(home), TMPDIR=str(tmp), PATH=effective_path)
        if eff_mode == 'off':
            env[FORCE_FILE_TOKEN_STORAGE_ENV] = 'true'
        if hold_pin_lease:
            ret_fd = lease_fd
            lease_fd = None
            return final_argv, env, eff_mode, actual_exe_fp, ret_fd
        return final_argv, env, eff_mode, actual_exe_fp
    finally:
        if lease_fd is not None:
            try:
                os.close(lease_fd)
            except OSError:
                pass


def command(home, argv, *, workspace=None, restrict_workspace: bool = True, sandbox_mode: str | None = None, path_env: str | None = None, proxy_url: str | None = None):
    """Build an account-isolated process invocation ``(argv, env)``."""
    final_argv, env, _eff_mode, _exe_fp = resolve_command(
        home,
        argv,
        workspace=workspace,
        restrict_workspace=restrict_workspace,
        sandbox_mode=sandbox_mode,
        path_env=path_env,
        proxy_url=proxy_url,
    )
    return final_argv, env


def session_route(state, store):
    # Historical handles without an owner were created by the system login. Never move
    # one of those (or a named account's conversation) when the user changes the default.
    account = (state.get('account_id', 'system') if state.get('session_id') else store.active()[0]) or 'system'
    if account == 'system':
        return account, None
    if not isinstance(account,str) or not ID.fullmatch(account):
        raise ValueError('Invalid stored AGY account identity')
    return account, store.account_home(account)


def route_for_turn(state):
    from .account_store import get_store
    store = get_store()
    route = session_route(state, store)
    if route[0] == 'system' and store.managed_only:
        raise ValueError('Select a signed-in AGY account first')
    if route[0] == 'system':
        drift_fn = getattr(store, 'system_drift', None)
        if callable(drift_fn):
            drift = drift_fn()
            if isinstance(drift, dict) and drift.get('drifted'):
                pinned = drift.get('pinned_email') or 'previous account'
                actual = drift.get('actual_email') or 'another account'
                raise ValueError(
                    f'System AGY login changed from {pinned} to {actual} (shared macOS Keychain with '
                    f'Antigravity Desktop). Confirm the switch or select an isolated sandbox account '
                    f'in the AGY account panel.'
                )
    return route


_EXACT_VALIDATION_RE = re.compile(r'(?<![A-Za-z0-9_])VALIDATION_REQUIRED(?![A-Za-z0-9_])')


class _BoundedTokenScanner:
    """Streaming exact-token scanner using O(1) memory with mathematically exact word boundaries."""

    _TOKEN_LEN = len(b'VALIDATION_REQUIRED')  # 19 bytes

    @staticmethod
    def _is_word_byte(b: int) -> bool:
        return (48 <= b <= 57) or (65 <= b <= 90) or (97 <= b <= 122) or b == 95

    def __init__(self) -> None:
        self._tail = b''
        self.found = False

    def feed(self, chunk: bytes | bytearray | memoryview | None) -> None:
        if self.found or not chunk:
            return
        buf = self._tail + bytes(chunk)
        full_txt = buf.decode('utf-8', errors='replace')
        for m in _EXACT_VALIDATION_RE.finditer(full_txt):
            # Only confirm during streaming when at least one subsequent character is present,
            # preventing a prefix split of VALIDATION_REQUIRED_SUFFIX at a chunk boundary.
            if m.end() < len(full_txt):
                self.found = True
                self._tail = b''
                return
        # Keep at most 19 trailing bytes plus 1 sentinel byte preserving whether the
        # immediately preceding byte was a word char (so _VALIDATION_REQUIRED across any
        # chunk/tail offset never loses its leading '_' lookbehind).
        if len(buf) > self._TOKEN_LEN:
            prefix = b'_' if self._is_word_byte(buf[-self._TOKEN_LEN - 1]) else b' '
            self._tail = prefix + buf[-self._TOKEN_LEN:]
        else:
            self._tail = buf

    def finish(self) -> bool:
        if not self.found and self._tail:
            txt = self._tail.decode('utf-8', errors='replace')
            if _EXACT_VALIDATION_RE.search(txt):
                self.found = True
        self._tail = b''
        return self.found


class QuotaProbeError(ValueError):
    """Sanitized failure from probing ``agy``; carries ``probe_reason`` without raw stderr/URLs."""

    def __init__(self, message: str, *, probe_reason: str | None = None) -> None:
        super().__init__(message)
        self.probe_reason = probe_reason


def _has_exact_validation_token(stdout_bytes, stderr_bytes) -> bool:
    for data in (stdout_bytes, stderr_bytes):
        if not data:
            continue
        scanner = _BoundedTokenScanner()
        scanner.feed(data)
        if scanner.finish():
            return True
    return False


def _kill_process_group(pid: int) -> None:
    try:
        os.killpg(pid, signal.SIGKILL)
    except (ProcessLookupError, PermissionError, OSError):
        pass


def _read(home, args, timeout, *, proxy_url=None):
    cmd, env = command(home, args, proxy_url=proxy_url)
    p = subprocess.Popen(cmd, env=env, cwd=home, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                         stderr=subprocess.PIPE, close_fds=True, start_new_session=True)
    stdout_pipe = getattr(p, 'stdout', None)
    stderr_pipe = getattr(p, 'stderr', None)
    has_real_fds = (
        stdout_pipe is not None and callable(getattr(stdout_pipe, 'fileno', None))
        and stderr_pipe is not None and callable(getattr(stderr_pipe, 'fileno', None))
    )
    if not has_real_fds:
        try:
            raw, err_raw = p.communicate(timeout=timeout)
        except subprocess.TimeoutExpired:
            _kill_process_group(p.pid)
            p.communicate()
            raise QuotaProbeError('Account read timed out', probe_reason='PROBE_TIMEOUT') from None
        if p.returncode or len(raw) > 1_000_000:
            if _has_exact_validation_token(raw, err_raw):
                raise QuotaProbeError('Account requires validation', probe_reason='VALIDATION_REQUIRED')
            raise QuotaProbeError('Account data unavailable', probe_reason='PROBE_UNAVAILABLE')
        return raw

    raw_buf = bytearray()
    out_scanner = _BoundedTokenScanner()
    err_scanner = _BoundedTokenScanner()
    exceeded = False
    deadline = time.monotonic() + float(timeout)
    complete = False
    try:
        with selectors.DefaultSelector() as sel:
            sel.register(stdout_pipe, selectors.EVENT_READ, 'out')
            sel.register(stderr_pipe, selectors.EVENT_READ, 'err')
            while sel.get_map():
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise subprocess.TimeoutExpired(cmd, timeout)
                for key, _ in sel.select(remaining):
                    chunk = os.read(key.fd, 65536)
                    if not chunk:
                        sel.unregister(key.fd)
                        continue
                    if key.data == 'err':
                        err_scanner.feed(chunk)
                    else:
                        out_scanner.feed(chunk)
                        if not exceeded:
                            if len(raw_buf) + len(chunk) <= 1_000_000:
                                raw_buf.extend(chunk)
                            else:
                                exceeded = True
        remaining = max(0.0, deadline - time.monotonic())
        p.wait(timeout=remaining)
        complete = True
    except subprocess.TimeoutExpired:
        _kill_process_group(p.pid)
        try:
            p.wait(timeout=1.0)
        except Exception:
            pass
        raise QuotaProbeError('Account read timed out', probe_reason='PROBE_TIMEOUT') from None
    finally:
        if not complete:
            _kill_process_group(p.pid)
        for pipe in (stdout_pipe, stderr_pipe):
            try:
                pipe.close()
            except Exception:
                pass
    found_validation = out_scanner.finish() or err_scanner.finish()
    if p.returncode or exceeded:
        if found_validation:
            raise QuotaProbeError('Account requires validation', probe_reason='VALIDATION_REQUIRED')
        raise QuotaProbeError('Account data unavailable', probe_reason='PROBE_UNAVAILABLE')
    return bytes(raw_buf)


def quota_payload(home, *, proxy_url=None):
    raw = _read(home, ['-p','/usage','--output-format','json'], 15, proxy_url=proxy_url)
    try:
        payload = json.loads(raw)
    except Exception:
        if _has_exact_validation_token(raw, None):
            raise QuotaProbeError('Account requires validation', probe_reason='VALIDATION_REQUIRED') from None
        raise
    if not isinstance(payload,dict) or payload.get('status') != 'SUCCESS' or type(payload.get('num_turns')) is not int or payload['num_turns'] != 0 or (payload.get('command') or {}).get('name') != 'usage':
        if _has_exact_validation_token(raw, None):
            raise QuotaProbeError('Account requires validation', probe_reason='VALIDATION_REQUIRED')
        raise QuotaProbeError('No authenticated zero-turn quota receipt', probe_reason='PROBE_UNAVAILABLE')
    return payload


def read_quota(account_id, store):
    from .quota_windows import windows
    proxy_url = None
    if account_id != 'system' and callable(getattr(store, 'get_account_proxy', None)):
        proxy_url = store.get_account_proxy(account_id)
    home = store.account_home(account_id)
    payload = quota_payload(home, proxy_url=proxy_url) if proxy_url is not None else quota_payload(home)
    return windows(payload)


def model_listing(home, *, proxy_url=None):
    return _read(home, ['models'], 8, proxy_url=proxy_url).decode('utf-8')
