"""Execute Google's own CLI in a separate identity context for each managed account.

A different HOME alone does not isolate a macOS login: the login keychain can still be
shared. Managed invocations therefore use an additional default-deny OS sandbox (also
for --login, models and /usage). The legacy system route stays unchanged. No token is
imported, parsed, copied, returned to a UI or written by this module.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import re
import selectors
import signal
import stat
import subprocess
import sys
import time
import urllib.parse

SANDBOX = '/usr/bin/sandbox-exec'
ID = re.compile(r'[0-9a-f]{32}\Z')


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


def command(home, argv, *, workspace=None, restrict_workspace: bool = True, path_env: str | None = None, proxy_url: str | None = None):
    """Build a confined process invocation. Never retry without the OS boundary.

    * ``restrict_workspace=True`` (default; also used for ``workspace=None`` probes): default-deny
      OS sandbox confining filesystem access to ``home`` + ``workspace`` while allowing PTYs.
    * ``restrict_workspace=False`` (when operator sets ``sandbox: false``): identity-only OS
      sandbox that keeps macOS Keychain, host ``~/.gemini``, sibling managed accounts, and
      external-process signals kernel-blocked while permitting normal filesystem, PTY, Home
      sessions, and user ``PATH`` access.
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
    import pwd
    real_userhome = Path(pwd.getpwuid(os.getuid()).pw_dir).resolve()
    userhomes = {Path.home().resolve(), real_userhome}
    accounts_root = home.parent.parent.resolve()
    roots = [home]
    use_identity_only = (workspace is not None) and (not restrict_workspace)
    if workspace is not None:
        work = Path(workspace).resolve(strict=True)
        if not work.is_dir():
            raise ValueError('Choose a project folder separate from AGY credentials and Hermes profiles')
        if use_identity_only:
            # Identity-only mode blocks Keychain, ~/.gemini, and agy-accounts at the kernel level,
            # so Home (~) and normal directories are safe; only refuse running directly inside
            # credential/account stores themselves.
            for userhome in userhomes:
                cred_dirs = (
                    accounts_root,
                    userhome / '.gemini',
                    userhome / 'Library' / 'Keychains',
                    Path('/Library/Keychains'),
                )
                if 'agy-accounts' in work.parts or any(_inside(work, p) for p in cred_dirs):
                    raise ValueError('Choose a project folder separate from AGY credentials and Hermes profiles')
        else:
            for userhome in userhomes:
                private = [accounts_root, userhome / '.gemini', userhome / '.hermes', userhome / 'Library',
                           userhome / '.ssh', userhome / '.config', userhome / '.aws',
                           userhome / '.gnupg', userhome / '.kube', userhome / '.docker',
                           userhome / '.netrc', userhome / '.npmrc', userhome / '.pypirc',
                           Path('/Library/Keychains')]
                if 'agy-accounts' in work.parts or any(_overlaps(work, p) for p in private):
                    raise ValueError('Choose a project folder separate from AGY credentials and Hermes profiles')
        roots.append(work)

    if use_identity_only:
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
    (subpath "/Library/Keychains")
    (subpath (param "USER_KEYCHAINS"))
    (subpath (param "USER_GEMINI"))
    (subpath (param "ACCOUNTS_ROOT")))
(allow file-read-metadata file-test-existence)
(allow file-read* file-map-executable (literal (param "EXE")) (subpath (param "USER_GEMINI_BIN")))
(allow file-read* file-write* file-map-executable (subpath (param "ROOT0")))
'''
        args = [
            SANDBOX,
            '-D', 'EXE=' + str(exe),
            '-D', 'ROOT0=' + str(home),
            '-D', 'ACCOUNTS_ROOT=' + str(accounts_root),
            '-D', 'USER_GEMINI=' + str(real_userhome / '.gemini'),
            '-D', 'USER_GEMINI_BIN=' + str(real_userhome / '.gemini' / 'bin'),
            '-D', 'USER_KEYCHAINS=' + str(real_userhome / 'Library' / 'Keychains'),
        ]
    else:
        # Use -D parameters rather than interpolating user paths in the sandbox language. No
        # Keychain/LaunchServices Mach lookups or filesystem user-home grants. Google OAuth
        # happens in the browser the human opens; only the official CLI sees their input.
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
    effective_path = path_env if (use_identity_only and path_env) else (
        os.environ.get('PATH', '/usr/bin:/bin:/usr/sbin:/sbin') if use_identity_only else '/usr/bin:/bin:/usr/sbin:/sbin'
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
    return [*args, '-p', profile, str(exe), *argv], env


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
