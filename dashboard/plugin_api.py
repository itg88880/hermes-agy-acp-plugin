"""Desktop account quota + confirmation backend.

Three read/write routes under ``/api/plugins/agy-acp-spike/``:

* ``GET  /quota``           — current route (account id or canonical ``system``) and its quota
* ``GET  /accounts``        — roster with per-account 5h/weekly status, active marker, login state
* ``POST /accounts/select`` — confirmed active-route switch (revision CAS)

Plus ``GET /accounts/session?session_id=…`` — which account the named conversation is
already bound to. The default route is *not* the conversation: an old chat keeps the account it
started on, so a focused status-bar reading must come from this binding, never from ``/quota``.

Scoped *private* state (roster, active revision, staged homes) belongs to ``account_store``;
quota for a managed account is read by the parent's ``account_runtime.read_quota`` in that
account's staged HOME, the system route by the original in-place ``agy -p /usage`` probe. This
module never opens a credential file.

Every handler requires an authenticated local native principal
(``request.state.native_http_principal``, set by the dashboard's
``authenticate_native_http`` seam from the Desktop's ticket) — not bare loopback, and not a
forwarded proxy credential. The grant must be the object shape that seam emits: a non-empty
profile, a purpose the host still knows, that purpose's exact capability set, and a
profile-level scope. The grant's profile must be the profile being read; the host offers no
room/user granularity for plugin HTTP, so any other ``?profile=`` is refused rather than
resolved. That check is exported as :func:`require_principal` so ``dashboard/login_routes.py``
gates its own handlers the same way; the session-scoped read adds
:func:`require_session_principal` for the ticket's session permission.

Reads are inert (an absent store simply means the system route). Only a confirmed select
switches the route; ``GET`` and a new login never do. Managed quota results are cached per
profile+account for :data:`TTL` seconds. System reads share an in-flight probe but do not
reuse its identity after completion: the operator can change the CLI login outside Hermes.
Managed emails come from the same profile's verified roster, never from display labels.

Because the roster is filled in the background, an integration test should not expect every
row to carry a reading on its first response: rows answer ``pending`` right away and are
probed within :data:`ACCOUNTS_WAIT_S` per request, so polling ``/accounts`` (or the blocking
``/quota`` for the active route) converges within a few seconds without any upstream contact
beyond the stubbed/live CLI itself.

A real (confirmed, actually different) route change drops the account-dependent model catalog
— the provider's in-process memo and the host's per-profile models cache row — so the picker
re-lists the new login's models on the next read, with no upstream call here.
"""

from __future__ import annotations

from concurrent.futures import Future, TimeoutError as FutureTimeout
import contextlib
from contextvars import copy_context
from datetime import datetime, timezone
import fcntl
import importlib
import importlib.util
import json
import logging
import os
from pathlib import Path
import re
import sqlite3
import sys
import threading
import time
import types
import urllib.parse

from fastapi import APIRouter, Body, Depends, HTTPException, Request, Response
from fastapi.responses import JSONResponse
from hermes_constants import get_hermes_home

_logger = logging.getLogger(__name__)

router = APIRouter()

#: Cache lifetime for one profile+account probe, success or failure.
TTL = 300
#: How long one ``/accounts`` request waits for missing rows before answering ``pending``.
ACCOUNTS_WAIT_S = 2.5
#: A fresh system identity may take longer than the managed roster's quota budget.
SYSTEM_PROBE_S = 15
SYSTEM_WAIT_S = SYSTEM_PROBE_S + 1
#: Simultaneous CLI probes; the rest queue on their own account key.
MAX_PROBES = 3

_HERE = Path(__file__).resolve().parent
_PLUGIN_DIR = _HERE.parent
_DEFAULT_PKG = "_hermes_agy_acp_spike_runtime"
_PLUGIN_DIR_RESOLVED = _PLUGIN_DIR.resolve()
_RELOAD_DIR_CACHE: dict[str, bool] = {}

#: ``(profile, account_key) -> (expiry_monotonic, version, data)``; kept as a plain dict so an
#: isolated import can clear it. ``account_key`` is the account id or ``"system"``.
_cache: dict = {}
#: Short-lived coalescing cache for ``GET /accounts`` system row so a 4s probe finishing after
#: ``ACCOUNTS_WAIT_S`` (2.5s) is picked up on the next poll instead of spawning an endless stale loop.
#: Never used by ``GET /quota`` (which always probes fresh).
_system_recent: dict = {}
SYSTEM_RECENT_TTL = 15.0
_state_lock = threading.Lock()
_disk_cache_lock = threading.Lock()
_versions: dict = {}
_generations: dict = {}
_inflight: dict = {}
_slots = threading.BoundedSemaphore(MAX_PROBES)
#: Max age (seconds) for serving a disk-cached quota snapshot as ``stale`` on cold boot
#: while a live background probe runs.
DISK_CACHE_MAX_AGE_S = 24 * 3600

SYSTEM_LABEL = "系统默认（agy）"
#: Chip label when an isolated profile has no account selected yet.
UNSELECTED_LABEL = "未选择账号"


def _now() -> float:
    """Monotonic clock indirection (one seam tests can freeze)."""
    return time.monotonic()


# --- sibling modules ---------------------------------------------------------

def _module_belongs_to_plugin(mod: object) -> bool:
    """True when *mod* is a package root for this plugin (live dir or providers snapshot)."""
    if not isinstance(mod, types.ModuleType):
        return False
    candidates: list[Path] = []
    mod_file = getattr(mod, "__file__", None)
    if isinstance(mod_file, str) and mod_file:
        candidates.append(Path(mod_file).parent)
    for raw_path in getattr(mod, "__path__", None) or ():
        if isinstance(raw_path, str) and raw_path:
            candidates.append(Path(raw_path))
    for cand in candidates:
        try:
            resolved = cand.resolve()
        except OSError:
            continue
        if resolved == _PLUGIN_DIR_RESOLVED:
            return True
        key = str(resolved)
        cached = _RELOAD_DIR_CACHE.get(key)
        if cached is not None:
            if cached:
                return True
            continue
        is_match = (
            (resolved / "core" / "acp_client.py").is_file()
            and (resolved / "dashboard" / "plugin_api.py").is_file()
            and (resolved / "plugin.yaml").is_file()
        )
        if is_match:
            try:
                yaml_txt = (resolved / "plugin.yaml").read_text(encoding="utf-8", errors="ignore")
                is_match = bool(re.search(r"(?m)^name:\s*['\"]?agy-acp-spike['\"]?\s*$", yaml_txt))
            except OSError:
                is_match = False
        _RELOAD_DIR_CACHE[key] = is_match
        if is_match:
            return True
    return False


def _package_root_for_module(mod_name: str) -> str:
    if mod_name.startswith("hermes_plugins."):
        parts = mod_name.split(".", 2)
        return ".".join(parts[:2]) if len(parts) >= 2 else mod_name
    return mod_name.split(".", 1)[0]


def _resolve_runtime_pkg() -> str:
    """Find the live provider package in ``sys.modules`` (if loaded) so pool/turn state is shared."""
    if __package__ and "." in __package__:
        own_root = __package__.rsplit(".", 1)[0]
        if own_root in sys.modules:
            return own_root
    providers_mod = sys.modules.get("providers")
    if providers_mod is not None:
        prof = None
        try:
            home = Path(get_hermes_home())
            layers = getattr(providers_mod, "_HOME_LAYERS", None)
            layers_lock = getattr(providers_mod, "_HOME_LAYERS_LOCK", None)
            if isinstance(layers, dict):
                try:
                    from hermes_constants import hermes_home_key
                    hkey = hermes_home_key(home)
                except Exception:
                    hkey = str(home)
                if layers_lock is not None:
                    with layers_lock:
                        layer = layers.get(hkey)
                else:
                    layer = layers.get(hkey)
                if layer is not None and isinstance(getattr(layer, "registry", None), dict):
                    prof = layer.registry.get("agy-acp")
            if prof is None and isinstance(getattr(providers_mod, "_REGISTRY", None), dict):
                prof = providers_mod._REGISTRY.get("agy-acp")
        except Exception:
            prof = None
        if prof is not None:
            prof_mod = getattr(type(prof), "__module__", "")
            if isinstance(prof_mod, str) and prof_mod:
                root = _package_root_for_module(prof_mod)
                if _module_belongs_to_plugin(sys.modules.get(root)):
                    return root

    try:
        from hermes_constants import hermes_home_key
        import hashlib
        hkey = hermes_home_key(Path(get_hermes_home()))
        home_digest = hashlib.sha1(hkey.encode("utf-8")).hexdigest()[:10]
    except Exception:
        home_digest = ""

    preferred: str | None = None
    fallback_live: str | None = None
    for name, mod in list(sys.modules.items()):
        is_provider_ns = name.startswith("_hermes_user_provider_") and "_agy_acp_spike" in name and "." not in name
        is_plugin_ns = name == "hermes_plugins.agy_acp_spike" or name.startswith("hermes_plugins.agy_acp_spike__home_")
        if not (is_provider_ns or is_plugin_ns):
            continue
        if not _module_belongs_to_plugin(mod):
            continue
        if home_digest and name.startswith(f"_hermes_user_provider_{home_digest}_agy_acp_spike"):
            preferred = name
        else:
            fallback_live = name
    return preferred or fallback_live or _DEFAULT_PKG


def _plugin_package(pkg_name: str | None = None) -> types.ModuleType:
    """Ensure the runtime namespace package exists so siblings' relative imports resolve."""
    name = pkg_name or _resolve_runtime_pkg()
    pkg = sys.modules.get(name)
    if pkg is None:
        pkg = types.ModuleType(name)
        pkg.__path__ = [str(_PLUGIN_DIR)]
        pkg.__package__ = name
        sys.modules[name] = pkg
    return pkg


_MODULE_SUBPKG = {
    "account_runtime": "accounts",
    "account_store": "accounts",
    "account_usage": "accounts",
    "catalog": "accounts",
    "failover": "accounts",
    "login": "accounts",
    "quota_usage": "accounts",
    "quota_windows": "accounts",
    "session_handoff": "accounts",
    "acp_client": "core",
    "adapter": "core",
    "host_context": "core",
    "host_shim": "core",
    "native_compact": "core",
    "native_usage": "core",
    "relay_telemetry": "core",
    "subagent_watch": "subagents",
    "delegation_bridge": "subagents",
    "activity": "features",
    "media": "features",
    "thought_translator": "features",
    "login_routes": "dashboard",
}


def _load(name: str, directory: Path):
    """Import a plugin module, preferring the live provider package when already loaded."""
    pkg_name = _resolve_runtime_pkg()
    _plugin_package(pkg_name)
    if directory == _PLUGIN_DIR:
        subpkg = _MODULE_SUBPKG.get(name)
    elif directory == _HERE:
        subpkg = "dashboard"
    else:
        subpkg = None
    dotted = f"{subpkg}.{name}" if subpkg else name
    full = f"{pkg_name}.{dotted}"
    try:
        return importlib.import_module(full)
    except ModuleNotFoundError as exc:
        if exc.name not in (full, dotted, name):
            raise
    path = (directory / subpkg / f"{name}.py") if subpkg else (directory / f"{name}.py")
    spec = importlib.util.spec_from_file_location(full, path)
    if spec is None or spec.loader is None:
        raise ImportError(f"cannot load {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[full] = module
    try:
        spec.loader.exec_module(module)
    except Exception:
        sys.modules.pop(full, None)
        raise
    return module


def account_store():
    return _load("account_store", _PLUGIN_DIR)


def get_store(profile_dir=None):
    """The scoped store; creates nothing (frozen interface re-export)."""
    return account_store().get_store(profile_dir)


# Extracted verbatim by the parent so the agent half validates the same receipt shape.
windows = _load("quota_windows", _PLUGIN_DIR).windows


_EMAIL = re.compile(r"[^\s@,;<>()'\"]+@[^\s@,;<>()'\"]+\.[A-Za-z]{2,}")
# Observed in the pinned agy 1.5.19 /usage process. An unrecognized version/shape,
# auth method, or ambiguous receipt must not make another field look like an identity.
_NATIVE_AUTH_RESULT = re.compile(
    rb"I[0-9]{4} [0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{6} +[0-9]+ "
    rb"server_oauth\.go:[0-9]+\] applyAuthResult: email=([^\s,]*), authMethod=([^\s,]+), "
)


def _email(value):
    return value.lower() if isinstance(value, str) and len(value) <= 254 and _EMAIL.fullmatch(value) else None


def _system_email(raw: bytes | bytearray) -> str | None:
    # Match only the native authentication result in this subprocess, not arbitrary
    # strings in its output. A second, different result (including no identity) is ambiguous.
    seen = set()
    for line in raw.splitlines():
        match = _NATIVE_AUTH_RESULT.match(line)
        if match:
            email, method = match.groups()
            try:
                seen.add(_email(email.decode('utf-8')) if method == b'consumer' else None)
            except UnicodeDecodeError:
                seen.add(None)
    return seen.pop() if len(seen) == 1 else None


def _fetch() -> tuple[list, str | None]:
    """Probe the pinned system CLI with zero turns; identity comes only from its own log pipe.

    The public --log-file flag routes the fresh process's native auth report to an
    anonymous pipe, never to an on-disk diagnostic log. Nothing here reads credential
    stores, historical logs, another Google client, or text containing an arbitrary email.
    """
    import os
    import selectors
    import signal
    import subprocess

    exe = Path.home() / '.gemini/bin/agy'
    env = {
        k: os.environ[k]
        for k in (
            'HOME', 'USER', 'LOGNAME', 'LANG', 'TMPDIR',
            'HTTPS_PROXY', 'HTTP_PROXY', 'ALL_PROXY', 'NO_PROXY',
            'https_proxy', 'http_proxy', 'all_proxy', 'no_proxy',
        )
        if k in os.environ
    }
    env['PATH'] = '/usr/bin:/bin:/usr/sbin:/sbin:/opt/homebrew/bin'
    read_fd, write_fd = os.pipe()
    deadline = time.monotonic() + SYSTEM_PROBE_S
    with os.fdopen(read_fd, 'rb') as auth, os.fdopen(write_fd, 'wb') as writer, selectors.DefaultSelector() as reads:
        args = [str(exe), '-p', '/usage', '--output-format', 'json', '--log-file', f'/dev/fd/{write_fd}']
        with subprocess.Popen(args, cwd=exe.parent, env=env, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                              stderr=subprocess.PIPE, start_new_session=True, pass_fds=(write_fd,)) as p:
            writer.close()
            rt = _load("account_runtime", _PLUGIN_DIR)
            raw, native = bytearray(), bytearray()
            err_scanner = rt._BoundedTokenScanner()
            complete = False
            try:
                assert p.stdout is not None
                reads.register(p.stdout, selectors.EVENT_READ, raw)
                reads.register(auth, selectors.EVENT_READ, native)
                if p.stderr is not None:
                    reads.register(p.stderr, selectors.EVENT_READ, err_scanner)
                while reads.get_map():
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise TimeoutError('quota command timed out')
                    for key, _ in reads.select(remaining):
                        chunk = os.read(key.fd, 65536)
                        if not chunk:
                            reads.unregister(key.fd)
                        elif key.data is err_scanner:
                            err_scanner.feed(chunk)
                        else:
                            key.data.extend(chunk)
                            if len(key.data) > 1_000_000:
                                raise ValueError('quota command output exceeds limit')
                p.wait(timeout=max(0.0, deadline - time.monotonic()))
                complete = True
            finally:
                if not complete:
                    try:
                        os.killpg(p.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
            err_has_validation = err_scanner.finish()
            if p.returncode:
                if err_has_validation or rt._has_exact_validation_token(raw, None):
                    raise rt.QuotaProbeError('quota command requires validation', probe_reason='VALIDATION_REQUIRED')
                raise rt.QuotaProbeError('quota command unavailable', probe_reason='PROBE_UNAVAILABLE')
    try:
        groups = windows(json.loads(raw))  # verifies success and a genuine zero-turn /usage
    except Exception:
        rt = _load("account_runtime", _PLUGIN_DIR)
        if err_has_validation or rt._has_exact_validation_token(raw, None):
            raise rt.QuotaProbeError('quota command requires validation', probe_reason='VALIDATION_REQUIRED') from None
        raise
    return groups, _system_email(native)


# --- auth --------------------------------------------------------------------

#: The host's own purpose → capability table (``gateway.runtime_bootstrap``). Kept as a fallback
#: for an isolated import; the host module is preferred so a future purpose cannot go unnoticed.
_NATIVE_CAPABILITIES = {"native-http": frozenset({"http:owner"})}

_SCOPE_KINDS = frozenset({"profile", "host"})


def _purpose_capabilities() -> dict:
    try:
        from gateway.runtime_bootstrap import _PURPOSE_CAPABILITIES

        return dict(_PURPOSE_CAPABILITIES)
    except Exception:  # pragma: no cover - isolated unit import
        return dict(_NATIVE_CAPABILITIES)


def _parse_http_origin(value: str) -> tuple[str, str, int | None] | None:
    """Parse an HTTP(S) Origin header strictly; returns ``(scheme, host, port)`` or None."""
    if not isinstance(value, str) or not value:
        return None
    if value.strip().lower() == "null":
        return None
    if any(ord(c) <= 32 or ord(c) >= 127 or c in "\\,?#%" for c in value):
        return None
    try:
        parsed = urllib.parse.urlsplit(value)
    except ValueError:
        return None
    if (
        parsed.scheme not in {"http", "https"}
        or not parsed.hostname
        or parsed.username is not None
        or parsed.password is not None
        or parsed.path
        or parsed.query
        or parsed.fragment
        or parsed.netloc.endswith(":")
    ):
        return None
    return parsed.scheme.lower(), parsed.hostname.lower(), parsed.port


def _parse_host_authority(value: str) -> tuple[str, int | None] | None:
    """Parse an HTTP Host / X-Forwarded-Host authority into ``(hostname, port)``."""
    raw = (value or "").strip()
    if not raw or "://" in raw or any(c in raw for c in '"\'<> \n\r\t/?#@'):
        return None
    if raw.startswith("["):
        close = raw.find("]")
        if close == -1:
            return None
        hostname = raw[1:close]
        if ":" not in hostname:
            return None
        suffix = raw[close + 1:]
        if suffix:
            if not re.fullmatch(r":\d+", suffix):
                return None
            return hostname.lower(), int(suffix[1:])
        return hostname.lower(), None
    if raw.count(":") > 1:
        return None
    if ":" in raw:
        hostname, port = raw.rsplit(":", 1)
        if not hostname or not port.isdigit():
            return None
        return hostname.lower(), int(port)
    return raw.lower(), None


def _origin_matches_authority(
    o_scheme: str,
    o_host: str,
    o_port: int | None,
    authority: tuple[str, int | None],
) -> bool:
    h_host, h_port = authority
    if o_host != h_host:
        return False
    o_eff_port = o_port if o_port is not None else (443 if o_scheme == "https" else 80)
    if h_port is not None:
        return o_eff_port == h_port
    return o_port is None or o_port == (443 if o_scheme == "https" else 80)


def _origin_matches_trusted(
    parsed_origin: tuple[str, str, int | None],
    raw_origin: str,
    request: Request,
) -> None:
    o_scheme, o_host, o_port = parsed_origin
    o_eff_port = o_port if o_port is not None else (443 if o_scheme == "https" else 80)

    headers = getattr(request, "headers", None)
    app_state = getattr(getattr(request, "app", None), "state", None)
    if app_state is not None:
        for entry in (getattr(app_state, "trusted_public_origins", None) or ()):
            if isinstance(entry, tuple) and len(entry) == 3:
                if (o_scheme, o_host, o_eff_port) == (str(entry[0]).lower(), str(entry[1]).lower(), entry[2]):
                    return
            elif isinstance(entry, str):
                pe = _parse_http_origin(entry)
                if pe is not None:
                    pe_port = pe[2] if pe[2] is not None else (443 if pe[0] == "https" else 80)
                    if (o_scheme, o_host, o_eff_port) == (pe[0], pe[1], pe_port):
                        return
        try:
            from hermes_cli.web_server_boundary import is_trusted_local_origin

            if is_trusted_local_origin(raw_origin, app_state):
                return
        except Exception:
            pass

    host_auth = _parse_host_authority(headers.get("host", "") if headers is not None else "")
    if host_auth is not None and _origin_matches_authority(o_scheme, o_host, o_port, host_auth):
        return

    trusted_hosts = getattr(app_state, "trusted_public_hosts", None) if app_state is not None else None
    xf_raw = ((headers.get("x-forwarded-host", "") if headers is not None else "") or "").split(",", 1)[0].strip()
    xf_auth = _parse_host_authority(xf_raw) if xf_raw else None
    if xf_auth is not None and _origin_matches_authority(o_scheme, o_host, o_port, xf_auth):
        if trusted_hosts:
            if xf_auth[0] in trusted_hosts:
                return
        elif getattr(app_state, "bound_host", None) is None:
            return

    # Hosted plugin IPC strips the outer Host header and replaces it with ``plugin-host``.
    req_state = getattr(request, "state", None)
    if (
        getattr(req_state, "hosted_http_authenticated", None) is True
        and host_auth is not None
        and host_auth[0] == "plugin-host"
    ):
        try:
            from hermes_cli.dashboard_auth.prefix import resolve_public_url
            from hermes_cli.web_server_boundary import _LOOPBACK_HOST_VALUES

            if o_host in _LOOPBACK_HOST_VALUES:
                return
            pub_url = resolve_public_url()
            pub_parsed = _parse_http_origin(pub_url) if pub_url else None
            if pub_parsed is not None:
                pub_port = pub_parsed[2] if pub_parsed[2] is not None else (443 if pub_parsed[0] == "https" else 80)
                if (o_scheme, o_host, o_eff_port) == (pub_parsed[0], pub_parsed[1], pub_port):
                    return
        except Exception:
            if o_host in {"localhost", "127.0.0.1", "::1"}:
                return

    raise HTTPException(status_code=403, detail="Origin not allowed")


def _validate_web_origin(request: Request) -> None:
    """Enforce same-origin / trusted-origin policy on authenticated Web / Conduit requests."""
    headers = getattr(request, "headers", None)
    if headers is None:
        return
    sec_fetch_site = str(headers.get("sec-fetch-site", "") or "").strip().lower()
    if sec_fetch_site == "cross-site":
        raise HTTPException(status_code=403, detail="Origin not allowed")
    if "origin" not in headers:
        raw_referer = headers.get("referer")
        if raw_referer is not None:
            try:
                ref_split = urllib.parse.urlsplit(str(raw_referer))
                ref_origin = f"{ref_split.scheme}://{ref_split.netloc}" if ref_split.scheme and ref_split.netloc else ""
            except ValueError:
                ref_origin = ""
            parsed_ref = _parse_http_origin(ref_origin)
            if parsed_ref is None:
                raise HTTPException(status_code=403, detail="Origin not allowed")
            _origin_matches_trusted(parsed_ref, ref_origin, request)
        return
    origin_vals = headers.getlist("origin") if hasattr(headers, "getlist") else [headers["origin"]]
    if len(origin_vals) != 1:
        raise HTTPException(status_code=403, detail="Origin not allowed")
    raw_origin = origin_vals[0]
    parsed_origin = _parse_http_origin(raw_origin)
    if parsed_origin is None:
        raise HTTPException(status_code=403, detail="Origin not allowed")
    _origin_matches_trusted(parsed_origin, raw_origin, request)


def _validate_profile_selectors(request: Request, home: Path, payload: Any = None) -> None:
    getlist = getattr(getattr(request, "query_params", None), "getlist", None)
    selectors = list(getlist("profile")) if callable(getlist) else []
    if isinstance(payload, dict) and "profile" in payload:
        selectors.append(payload["profile"])
    for value in selectors:
        if not isinstance(value, str) or (
            value.strip()
            and value.strip().lower() != "current"
            and not _selector_is_home(value, home)
        ):
            raise HTTPException(status_code=403, detail="profile_scope_mismatch")


def _principal_grant(request: Request | None, *, expected_profile: Path | None = None) -> dict:
    """The verified local native grant on the request, or 401/403."""
    if request is None:
        return {}
    grant = getattr(getattr(request, "state", None), "native_http_principal", None)
    if not isinstance(grant, dict):
        raise HTTPException(status_code=401, detail="Unauthorized")
    profile_id = grant.get("profile_id")
    if not isinstance(profile_id, str) or not profile_id.strip():
        raise HTTPException(status_code=401, detail="Unauthorized")
    purpose = grant.get("purpose")
    if not isinstance(purpose, str):
        raise HTTPException(status_code=401, detail="Unauthorized")
    required = _purpose_capabilities().get(purpose)
    if required is None:
        raise HTTPException(status_code=401, detail="Unauthorized")
    capabilities = grant.get("capabilities")
    if capabilities is not None:
        if not isinstance(capabilities, (set, frozenset)):
            raise HTTPException(status_code=401, detail="Unauthorized")
        if frozenset(capabilities) != required:
            raise HTTPException(status_code=401, detail="Unauthorized")
    scope = grant.get("scope")
    if scope is not None and scope not in _SCOPE_KINDS:
        raise HTTPException(status_code=401, detail="Unauthorized")
    target_home = expected_profile.resolve() if expected_profile is not None else Path(get_hermes_home()).resolve()
    try:
        if Path(profile_id).resolve() != target_home:
            raise HTTPException(status_code=403, detail="profile_scope_mismatch")
    except OSError:
        raise HTTPException(status_code=403, detail="profile_scope_mismatch") from None
    return grant


def _authorize_request(
    request: Request | None,
    payload: Any = None,
    *,
    expected_profile: Path | None = None,
    require_http_owner: bool = True,
) -> dict:
    """Unified auth guard for Electron native tickets AND authenticated Conduit/Dashboard Web sessions."""
    if request is None:
        return {}
    home = expected_profile.resolve() if expected_profile is not None else Path(get_hermes_home()).resolve()
    raw_native = getattr(getattr(request, "state", None), "native_http_principal", None)
    if raw_native is not None:
        headers = getattr(request, "headers", None)
        if headers is not None and "origin" in headers:
            raise HTTPException(status_code=401, detail="Unauthorized")
        grant = _principal_grant(request, expected_profile=home)
        if grant.get("purpose") != "native-http":
            raise HTTPException(status_code=401, detail="Unauthorized")
        if require_http_owner and "http:owner" not in (grant.get("capabilities") or frozenset()):
            required = _purpose_capabilities().get(str(grant.get("purpose")))
            if not required or "http:owner" not in required:
                raise HTTPException(status_code=401, detail="Unauthorized")
        if "instance_id" in grant:
            instance_id = grant.get("instance_id")
            if not isinstance(instance_id, str) or not instance_id.strip():
                raise HTTPException(status_code=401, detail="Unauthorized")
        if "subject" in grant:
            if os.name != "posix" or grant.get("subject") != f"uid:{os.getuid()}":
                raise HTTPException(status_code=403, detail="owner_identity_mismatch")
        _validate_profile_selectors(request, home, payload=payload)
        return grant

    # Branch 2: Dashboard Web / Conduit authenticated session (fail closed if host guard is missing).
    try:
        from hermes_cli.plugin_host_http_auth import admitted_for_sensitive_route
    except ImportError:
        raise HTTPException(status_code=401, detail="Unauthorized") from None
    if not admitted_for_sensitive_route(request):
        raise HTTPException(status_code=401, detail="Unauthorized")
    _validate_web_origin(request)
    _validate_profile_selectors(request, home, payload=payload)
    return {}


def require_principal(request: Request | None, *, expected_profile: Path | None = None):
    """Unified principal guard across Electron native tickets and Web/Conduit sessions."""
    return _authorize_request(request, expected_profile=expected_profile)


def require_session_principal(request: Request | None):
    """Session-scoped read guard (same unified auth + profile selector enforcement)."""
    return _authorize_request(request, require_http_owner=True)


def _selector_is_home(value: str, home: Path) -> bool:
    """Whether a ``?profile=`` selector names *home* — a profile name as the host resolves it,
    or an absolute path. Unknown/unresolvable selectors answer False (fail closed)."""
    raw = value.strip()
    if Path(raw).expanduser().is_absolute():
        try:
            return Path(raw).expanduser().resolve() == home
        except OSError:  # pragma: no cover
            return False
    try:
        from hermes_cli.web_server_profiles import _resolve_profile_dir

        return Path(_resolve_profile_dir(raw)).resolve() == home
    except (HTTPException, OSError):
        return False


def _profile() -> str:
    return str(get_hermes_home())


def _require_account_owner(request: Request | None, payload=None) -> None:
    """Require an authenticated owner principal (Electron native ticket or Conduit/Web session)."""
    _authorize_request(request, payload=payload, require_http_owner=True)


# --- cache -------------------------------------------------------------------

def _key(profile: str, account: str | None) -> tuple[str, str]:
    return profile, account or "system"


def _disk_cache_path(profile: str) -> Path:
    return Path(profile) / "cache" / "agy-quota-cache.json"


@contextlib.contextmanager
def _locked_disk_cache(profile: str, *, create: bool = True):
    lock_path = _disk_cache_path(profile).with_name(".agy-quota-cache.lock")
    with _disk_cache_lock:
        if not create and not lock_path.parent.exists():
            yield
            return
        lock_path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            try:
                yield
            finally:
                with contextlib.suppress(OSError):
                    fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)


def _system_auth_fingerprint() -> str:
    """Stat fingerprint of the external system CLI's auth files so external sign-in changes invalidate cache."""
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


def _parse_reset_ts(raw) -> float | None:
    if raw is None or raw == "":
        return None
    if isinstance(raw, (int, float)):
        val = float(raw)
        return val / 1000.0 if val > 1e12 else val
    if isinstance(raw, str):
        s = raw.strip()
        if not s:
            return None
        try:
            dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return dt.timestamp()
        except ValueError:
            return None
    return None


def _snapshot_crossed_reset(groups, now_ts: float | None = None) -> bool:
    """True when any non-full window in *groups* has a ``reset_at`` at or before *now_ts*."""
    if not isinstance(groups, list) or not groups:
        return True
    ref = time.time() if now_ts is None else float(now_ts)
    for group in groups:
        if not isinstance(group, dict):
            continue
        for w in group.get("windows") or ():
            if not isinstance(w, dict) or w.get('disabled') is True:
                continue
            rem = w.get("remaining")
            if isinstance(rem, (int, float)) and float(rem) >= 1.0:
                continue
            rts = _parse_reset_ts(w.get("reset_at"))
            if rts is not None and rts <= ref:
                return True
    return False


def _read_disk_snapshot(profile: str, account_key: str) -> dict | None:
    """Best-effort read of the last good quota snapshot for cold-boot display."""
    path = _disk_cache_path(profile)
    try:
        with _locked_disk_cache(profile, create=False):
            if not path.is_file():
                return None
            raw = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            return None
        entry = raw.get(account_key)
        if not isinstance(entry, dict):
            return None
        groups = entry.get("groups")
        checked_at = entry.get("checked_at")
        if not isinstance(groups, list) or not groups:
            return None
        if not isinstance(checked_at, (int, float)) or (time.time() - float(checked_at)) > DISK_CACHE_MAX_AGE_S:
            return None
        if account_key == "system":
            if entry.get("auth_fp") != _system_auth_fingerprint():
                return None
            # Never treat an unverified disk snapshot as a fresh system 'ok' or reuse old email.
            return {
                "status": "stale",
                "groups": groups,
                "checked_at": int(checked_at),
                "email": None,
            }
        return {
            "status": "ok" if (time.time() - float(checked_at)) < TTL else "stale",
            "groups": groups,
            "checked_at": int(checked_at),
        }
    except Exception:
        return None


def _write_disk_snapshot(profile: str, account_key: str, data: dict, *, generation: int = 0) -> None:
    """Persist a successful quota reading under ``<profile>/cache/`` (never touches agy-accounts)."""
    if data.get("status") != "ok" or not data.get("groups"):
        return
    path = _disk_cache_path(profile)
    try:
        with _locked_disk_cache(profile, create=True):
            existing: dict = {}
            if path.is_file():
                try:
                    loaded = json.loads(path.read_text(encoding="utf-8"))
                    if isinstance(loaded, dict):
                        existing = loaded
                except Exception:
                    existing = {}
            prev = existing.get(account_key)
            checked_at = int(data.get("checked_at") or time.time())
            if isinstance(prev, dict):
                prev_checked = prev.get("checked_at")
                prev_gen = prev.get("generation")
                if isinstance(prev_checked, (int, float)) and int(prev_checked) > checked_at:
                    return
                if (
                    isinstance(prev_checked, (int, float))
                    and int(prev_checked) == checked_at
                    and isinstance(prev_gen, int)
                    and prev_gen > generation
                ):
                    return
            record: dict = {
                "groups": data["groups"],
                "checked_at": checked_at,
                "generation": generation,
            }
            if account_key == "system":
                record["auth_fp"] = _system_auth_fingerprint()
            existing[account_key] = record
            tmp = path.with_name(f".{path.name}.{os.getpid()}.{threading.get_ident()}.tmp")
            payload = json.dumps(existing, ensure_ascii=False)
            fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            try:
                with os.fdopen(fd, "w", encoding="utf-8") as fh:
                    fh.write(payload)
                    fh.flush()
                    os.fsync(fh.fileno())
            except BaseException:
                with contextlib.suppress(OSError):
                    tmp.unlink()
                raise
            os.replace(tmp, path)
    except Exception:
        pass


def _store_cache(key: tuple[str, str], data: dict, *, expected_generation: int | None = None) -> int:
    with _state_lock:
        current_gen = _generations.get(key, 0)
        if expected_generation is not None and current_gen != expected_generation:
            return _versions.get(key, 0)
        version = _versions.get(key, 0) + 1
        _versions[key] = version
        if key[1] != "system":
            _cache[key] = (_now() + TTL, version, data)
        elif data.get("status") == "ok":
            _system_recent[key[0]] = (_now() + SYSTEM_RECENT_TTL, version, dict(data))
    _write_disk_snapshot(key[0], key[1], data, generation=current_gen)
    return version


def _probe(profile: str, account: str | None, *, expected_generation: int | None = None) -> dict:
    """Read one route's quota and cache it, failures included. Never raises."""
    key = _key(profile, account)
    email = None
    with _slots:
        try:
            if account is None:
                fetched = _fetch()
                groups, email = fetched if isinstance(fetched, tuple) else (fetched, None)
            else:
                groups = _load("account_runtime", _PLUGIN_DIR).read_quota(account, get_store(profile))
            data = {'status': 'ok', 'groups': groups}
            if account is None:
                data['email'] = email
        except Exception:
            # An empty/error result is not zero quota; never pass it off as the old sample.
            # Broad on purpose: the probe thread must always settle its Future.
            data = {'status': 'unavailable', 'groups': []}
            if account is None:
                data['email'] = None
    data['checked_at'] = int(time.time())
    if account is None and data.get('status') == 'ok' and data.get('email'):
        try:
            st = get_store(profile)
            record_fn = getattr(st, 'record_system_email', None)
            if callable(record_fn):
                record_fn(data.get('email'), pin=False)
        except Exception:
            pass
    version = _store_cache(key, data, expected_generation=expected_generation)
    return dict(data, version=version) if account is None else data


def _start_probe(profile: str, account: str | None) -> Future:
    """Managed routes share cached value or in-flight read; system route shares ONLY in-flight."""
    key = _key(profile, account)
    with _state_lock:
        pending = _inflight.get(key)
        if pending is not None:
            return pending
        pending = Future()
        if account is not None:
            entry = _cache.get(key)
            if entry is not None and _now() < entry[0]:
                pending.set_result(entry[2])
                return pending
        probe_gen = _generations.get(key, 0)
        _inflight[key] = pending

    def run():
        try:
            data = _probe(profile, account, expected_generation=probe_gen)
        except Exception as exc:
            with _state_lock:
                if _inflight.get(key) is pending:
                    _inflight.pop(key, None)
            pending.set_exception(exc)
        else:
            with _state_lock:
                if _inflight.get(key) is pending:
                    _inflight.pop(key, None)
            pending.set_result(data)

    threading.Thread(target=copy_context().run, args=(run,), daemon=True, name='agy-quota-probe').start()
    return pending


def _refresh(profile: str, account: str | None) -> dict:
    return _start_probe(profile, account).result()


def _owner_rows(store):
    # Reuse the older store's guarded, non-creating connection without patching its API.
    conn = store._connect(create=False)
    if conn is None:
        return []
    try:
        return [dict(row) for row in conn.execute('SELECT id, label, identity FROM accounts ORDER BY created_at, id')]
    finally:
        conn.close()


def _account(store, account_id: str | None, *, system_email=None) -> dict:
    if account_id is None:
        info = {'id': 'system', 'label': SYSTEM_LABEL}
        if system_email:
            info['email'] = system_email
        return info
    try:
        row = next((a for a in _owner_rows(store) if a['id'] == account_id), {})
    except Exception:  # a cosmetic read must not invalidate a successful switch
        row = {}
    info = {'id': account_id, 'label': row.get('label') or account_id[:8]}
    email = _email(row.get('identity'))
    if email:
        info['email'] = email
    return info


def _private_response(response: Response) -> None:
    response.headers['Cache-Control'] = 'private, no-store'


def _system_result(pending: Future, timeout: float) -> dict:
    try:
        return pending.result(timeout=max(0.0, timeout))
    except FutureTimeout:
        return {'status': 'pending', 'groups': [], 'version': 0, 'email': None}


# --- conversation binding ----------------------------------------------------

#: A stored session id is only ever interpolated as a bound parameter, but a shape guard keeps
#: an obviously wrong path or uuid-ish string out of the sqlite call.
SESSION_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")


def _session_state(profile: str, session_id: str) -> tuple[dict, bool, bool]:
    """``(agy state, row_exists, readable)`` for ONE session row of this profile.

    Read-only and single-row: the profile home decides the database, so another profile's (or
    user's) sessions are never enumerated. A missing/locked/unreadable database or corrupt
    ``model_config`` answers ``readable=False`` rather than being mistaken for "unbound".
    """
    db = Path(profile) / "state.db"
    if not db.is_file():
        return {}, False, False
    try:
        conn = sqlite3.connect(f"{db.resolve().as_uri()}?mode=ro", uri=True, timeout=2.0)
        try:
            row = conn.execute("SELECT model_config FROM sessions WHERE id = ?", (session_id,)).fetchone()
        finally:
            conn.close()
    except (sqlite3.Error, OSError):
        return {}, False, False
    if row is None:
        return {}, False, True
    raw_config = row[0]
    if raw_config is None or (isinstance(raw_config, str) and not raw_config.strip()):
        return {}, True, True
    try:
        config = json.loads(raw_config) if isinstance(raw_config, (str, bytes, bytearray)) else raw_config
    except (TypeError, ValueError):
        return {}, True, False
    if not isinstance(config, dict):
        return {}, True, False
    state = config.get("agy_acp_session")
    if state is not None and not isinstance(state, dict):
        return {}, True, False
    return (dict(state) if isinstance(state, dict) else {}), True, True


def _state_account(state: dict) -> str | None:
    """The account a persisted agy handle really runs on, or None when it is not bound.

    ``account_runtime.session_route`` only honours ``account_id`` once both the CLI handle and
    that field exist; a row carrying just an account id (or another provider's state) is not a
    binding and must not be shown as one. Historical handles without the field are ``system``.
    """
    if state.get("provider") != "agy-acp" or not state.get("session_id"):
        return None
    account = state.get("account_id") or "system"
    if account == "system":
        return account
    return account if isinstance(account, str) and account_store().ID_RE.fullmatch(account) else None


def _invalidate_catalog() -> None:
    """Drop the account-dependent model listing (memo + host disk row); no upstream contact."""
    try:
        _load("catalog", _PLUGIN_DIR).invalidate()
    except Exception:  # pragma: no cover - catalog is best effort
        pass
    try:
        from hermes_cli.models import clear_provider_models_cache

        clear_provider_models_cache("agy-acp")
    except Exception:  # pragma: no cover - host cache is best effort
        pass


# --- routes ------------------------------------------------------------------

def _accounts_usage_bundle(profile: str, store, quota_snapshots: dict | None = None) -> dict:
    try:
        mod = _load("account_usage", _PLUGIN_DIR)
        return mod.collect_accounts_usage(profile, store=store, quota_snapshots=quota_snapshots)
    except Exception:
        return {'by_account': {}, 'pricing': {'status': 'unavailable', 'fx_cny': 6.7}, 'fx_cny': 6.7}


def _empty_account_usage(bundle: dict, quota_snapshot: dict | None = None) -> dict:
    try:
        mod = _load("account_usage", _PLUGIN_DIR)
        return mod.empty_usage(float(bundle.get('fx_cny') or 6.7), quota_snapshot=quota_snapshot)
    except Exception:
        zero = {
            'requests': 0, 'sessions': 0, 'input_tokens': 0, 'cache_read_tokens': 0,
            'cache_write_tokens': 0, 'output_tokens': 0, 'total_tokens': 0,
            'cost_usd': 0.0, 'cost_cny': 0.0, 'cache_saved_usd': 0.0,
            'cache_hit_pct': None, 'unpriced_requests': 0, 'models': [],
        }
        cycle_zero = dict(zero, cycle_start_ms=None, cycle_reset_ms=None, cycle_status='fallback', cycle_approximate=False)
        return {'all': zero, 'today': dict(zero), 'week': dict(zero), 'cycle': cycle_zero, 'models': []}


_EMPTY_RELAY_SUMMARY = {
    'relay_online': False,
    'latest_seq': 0,
    'latest_cache_hit_ratio': None,
    'recent_breaker_count': 0,
    'recent_429_count': 0,
    'recent_403_count': 0,
    'recent_error_count': 0,
    'events_cached': 0,
}


def _cloud_code_url() -> str:
    cc_url = ''
    try:
        rt = _load('acp_client', _PLUGIN_DIR).runtime_settings()
        if isinstance(rt, dict):
            cc_url = str(rt.get('cloud_code_url') or '').strip()
    except Exception:
        cc_url = ''
    if not cc_url:
        cc_url = str(
            os.environ.get('HERMES_AGY_CLOUD_CODE_URL')
            or os.environ.get('CLOUD_CODE_URL')
            or ''
        ).strip()
    return cc_url


def _relay_summary() -> dict:
    try:
        mod = _load('relay_telemetry', _PLUGIN_DIR)
        res = mod.recent_summary(_cloud_code_url())
        if isinstance(res, dict):
            return {**_EMPTY_RELAY_SUMMARY, **res}
    except Exception:
        pass
    return dict(_EMPTY_RELAY_SUMMARY)


def _account_health(
    store,
    aid: str,
    *,
    health_map: dict | None = None,
    meta_map: dict | None = None,
) -> dict:
    managed_only = bool(getattr(store, 'managed_only', False))
    default_enabled = (not managed_only) if aid == 'system' else True
    raw = dict(health_map.get(aid) or {}) if isinstance(health_map, dict) else {}
    if not raw:
        get_h = getattr(store, 'get_health', None)
        if callable(get_h):
            try:
                got = get_h(aid)
                if isinstance(got, dict):
                    raw = dict(got)
            except Exception:
                raw = {}
    meta = meta_map.get(aid) if isinstance(meta_map, dict) and isinstance(meta_map.get(aid), dict) else {}
    enabled = bool(meta['enabled']) if 'enabled' in meta else bool(raw.get('enabled', default_enabled))
    needs_verification = bool(raw.get('needs_verification', False))
    cd_rem_raw = raw.get('cooldown_remaining_s', 0.0)
    try:
        cd_rem = float(cd_rem_raw or 0.0)
    except (TypeError, ValueError):
        cd_rem = 0.0
    available = (
        bool(raw['available'])
        if 'available' in raw
        else bool(enabled and not needs_verification and cd_rem <= 0.0)
    )
    return {
        'available': available,
        'enabled': enabled,
        'needs_verification': needs_verification,
        'verification_at': raw.get('verification_at'),
        'cooldown_until': raw.get('cooldown_until'),
        'cooldown_remaining_s': cd_rem,
        'cooldown_reason': raw.get('cooldown_reason'),
        'consecutive_errors': int(raw.get('consecutive_errors') or 0),
        'families': raw.get('families') if isinstance(raw.get('families'), dict) else {},
        'priority': int(meta.get('priority') or 0),
        'has_proxy': bool(meta.get('has_proxy', False)),
    }


_EXACT_VALIDATION_TOKEN_RE = re.compile(r'(?<![A-Za-z0-9_])VALIDATION_REQUIRED(?![A-Za-z0-9_])')


def _recheck_error_reason(exc: Exception) -> str:
    probe_reason = getattr(exc, 'probe_reason', None)
    if probe_reason == 'VALIDATION_REQUIRED':
        return 'VALIDATION_REQUIRED'
    msg = str(exc or '')
    if _EXACT_VALIDATION_TOKEN_RE.search(msg):
        return 'VALIDATION_REQUIRED'
    if probe_reason in ('PROBE_TIMEOUT', 'UNAUTHENTICATED', 'RATE_LIMITED', 'QUOTA_EXHAUSTED', 'PROBE_UNAVAILABLE'):
        return str(probe_reason)
    low = msg.lower()
    if isinstance(exc, TimeoutError) or 'timed out' in low or 'timeout' in low:
        return 'PROBE_TIMEOUT'
    try:
        classified = _load('failover', _PLUGIN_DIR).classify_failure(error_text=msg)
        cat = classified.get('category')
        if cat == 'auth':
            return 'UNAUTHENTICATED'
        if cat == 'rate_limited':
            return 'RATE_LIMITED'
        if cat == 'quota_exhausted':
            return 'QUOTA_EXHAUSTED'
    except Exception:
        pass
    if any(tok in low for tok in ('unauthenticated', 'unauthorized', 'invalid_grant', '401')):
        return 'UNAUTHENTICATED'
    return 'PROBE_UNAVAILABLE'


@router.get('/quota/focus', dependencies=[Depends(_private_response)])
def quota_focus(request: Request = None, model: str = '', session_id: str = ''):
    """Project a model from the bound (or new-chat default) account's existing receipt.

    No probe, account selection, catalog refresh, or usage ledger read is performed here.
    The account and model echo let the client reject late reads even after a handoff.
    """
    _require_account_owner(request)
    profile = _profile()
    sid = session_id.strip()
    model = model.strip()
    if (sid and not SESSION_ID_RE.fullmatch(sid)) or len(model) > 256:
        raise HTTPException(status_code=400, detail='invalid quota focus')
    resolve = _load('quota_windows', _PLUGIN_DIR).resolve_focus
    payload = {'model': model or None, 'session_id': sid or None, 'account_id': None,
               'status': 'unknown', 'focus': resolve([], model)}
    state = {}
    if sid:
        state, exists, readable = _session_state(profile, sid)
        if not exists or not readable:
            return payload
    account = _state_account(state)
    if account is None and state.get('provider') == 'agy-acp' and state.get('session_id'):
        return payload  # Invalid binding is not an unbound chat.
    store = get_store(profile)
    revision = None
    try:
        if account is None:
            selected, revision = store.active()
            account = selected or 'system'
        if account == 'system' and (store.managed_only or store.system_drift().get('drifted')):
            return payload
        home = store.account_home(account) if account != 'system' else None
    except (sqlite3.Error, OSError, ValueError, RuntimeError):
        return payload
    mod = _load('quota_usage', _PLUGIN_DIR)
    focus = mod.cached_model_focus(profile, account, home, model, revision=revision)
    return dict(payload, account_id=account, status='ok', focus=focus)


@router.get('/quota', dependencies=[Depends(_private_response)])
def quota(request: Request = None, cached: bool = False):
    """The active route and its quota. Never switches the route.

    When ``cached=1``, serves valid in-memory or disk-persisted snapshots without spawning
    ``agy -p /usage`` as long as no non-full quota window has crossed its ``reset_at`` time.
    In a launcher-isolated (``managed-only``) profile with nothing selected there is no
    fallback login: the answer is an empty ``unavailable`` and no system probe runs.
    """
    _require_account_owner(request)
    profile = _profile()
    store = get_store(profile)
    try:
        account, revision = store.active()
        managed_only = store.managed_only
    except (sqlite3.OperationalError, OSError, ValueError):
        raise HTTPException(status_code=503, detail="account store unavailable") from None
    if account is None and managed_only:
        return {
            'status': 'unavailable',
            'groups': [],
            'active_id': None,
            'account_id': None,
            'account': None,
            'label': UNSELECTED_LABEL,
            'system': False,
            'managed_only': True,
            'revision': revision,
            'root': str(store.root),
            'relay': _relay_summary(),
        }
    key = _key(profile, account)
    with _state_lock:
        mem_entry = _cache.get(key)
        sys_recent = _system_recent.get(profile) if account is None else None
    disk_snap = None
    if mem_entry is None or _now() >= mem_entry[0]:
        disk_snap = _read_disk_snapshot(profile, key[1])
    served_from_cache = False
    payload: dict = {}
    email = None
    if cached:
        now_wall = time.time()
        if account is None:
            if (
                sys_recent is not None
                and sys_recent[2].get('status') == 'ok'
                and not _snapshot_crossed_reset(sys_recent[2].get('groups'), now_wall)
            ):
                payload = dict(sys_recent[2])
                payload['cached_snapshot'] = True
                email = payload.pop('email', None)
                payload.pop('version', None)
                served_from_cache = True
            elif disk_snap is not None and not _snapshot_crossed_reset(disk_snap.get('groups'), now_wall):
                payload = dict(disk_snap, status='ok', cached_snapshot=True)
                email = payload.pop('email', None)
                served_from_cache = True
        else:
            if (
                mem_entry is not None
                and mem_entry[2].get('status') == 'ok'
                and not _snapshot_crossed_reset(mem_entry[2].get('groups'), now_wall)
            ):
                payload = dict(mem_entry[2], cached_snapshot=True)
                served_from_cache = True
            elif disk_snap is not None and not _snapshot_crossed_reset(disk_snap.get('groups'), now_wall):
                payload = dict(disk_snap, status='ok', cached_snapshot=True)
                served_from_cache = True
    if not served_from_cache:
        if account is None:
            pending = _start_probe(profile, None)
            payload = dict(_system_result(pending, SYSTEM_WAIT_S))
            if payload.get('status') == 'pending' and disk_snap is not None:
                payload = dict(disk_snap)
            email = payload.pop('email', None)
            payload.pop('version', None)
        else:
            pending = _start_probe(profile, account)
            if disk_snap is not None and not pending.done() and not _snapshot_crossed_reset(disk_snap.get('groups')):
                payload, email = dict(disk_snap), None
            else:
                try:
                    payload, email = dict(pending.result(timeout=ACCOUNTS_WAIT_S)), None
                except FutureTimeout:
                    payload, email = (dict(disk_snap), None) if disk_snap is not None else ({'status': 'pending', 'groups': []}, None)
    account_info = _account(store, account, system_email=email)
    aid = account or 'system'
    quota_snap = {'groups': payload.get('groups') or [], 'checked_at': payload.get('checked_at')}
    usage_bundle = _accounts_usage_bundle(profile, store, quota_snapshots={aid: quota_snap})
    try:
        tiers = _load("subagent_watch", _PLUGIN_DIR).get_account_tiers(profile)
    except Exception:
        tiers = {}
    try:
        account_count = len(_owner_rows(store)) + (0 if managed_only else 1)
    except Exception:
        account_count = 1
    tier_val = tiers.get(aid, '')
    if isinstance(account_info, dict):
        account_info = dict(account_info, tier=tier_val, health=_account_health(store, aid))
    sys_drift = {'drifted': False, 'pinned_email': None, 'actual_email': email}
    if account is None and not managed_only:
        drift_fn = getattr(store, 'system_drift', None)
        if callable(drift_fn):
            try:
                sys_drift = drift_fn(actual_email=email)
            except Exception:
                pass
        if not email and sys_drift.get('actual_email'):
            email = sys_drift['actual_email']
            account_info = _account(store, account, system_email=email)
            if isinstance(account_info, dict):
                account_info = dict(account_info, tier=tier_val, health=_account_health(store, aid))
    payload.update({
        'active_id': aid,
        'account_id': aid,
        'account': account_info,
        'label': account_info['label'],
        'tier': tier_val,
        'account_count': account_count,
        'system': account is None,
        'system_drifted': bool(sys_drift.get('drifted')),
        'system_pinned_email': sys_drift.get('pinned_email'),
        'system_actual_email': sys_drift.get('actual_email'),
        'managed_only': managed_only,
        'revision': revision,
        'root': str(store.root),
        'usage': usage_bundle['by_account'].get(aid) or _empty_account_usage(usage_bundle, quota_snapshot=quota_snap),
        'pricing': usage_bundle.get('pricing'),
        'relay': _relay_summary(),
        'server_now_ms': int(time.time() * 1000),
    })
    return payload


@router.get('/accounts', dependencies=[Depends(_private_response)])
def accounts(request: Request = None, cached: bool = False):
    """Roster with per-account quota status/version rows; login availability for the UI.

    Nothing here switches the route. When ``cached=1``, valid memory/disk snapshots whose
    windows have not crossed ``reset_at`` are served directly without spawning CLI probes.
    Missing rows are started in the background and reported as ``pending`` after
    :data:`ACCOUNTS_WAIT_S`, so the list stays responsive as it grows.
    """
    _require_account_owner(request)
    profile = _profile()
    store = get_store(profile)
    if LOGIN_ROUTES:
        try:
            settled = _load("login", _PLUGIN_DIR).settle_completed(store)
            for item in settled or ():
                if isinstance(item, dict) and item.get('status') == 'verified':
                    aid_settled = item.get('account_id') or item.get('id')
                    if isinstance(aid_settled, str) and aid_settled:
                        skey = _key(profile, aid_settled)
                        with _state_lock:
                            _generations[skey] = _generations.get(skey, 0) + 1
                            _cache.pop(skey, None)
                            _inflight.pop(skey, None)
        except Exception:
            pass
    try:
        active, revision = store.active()
        registered = _owner_rows(store)
        managed_only = store.managed_only
    except Exception:
        raise HTTPException(status_code=503, detail="account store unavailable") from None
    try:
        available, note = (_load("login", _PLUGIN_DIR).status_support(store) if LOGIN_ROUTES
                           else (False, "登录接口未就绪"))
    except Exception:
        available, note = False, ''

    started = _now()
    now_wall = time.time()
    system_recent_data = None
    if not managed_only:
        with _state_lock:
            rec = _system_recent.get(profile)
            if rec is not None and (
                _now() < rec[0]
                or (cached and rec[2].get('status') == 'ok' and not _snapshot_crossed_reset(rec[2].get('groups'), now_wall))
            ):
                system_recent_data = dict(rec[2], version=rec[1])
        if cached and system_recent_data is None:
            sys_disk_cached = _read_disk_snapshot(profile, 'system')
            if sys_disk_cached is not None and not _snapshot_crossed_reset(sys_disk_cached.get('groups'), now_wall):
                system_recent_data = dict(sys_disk_cached, status='ok', version=0, cached_snapshot=True)
    system = None if (managed_only or system_recent_data is not None) else _start_probe(profile, None)
    deadline = started + ACCOUNTS_WAIT_S
    rows = []
    for account in registered:
        account_id = account['id']
        key = _key(profile, account_id)
        with _state_lock:
            entry = _cache.get(key)
        if entry is not None and _now() < entry[0]:
            _, version, data = entry
        elif cached and entry is not None and entry[2].get('status') == 'ok' and not _snapshot_crossed_reset(entry[2].get('groups'), now_wall):
            version, data = entry[1], dict(entry[2], status='ok', cached_snapshot=True)
        elif entry is not None:
            _start_probe(profile, account_id)
            version, data = entry[1], dict(entry[2], status='stale')
        else:
            disk_snap = _read_disk_snapshot(profile, account_id)
            if cached and disk_snap is not None and not _snapshot_crossed_reset(disk_snap.get('groups'), now_wall):
                version, data = 0, dict(disk_snap, status='ok', cached_snapshot=True)
            else:
                pending = _start_probe(profile, account_id)
                if disk_snap is not None and not pending.done():
                    version, data = 0, dict(disk_snap, status='stale')
                else:
                    try:
                        pending.result(timeout=max(0.0, deadline - _now()))
                    except FutureTimeout:
                        pass
                    with _state_lock:
                        entry = _cache.get(key)
                    if entry is None:
                        version, data = (0, dict(disk_snap, status='stale')) if disk_snap is not None else (0, {'status': 'pending', 'groups': []})
                    else:
                        _, version, data = entry
        rows.append({
            'id': account_id,
            'label': account['label'],
            'email': _email(account.get('identity')),
            'system': False,
            'active': account_id == active,
            'status': data.get('status', 'unavailable'),
            'version': version,
            'checked_at': data.get('checked_at'),
            'groups': data.get('groups', []),
        })
    if system_recent_data is not None or system is not None:
        if system_recent_data is not None:
            data = system_recent_data
        else:
            sys_disk = _read_disk_snapshot(profile, 'system')
            data = _system_result(system, deadline - _now())
            if data.get('status') == 'pending' and sys_disk is not None:
                data = dict(sys_disk, status='stale', version=0)
        sys_drift = {'drifted': False, 'pinned_email': None, 'actual_email': data.get('email')}
        drift_fn = getattr(store, 'system_drift', None)
        if callable(drift_fn):
            try:
                sys_drift = drift_fn(actual_email=data.get('email'))
            except Exception:
                pass
        display_email = data.get('email') or sys_drift.get('actual_email')
        rows.insert(0, {
            **_account(store, None, system_email=display_email),
            'email': display_email,
            'system': True,
            'system_drifted': bool(sys_drift.get('drifted')),
            'system_pinned_email': sys_drift.get('pinned_email'),
            'system_actual_email': sys_drift.get('actual_email'),
            'active': active is None,
            'status': data.get('status', 'unavailable'),
            'version': data.get('version', 0),
            'checked_at': data.get('checked_at'),
            'groups': data.get('groups', []),
        })
    quota_snapshots = {
        row['id']: {'groups': row.get('groups') or [], 'checked_at': row.get('checked_at')}
        for row in rows
        if row.get('id')
    }
    usage_bundle = _accounts_usage_bundle(profile, store, quota_snapshots=quota_snapshots)
    by_account = usage_bundle.get('by_account') or {}
    for row in rows:
        rid = row.get('id')
        row['usage'] = by_account.get(rid) or _empty_account_usage(usage_bundle, quota_snapshot=quota_snapshots.get(rid))
    try:
        sw_mod = _load("subagent_watch", _PLUGIN_DIR)
        subagent_mode = sw_mod.get_subagent_mode(profile)
        account_tiers = sw_mod.get_account_tiers(profile)
    except Exception:
        subagent_mode = 'acp'
        account_tiers = {}
    try:
        all_h = store.all_health() if callable(getattr(store, 'all_health', None)) else {}
    except Exception:
        all_h = {}
    try:
        meta_list = store.accounts_meta() if callable(getattr(store, 'accounts_meta', None)) else []
        meta_map = {m['id']: m for m in meta_list if isinstance(m, dict) and m.get('id')}
    except Exception:
        meta_map = {}
    for row in rows:
        rid = row.get('id') or 'system'
        row['tier'] = account_tiers.get(row.get('id') or '', '')
        row['health'] = _account_health(store, rid, health_map=all_h, meta_map=meta_map)
    return {
        'status': 'ok',
        'revision': revision,
        'active_id': active or (None if managed_only else 'system'),
        'accounts': rows,
        'managed_only': managed_only,
        'login_available': bool(available),
        'login_note': note,
        'root': str(store.root),
        'pricing': usage_bundle.get('pricing'),
        'subagent_mode': subagent_mode,
        'account_tiers': account_tiers,
        'relay': _relay_summary(),
        'server_now_ms': int(time.time() * 1000),
    }


def _session_context_row(profile: str, session_id: str) -> tuple[str, dict, dict, bool, bool]:
    """``(model, agy_state, agy_usage, row_exists, readable)`` for ONE session row of this profile."""
    db = Path(profile) / "state.db"
    if not db.is_file():
        return "", {}, {}, False, False
    try:
        conn = sqlite3.connect(f"{db.resolve().as_uri()}?mode=ro", uri=True, timeout=2.0)
        try:
            row = conn.execute("SELECT model, model_config FROM sessions WHERE id = ?", (session_id,)).fetchone()
        finally:
            conn.close()
    except (sqlite3.Error, OSError):
        return "", {}, {}, False, False
    if row is None:
        return "", {}, {}, False, True
    model = str(row[0] or "")
    raw_config = row[1]
    if raw_config is None or (isinstance(raw_config, str) and not raw_config.strip()):
        return model, {}, {}, True, True
    try:
        config = json.loads(raw_config) if isinstance(raw_config, (str, bytes, bytearray)) else raw_config
    except (TypeError, ValueError):
        return model, {}, {}, True, False
    if not isinstance(config, dict):
        return model, {}, {}, True, False
    state = config.get("agy_acp_session")
    usage = config.get("agy_acp_usage")
    if (state is not None and not isinstance(state, dict)) or (usage is not None and not isinstance(usage, dict)):
        return model, {}, {}, True, False
    return (
        model,
        dict(state) if isinstance(state, dict) else {},
        dict(usage) if isinstance(usage, dict) else {},
        True,
        True,
    )


@router.get('/context', dependencies=[Depends(_private_response)])
def session_context(request: Request = None, session_id: str = ''):
    """Context occupancy + 4-category breakdown for a stored AGY conversation (read-only; no Hermes.app rebuild needed)."""
    require_session_principal(request)
    sid = (session_id or '').strip()
    if not SESSION_ID_RE.fullmatch(sid):
        raise HTTPException(status_code=400, detail="session_id must be a stored session id")
    profile = _profile()
    model, state, usage, exists, readable = _session_context_row(profile, sid)
    if not readable:
        return {'status': 'unavailable', 'known': False, 'exists': exists, 'session_id': sid, 'categories': []}
    agy_sid = state.get('session_id') if state.get('provider') == 'agy-acp' else None
    account = _state_account(state)
    managed_home = None
    if account and account != 'system':
        try:
            managed_home = get_store(profile).account_home(account)
        except Exception:
            managed_home = None
    native_usage = _load("native_usage", _PLUGIN_DIR)
    breakdown = native_usage.build_agy_context_breakdown(
        agy_sid,
        used=usage.get('used'),
        size=usage.get('size'),
        model=model,
        managed_home=managed_home,
    )
    return {
        'status': 'ok',
        'known': True,
        'exists': exists,
        'session_id': sid,
        'bound': bool(agy_sid),
        **breakdown,
    }


@router.get('/accounts/session', dependencies=[Depends(_private_response)])
def session_account(request: Request = None, session_id: str = ''):
    """Which account the named conversation is bound to. Read-only; never switches.

    ``bound`` answers whether a later turn of THIS session can actually honour an account
    (persisted agy handle + recorded account). ``known`` says whether the row could be read at
    all, so a caller can distinguish "no agy session yet" from "could not look". The label is
    only resolved in this profile's roster; a removed account answers ``missing`` and no label,
    never a stale replacement.
    """
    require_session_principal(request)
    sid = (session_id or '').strip()
    if not SESSION_ID_RE.fullmatch(sid):
        raise HTTPException(status_code=400, detail="session_id must be a stored session id")
    profile = _profile()
    state, exists, readable = _session_state(profile, sid)
    payload = {
        'status': 'ok' if readable else 'unavailable',
        'known': readable,
        'session_id': sid,
        'exists': exists,
        'bound': False,
        'account_id': None,
        'label': None,
        'missing': False,
        'server_now_ms': int(time.time() * 1000),
    }
    if not readable:
        return payload
    account = _state_account(state)
    if account is None:
        return payload
    store = get_store(profile)
    payload.update({'bound': True, 'account_id': account})
    payload['label'] = SYSTEM_LABEL if account == 'system' else store.label(account)
    payload['missing'] = account != 'system' and payload['label'] is None
    agy_sid = state.get('session_id') if isinstance(state, dict) else None
    if agy_sid:
        managed_home = None
        if account != 'system':
            try:
                managed_home = store.account_home(account)
            except Exception:
                managed_home = None
        try:
            usage_mod = _load("account_usage", _PLUGIN_DIR)
            heat = usage_mod.session_cache_heat(str(agy_sid), managed_home)
            if heat:
                payload['cache_heat'] = heat
            audit_fn = getattr(usage_mod, 'session_audit_health', None)
            if callable(audit_fn):
                audit = audit_fn(
                    str(agy_sid),
                    managed_home,
                    last_prompt_tokens=heat.get('last_prompt_tokens') if isinstance(heat, dict) else None,
                )
                if audit:
                    payload['audit_health'] = audit
        except Exception:
            pass
    return payload


@router.get('/catalog', dependencies=[Depends(_private_response)])
def catalog(request: Request, session_id: str | None = None, refresh: bool = False):
    """Scoped model catalog for the active route or a verified stored conversation.

    Returns ``{models: [{id, label}], scope, note}``. Reads at most once per cache TTL for each
    ``binary:account:home`` key, gets ``(account, home)`` in one ``_route`` / ``route_for_turn``
    call, and never falls back to the default account when the binding is missing or unreadable.
    """
    require_session_principal(request)
    profile = _profile()
    catalog_mod = _load("catalog", _PLUGIN_DIR)
    if session_id is not None and session_id != "":
        sid = session_id.strip()
        if not SESSION_ID_RE.fullmatch(sid):
            raise HTTPException(status_code=400, detail="session_id must be a stored session id")
        state, exists, readable = _session_state(profile, sid)
        if not readable or not exists:
            catalog_state = catalog_mod.UNKNOWN_STATE
        elif state.get("provider") and state.get("provider") != "agy-acp":
            catalog_state = catalog_mod.UNKNOWN_STATE
        else:
            catalog_state = state
    else:
        catalog_state = None
    ids, info = catalog_mod.scoped_listing(catalog_state, force_refresh=bool(refresh))
    names = info.get("model_names") if isinstance(info.get("model_names"), dict) else {}
    models = [{"id": mid, "label": names.get(mid) or mid} for mid in (ids or ())]
    return {
        "models": models,
        "scope": info.get("scope", "unknown"),
        "note": info.get("note", catalog_mod.UNKNOWN_NOTE),
    }


@router.post('/accounts/select', dependencies=[Depends(_private_response)])
def select(request: Request = None, payload: dict = Body(...)):
    """Confirmed switch of the default route, as a CAS on ``expected_revision``.

    Strict body: ``{"account_id": "<32 hex>" | "system" | null, "expected_revision": int,
    "confirmed": true}``. ``confirmed`` must be the boolean ``true`` — an unconfirmed request
    is not a switch. A lost revision is 409 with the current value; unknown ids are 404.
    """
    _require_account_owner(request, payload)
    if not isinstance(payload, dict):
        raise HTTPException(status_code=400, detail="body must be an object")
    store_mod = account_store()
    try:
        account_id = store_mod.canon(payload.get('account_id'))
    except store_mod.InvalidAccountId as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from None
    if account_id is not None and not store_mod.ID_RE.fullmatch(account_id):
        raise HTTPException(status_code=400, detail="account_id must be 32 lowercase hex or 'system'")
    if payload.get('confirmed') is not True:
        raise HTTPException(status_code=400, detail="confirmed must be true")
    expected = payload.get('expected_revision')
    if isinstance(expected, bool) or not isinstance(expected, int) or expected < 0:
        raise HTTPException(status_code=400, detail="expected_revision must be a non-negative int")

    profile = _profile()
    store = get_store(profile)
    if store.managed_only and account_id is None:
        raise HTTPException(status_code=400, detail="system route is unavailable in this managed-only profile")

    handoff_result = None
    raw_handoff_sid = payload.get('handoff_session_id')
    hs = raw_handoff_sid.strip() if isinstance(raw_handoff_sid, str) and raw_handoff_sid.strip() else None
    if hs is not None:
        if not SESSION_ID_RE.fullmatch(hs):
            raise HTTPException(status_code=400, detail="handoff_session_id must be a stored session id")
        try:
            current, current_revision = store.active()
        except (store_mod.InsecureState, sqlite3.OperationalError, ValueError, OSError) as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from None
        if (current, current_revision) != (account_id, expected) and current_revision != expected:
            raise HTTPException(status_code=409, detail={
                'error': 'stale_revision',
                'active_id': current or (None if store.managed_only else 'system'),
                'revision': current_revision})
        if account_id is not None and store.label(account_id) is None:
            raise HTTPException(status_code=404, detail="unknown account")
        sh = _load("session_handoff", _PLUGIN_DIR)
        select_state: dict[str, object] = {'applied': False, 'revision': expected}

        def _do_select() -> None:
            new_rev = store.select(account_id, expected)
            select_state['applied'] = True
            select_state['revision'] = new_rev

        def _handoff_after_select_error(
            status_code: int,
            message: str,
            *,
            handoff_applied: bool = False,
            ledger_pending: bool = False,
        ) -> HTTPException:
            rev_now = int(select_state['revision'])  # type: ignore[arg-type]
            if rev_now != expected or handoff_applied:
                _invalidate_catalog()
            cur_state, _exists, readable = _session_state(profile, hs)
            handoff_payload: dict[str, object] = {
                'applied': bool(handoff_applied),
                'status': 'applied_with_warnings' if handoff_applied else 'failed',
                'session_id': hs,
                'error': message,
                'recoverable': not handoff_applied,
                'session_account_id': _state_account(cur_state) if readable else None,
            }
            if ledger_pending:
                handoff_payload['ledger_pending'] = True
            return HTTPException(status_code=status_code, detail={
                'error': 'handoff_failed_after_select',
                'message': message,
                'select': {
                    'applied': True,
                    'changed': rev_now != expected,
                    'active_id': account_id or (None if store.managed_only else 'system'),
                    'revision': rev_now,
                },
                'handoff': handoff_payload,
            })

        try:
            handoff_result = sh.handoff_session(
                profile, hs, account_id or 'system', store=store, before_commit=_do_select,
            )
            revision = int(select_state['revision'])  # type: ignore[arg-type]
        except store_mod.UnknownAccount:
            raise HTTPException(status_code=404, detail="unknown account") from None
        except store_mod.StaleRevision:
            current, current_revision = store.active()
            cur_state, _exists, readable = _session_state(profile, hs)
            raise HTTPException(status_code=409, detail={
                'error': 'stale_revision',
                'active_id': current or (None if store.managed_only else 'system'),
                'revision': current_revision,
                'session_account_id': _state_account(cur_state) if readable else None,
            }) from None
        except sh.HandoffError as exc:
            applied = bool(getattr(exc, 'applied', False))
            ledger_pending = bool(getattr(exc, 'ledger_pending', False))
            if select_state['applied']:
                raise _handoff_after_select_error(
                    exc.status_code, str(exc), handoff_applied=applied, ledger_pending=ledger_pending,
                ) from None
            if applied:
                _invalidate_catalog()
                raise HTTPException(status_code=exc.status_code, detail={
                    'error': 'handoff_ledger_failed' if ledger_pending else 'handoff_partial_error',
                    'message': str(exc),
                    'applied': True,
                    'ledger_pending': ledger_pending,
                    'session_id': hs,
                    'account_id': account_id or 'system',
                }) from None
            raise HTTPException(status_code=exc.status_code, detail=str(exc)) from None
        except (store_mod.StoreError, sqlite3.OperationalError, ValueError, OSError) as exc:
            if select_state['applied']:
                raise _handoff_after_select_error(503, str(exc)) from None
            raise HTTPException(status_code=503, detail=str(exc)) from None
    else:
        try:
            revision = store.select(account_id, expected)
        except store_mod.UnknownAccount:
            raise HTTPException(status_code=404, detail="unknown account") from None
        except store_mod.StaleRevision:
            current, current_revision = store.active()
            raise HTTPException(status_code=409, detail={
                'error': 'stale_revision',
                'active_id': current or (None if store.managed_only else 'system'),
                'revision': current_revision}) from None
        except (store_mod.StoreError, sqlite3.OperationalError, ValueError, OSError) as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from None
    # Report the decision from this CAS, not a later window's selection.
    account = account_id
    drift_cleared = False
    if account is None and not store.managed_only:
        drift_fn = getattr(store, 'system_drift', None)
        record_fn = getattr(store, 'record_system_email', None)
        if callable(drift_fn) and callable(record_fn):
            try:
                before = drift_fn()
                actual = before.get('actual_email')
                if actual:
                    record_fn(actual, pin=True)
                    drift_cleared = bool(before.get('drifted'))
            except Exception:
                pass
    changed = (revision != expected) or drift_cleared
    if changed or (handoff_result and handoff_result.get('changed')):
        _invalidate_catalog()
    out = {
        'status': 'ok',
        'changed': changed,
        'active_id': account or 'system',
        'account_id': account or 'system',
        'account': _account(store, account),
        'revision': revision,
    }
    if handoff_result is not None:
        out['handoff'] = handoff_result
    return out


@router.post('/accounts/handoff', dependencies=[Depends(_private_response)])
def handoff(request: Request = None, payload: dict = Body(...)):
    """Hand off an existing bound AGY session to another signed-in account without losing trajectory/cache."""
    _require_account_owner(request, payload)
    if not isinstance(payload, dict):
        raise HTTPException(status_code=400, detail="body must be an object")
    sid = str(payload.get('session_id') or '').strip()
    if not SESSION_ID_RE.fullmatch(sid):
        raise HTTPException(status_code=400, detail="session_id must be a stored session id")
    store_mod = account_store()
    try:
        account_id = store_mod.canon(payload.get('account_id'))
    except store_mod.InvalidAccountId as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from None
    if account_id is not None and not store_mod.ID_RE.fullmatch(account_id):
        raise HTTPException(status_code=400, detail="account_id must be 32 lowercase hex or 'system'")
    profile = _profile()
    store = get_store(profile)
    sh = _load("session_handoff", _PLUGIN_DIR)
    try:
        res = sh.handoff_session(profile, sid, account_id or 'system', store=store)
    except sh.HandoffError as exc:
        applied = bool(getattr(exc, 'applied', False))
        ledger_pending = bool(getattr(exc, 'ledger_pending', False))
        if applied:
            _invalidate_catalog()
            raise HTTPException(status_code=exc.status_code, detail={
                'error': 'handoff_ledger_failed' if ledger_pending else 'handoff_partial_error',
                'message': str(exc),
                'applied': True,
                'ledger_pending': ledger_pending,
                'session_id': sid,
                'account_id': account_id or 'system',
            }) from None
        raise HTTPException(status_code=exc.status_code, detail=str(exc)) from None
    except (sqlite3.OperationalError, store_mod.StoreError, OSError) as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from None
    if res.get('changed'):
        _invalidate_catalog()
    return res


@router.post('/settings', dependencies=[Depends(_private_response)])
def update_settings(request: Request = None, payload: dict = Body(default={})):
    """Update lightweight plugin preferences (``subagent_mode``, ``account_tier``, ``managed_only``)."""
    _require_account_owner(request, payload)
    if not isinstance(payload, dict):
        raise HTTPException(status_code=400, detail="body must be an object")
    profile = _profile()
    sw = _load("subagent_watch", _PLUGIN_DIR)
    store = get_store(profile)
    mode = payload.get('subagent_mode')
    if mode is not None:
        try:
            saved = sw.set_subagent_mode(profile, str(mode))
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from None
    else:
        saved = sw.get_subagent_mode(profile)
    tier_patch = payload.get('account_tier')
    if isinstance(tier_patch, dict):
        try:
            tiers = sw.set_account_tier(
                profile,
                str(tier_patch.get('account_id') or ''),
                str(tier_patch.get('tier') or ''),
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from None
    else:
        tiers = sw.get_account_tiers(profile)
    if 'managed_only' in payload and payload.get('managed_only') is not None:
        raw_iso = payload.get('managed_only')
        if not isinstance(raw_iso, bool):
            raise HTTPException(status_code=400, detail="managed_only must be a boolean")
        store_mod = account_store()
        try:
            if raw_iso:
                if not store.accounts():
                    raise HTTPException(
                        status_code=400,
                        detail="请先通过「+ 添加」登录至少一个独立沙箱账号，再开启桌面端隔离",
                    )
                store.mark_managed_only()
                skey = _key(profile, None)
                with _state_lock:
                    _generations[skey] = _generations.get(skey, 0) + 1
                    _cache.pop(skey, None)
                    _inflight.pop(skey, None)
                    _system_recent.pop(profile, None)
            else:
                clear_fn = getattr(store, 'clear_managed_only', None)
                if callable(clear_fn):
                    clear_fn()
                with _state_lock:
                    _system_recent.pop(profile, None)
            _invalidate_catalog()
        except HTTPException:
            raise
        except (store_mod.StoreError, OSError, sqlite3.OperationalError) as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from None
    return {
        'status': 'ok',
        'subagent_mode': saved,
        'account_tiers': tiers,
        'managed_only': store.managed_only,
    }


@router.get('/relay/summary', dependencies=[Depends(_private_response)])
def relay_summary(request: Request = None):
    """Return recent loopback AGY relay telemetry summary (fail-open when offline)."""
    _require_account_owner(request)
    return {'ok': True, **_relay_summary()}


@router.post('/accounts/recheck', dependencies=[Depends(_private_response)])
def recheck(request: Request = None, payload: dict = Body(...)):
    """Run a bounded zero-turn /usage probe for one account and update verification/cooldown health."""
    _require_account_owner(request, payload)
    if not isinstance(payload, dict):
        raise HTTPException(status_code=400, detail="body must be an object")
    store_mod = account_store()
    try:
        account_id = store_mod.canon(payload.get('account_id'))
    except store_mod.InvalidAccountId as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from None
    if account_id is not None and not store_mod.ID_RE.fullmatch(account_id):
        raise HTTPException(status_code=400, detail="account_id must be 32 lowercase hex or 'system'")

    profile = _profile()
    store = get_store(profile)
    if store.managed_only and account_id is None:
        raise HTTPException(status_code=400, detail="system route is unavailable in this managed-only profile")
    if account_id is not None and store.label(account_id) is None:
        raise HTTPException(status_code=404, detail="unknown account")

    aid = account_id or 'system'
    key = _key(profile, account_id)
    with _state_lock:
        expected_gen = _generations.get(key, 0)
    email = None
    groups = None
    probe_err: Exception | None = None
    with _slots:
        try:
            if account_id is None:
                fetched = _fetch()
                groups, email = fetched if isinstance(fetched, tuple) else (fetched, None)
            else:
                groups = _load("account_runtime", _PLUGIN_DIR).read_quota(account_id, store)
        except Exception as exc:
            probe_err = exc

    if probe_err is None and isinstance(groups, list):
        data = {'status': 'ok', 'groups': groups, 'checked_at': int(time.time())}
        if account_id is None:
            data['email'] = email
            if email:
                try:
                    record_fn = getattr(store, 'record_system_email', None)
                    if callable(record_fn):
                        record_fn(email, pin=False)
                except Exception:
                    pass
        _store_cache(key, data, expected_generation=expected_gen)
        try:
            clear_ver = getattr(store, 'clear_verification_required', None)
            if callable(clear_ver):
                clear_ver(aid)
            clear_cd = getattr(store, 'clear_cooldown', None)
            if callable(clear_cd):
                clear_cd(aid)
        except Exception as exc:
            _logger.warning("agy recheck failed to clear health for %s: %s", aid[:8], exc)
            return JSONResponse(
                status_code=500,
                content={
                    'ok': False,
                    'account_id': aid,
                    'verified': False,
                    'reason': 'health_clear_failed',
                    'health': _account_health(store, aid),
                },
            )
        return {
            'ok': True,
            'account_id': aid,
            'verified': True,
            'health': _account_health(store, aid),
        }

    reason = _recheck_error_reason(probe_err) if probe_err is not None else 'PROBE_UNAVAILABLE'
    if reason == 'VALIDATION_REQUIRED':
        try:
            mark_ver = getattr(store, 'mark_verification_required', None)
            if callable(mark_ver):
                mark_ver(aid)
        except Exception as exc:
            _logger.warning("agy recheck failed to mark verification required for %s: %s", aid[:8], exc)
    return {
        'ok': True,
        'account_id': aid,
        'verified': False,
        'health': _account_health(store, aid),
        'reason': reason,
    }


@router.post('/accounts/refresh', dependencies=[Depends(_private_response)])
def refresh(request: Request = None, payload: dict = Body(default={})):
    """Invalidate the cache of one account (or all of them) so the next read re-probes."""
    _require_account_owner(request, payload)
    account_id = (payload.get('account_id') or None) if isinstance(payload, dict) else None
    profile = _profile()
    with _state_lock:
        target_keys = [
            k for k in set(_cache) | set(_inflight) | set(_generations)
            if k[0] == profile and (account_id is None or k[1] == account_id)
        ]
        if account_id is not None:
            ak = _key(profile, account_id)
            if ak not in target_keys:
                target_keys.append(ak)
        for key in target_keys:
            _generations[key] = _generations.get(key, 0) + 1
            _cache.pop(key, None)
            _inflight.pop(key, None)
        if account_id is None or account_id == 'system':
            _system_recent.pop(profile, None)
    try:
        mod = _load("account_usage", _PLUGIN_DIR)
        mod._schedule_bg_refresh(profile)
    except Exception:
        pass
    return {'status': 'ok', 'cleared': account_id or 'all', 'server_now_ms': int(time.time() * 1000)}


def _install_login_routes() -> bool:
    """Attach the parent's login router here; a plugin without it still serves quota."""
    try:
        pkg_name = _resolve_runtime_pkg()
        pkg = _plugin_package(pkg_name)
        self_mod = sys.modules.get(__name__) or types.SimpleNamespace(
            require_principal=require_principal,
            _resolve_runtime_pkg=_resolve_runtime_pkg,
        )
        sys.modules[f"{pkg_name}.plugin_api"] = self_mod  # type: ignore[assignment]
        sys.modules[f"{pkg_name}.dashboard.plugin_api"] = self_mod  # type: ignore[assignment]
        sys.modules[f"{_DEFAULT_PKG}.plugin_api"] = self_mod  # type: ignore[assignment]
        setattr(pkg, "plugin_api", self_mod)
        install = getattr(_load("login_routes", _HERE), "install_login_routes", None)
        if install is None:
            return False
        install(router, get_store)
        return True
    except Exception:  # pragma: no cover - absent/broken login driver must not break quota
        return False


LOGIN_ROUTES = _install_login_routes()

try:
    _load("host_shim", _PLUGIN_DIR).install_session_delete_hooks()
except Exception:
    pass
