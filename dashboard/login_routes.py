"""Authenticated dashboard routes for the official sign-in flow (see ``../login.py``).

Only a verified native principal of the SAME profile is served. A private/loopback peer is not
evidence on its own: the Desktop's native grant names the home it acts for, and the shared host
guard (``admitted_for_sensitive_route``) must also admit the request when it is importable.
The principal check is the plugin's own :func:`plugin_api.require_principal`, so these routes
gate exactly like the account routes beside them.

No URL/code/token/log content is returned; ``GET`` is the poll and drives the single
verification, so no daemon is left behind after the Terminal closes.
"""
from __future__ import annotations

import asyncio
import importlib
import json
import importlib.util
import sys
from pathlib import Path
from typing import Any, Callable

from fastapi import APIRouter, Depends, HTTPException, Request, Response
from fastapi.responses import JSONResponse

_DEFAULT_PKG = '_hermes_agy_acp_spike_runtime'
_PKG = _DEFAULT_PKG
_MODULE = f'{_PKG}.accounts.login'

_LOADED = False


def _plugin_api_module():
    for name in (
        'hermes_dashboard_plugin_agy-acp-spike',
        f'{_DEFAULT_PKG}.plugin_api',
    ):
        mod = sys.modules.get(name)
        if mod is not None and hasattr(mod, 'require_principal'):
            return mod
    for mod in list(sys.modules.values()):
        if mod is not None and hasattr(mod, '_resolve_runtime_pkg') and hasattr(mod, 'require_principal'):
            return mod
    return None


def _runtime_pkg_name() -> str:
    if __package__ and '.' in __package__:
        own_root = __package__.rsplit('.', 1)[0]
        if own_root in sys.modules:
            return own_root
    api = _plugin_api_module()
    resolver = getattr(api, '_resolve_runtime_pkg', None)
    if callable(resolver):
        try:
            return str(resolver())
        except Exception:
            pass
    for name in list(sys.modules):
        if name == 'hermes_plugins.agy_acp_spike' or name.startswith('hermes_plugins.agy_acp_spike__home_'):
            return name
        if name.startswith('_hermes_user_provider_') and '_agy_acp_spike' in name and '.' not in name:
            return name
    return _DEFAULT_PKG


class _Login:
    """The driver module, loaded once by whichever name this plugin runs under."""

    module: Any = None
    pkg: str = ''


def login_module():
    pkg_name = _runtime_pkg_name()
    if _Login.module is not None and _Login.pkg == pkg_name:
        return _Login.module
    plugin_root = Path(__file__).resolve().parent.parent
    if pkg_name not in sys.modules:
        import types
        root_mod = types.ModuleType(pkg_name)
        root_mod.__path__ = [str(plugin_root)]  # type: ignore[attr-defined]
        root_mod.__package__ = pkg_name
        sys.modules[pkg_name] = root_mod
    mod_name = f'{pkg_name}.accounts.login'
    try:
        module = importlib.import_module(mod_name)
    except ModuleNotFoundError as exc:
        if exc.name not in (mod_name, 'accounts.login', 'login'):
            raise
        path = plugin_root / 'accounts' / 'login.py'
        spec = importlib.util.spec_from_file_location(mod_name, path)
        if spec is None or spec.loader is None:
            raise ImportError('sign-in driver missing') from None
        module = importlib.util.module_from_spec(spec)
        sys.modules[mod_name] = module
        spec.loader.exec_module(module)
    _Login.module = module
    _Login.pkg = pkg_name
    return module


def _principal(request: Request, *, expected_profile: Path | None = None) -> dict:
    """Verify either Electron native grant or Conduit/Dashboard Web session (fail-closed)."""
    if request is None:  # a direct unit call
        return {}
    plugin_api = _plugin_api_module()
    if plugin_api is None:
        try:
            from . import plugin_api as local_api  # the shared namespace package plugin_api loads us in
            plugin_api = local_api
        except ImportError:
            plugin_api = None
    if plugin_api is not None:
        return plugin_api.require_principal(request, expected_profile=expected_profile)

    # Standalone load without plugin_api: mirror Branch 1 (native ticket) and Branch 2 (Web/Conduit), fail-closed.
    raw_native = getattr(getattr(request, 'state', None), 'native_http_principal', None)
    if raw_native is not None:
        headers = getattr(request, 'headers', None)
        if headers is not None and 'origin' in headers:
            raise HTTPException(status_code=401, detail='Unauthorized')
        if not isinstance(raw_native, dict) or not raw_native.get('profile_id'):
            raise HTTPException(status_code=401, detail='Unauthorized')
        if expected_profile is not None:
            try:
                if Path(str(raw_native['profile_id'])).resolve() != expected_profile.resolve():
                    raise HTTPException(status_code=403, detail='profile_scope_mismatch')
            except OSError:
                raise HTTPException(status_code=403, detail='profile_scope_mismatch') from None
        return raw_native

    try:
        from hermes_cli.plugin_host_http_auth import admitted_for_sensitive_route
    except ImportError:
        raise HTTPException(status_code=401, detail='Unauthorized') from None
    if not admitted_for_sensitive_route(request):
        raise HTTPException(status_code=401, detail='Unauthorized')
    headers = getattr(request, 'headers', None)
    if headers is not None:
        sec_fetch_site = str(headers.get('sec-fetch-site', '') or '').strip().lower()
        if sec_fetch_site == 'cross-site':
            raise HTTPException(status_code=403, detail='Origin not allowed')
        if 'origin' in headers:
            raw_origin = headers.get('origin', '')
            if not raw_origin or raw_origin.strip().lower() == 'null':
                raise HTTPException(status_code=403, detail='Origin not allowed')
        elif 'referer' in headers:
            raw_ref = str(headers.get('referer', '') or '').strip()
            if not raw_ref or raw_ref.lower() == 'null':
                raise HTTPException(status_code=403, detail='Origin not allowed')
    return {}


def _guard(request: Request, store: Any) -> None:
    """Unified owner guard for both Electron native tickets and Web/Conduit sessions."""
    if request is None:
        return
    try:
        profile = Path(str(getattr(store, 'profile', None) or store.root)).resolve()
    except (OSError, AttributeError, TypeError, ValueError):
        raise HTTPException(status_code=401, detail='Unauthorized') from None
    _principal(request, expected_profile=profile)


def _safe_note(raw: str) -> str:
    text = str(raw or '').strip()
    if not text or '/' in text or '\\' in text or len(text) > 120:
        return 'login_unavailable'
    return text


def _private_response(response: Response) -> None:
    response.headers['Cache-Control'] = 'private, no-store'


def _error(exc: Exception) -> JSONResponse:
    if isinstance(exc, HTTPException):
        raise exc
    if isinstance(exc, KeyError):
        return JSONResponse({'detail': 'unknown_attempt'}, status_code=404, headers={'Cache-Control': 'private, no-store'})
    login = login_module()
    if isinstance(exc, login.Unsupported):
        return JSONResponse({'detail': 'unsupported', 'note': _safe_note(str(exc))}, status_code=503, headers={'Cache-Control': 'private, no-store'})
    if isinstance(exc, login.BadRequest):
        return JSONResponse({'detail': _safe_note(str(exc))}, status_code=400, headers={'Cache-Control': 'private, no-store'})
    if isinstance(exc, (OSError, ValueError, RuntimeError)):
        return JSONResponse({'detail': 'login_failed'}, status_code=500, headers={'Cache-Control': 'private, no-store'})
    raise exc


def install_login_routes(router: APIRouter, get_store: Callable[[], Any]) -> None:
    """Mount ``/accounts/login`` on the plugin router. ``get_store`` is called per request."""

    @router.get('/accounts/login/{attempt_id}', dependencies=[Depends(_private_response)])
    async def login_status(request: Request, attempt_id: str):
        login = login_module()
        try:
            store = get_store()
            _guard(request, store)
            return await asyncio.to_thread(login.status, store, attempt_id)
        except Exception as exc:
            return _error(exc)

    @router.post('/accounts/login/start', dependencies=[Depends(_private_response)])
    async def login_start(request: Request):
        login = login_module()
        try:
            store = get_store()
            _guard(request, store)
            raw = await request.body()
            if raw.strip():
                try:
                    body = json.loads(raw)
                except (ValueError, UnicodeError):
                    # Deterministic 400 before any home or Terminal exists.
                    raise login.BadRequest('invalid_json') from None
            else:
                body = {}
            if not isinstance(body, dict):
                raise login.BadRequest('body must be an object')
            if set(body) - {'id', 'label'}:
                raise login.BadRequest('unknown field')
            supported, note = login.status_support(store)
            if not supported:
                return JSONResponse({'detail': 'unsupported', 'note': note}, status_code=503, headers={'Cache-Control': 'private, no-store'})
            view = await asyncio.to_thread(login.start, store, body.get('id'), body.get('label'))
            view['supported'] = True
            return view
        except Exception as exc:
            return _error(exc)

    @router.post('/accounts/login/{attempt_id}/cancel', dependencies=[Depends(_private_response)])
    async def login_cancel(request: Request, attempt_id: str):
        login = login_module()
        try:
            store = get_store()
            _guard(request, store)
            return await asyncio.to_thread(login.cancel, store, attempt_id)
        except Exception as exc:
            return _error(exc)
