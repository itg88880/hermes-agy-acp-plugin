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

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import JSONResponse

_PKG = '_hermes_agy_acp_spike_runtime'
_MODULE = f'{_PKG}.accounts.login'

_LOADED = False


class _Login:
    """The driver module, loaded once by whichever name this plugin runs under."""

    module: Any = None


def login_module():
    if _Login.module is not None:
        return _Login.module
    plugin_root = Path(__file__).resolve().parent.parent
    if _PKG not in sys.modules:
        import types
        root_mod = types.ModuleType(_PKG)
        root_mod.__path__ = [str(plugin_root)]  # type: ignore[attr-defined]
        root_mod.__package__ = _PKG
        sys.modules[_PKG] = root_mod
    try:
        module = importlib.import_module(_MODULE)
    except ModuleNotFoundError:
        path = plugin_root / 'accounts' / 'login.py'
        spec = importlib.util.spec_from_file_location(_MODULE, path)
        if spec is None or spec.loader is None:
            raise ImportError('sign-in driver missing') from None
        module = importlib.util.module_from_spec(spec)
        sys.modules[_MODULE] = module
        spec.loader.exec_module(module)
    _Login.module = module
    return module


def _principal(request: Request) -> dict:
    """The verified native grant, or raise 401/403 (plugin_api owns the rule)."""
    if request is None:  # a direct unit call
        return {}
    try:
        from . import plugin_api  # the shared namespace package plugin_api loads us in
    except ImportError:  # a standalone load (unit call): the same check, kept local
        grant = getattr(request.state, 'native_http_principal', None)
        if not isinstance(grant, dict) or not grant.get('profile_id'):
            raise HTTPException(status_code=401, detail='Unauthorized') from None
        return grant
    grant = plugin_api.require_principal(request)
    if grant is None:
        raise HTTPException(status_code=401, detail='Unauthorized')
    return grant


def _guard(request: Request, store: Any) -> None:
    """401 without a native grant, 403 for another profile, 401 again if the host refuses."""
    grant = _principal(request)
    try:
        principal = Path(str(grant['profile_id'])).resolve()
        profile = Path(str(getattr(store, 'profile', None) or store.root)).resolve()
    except (OSError, KeyError, TypeError, ValueError):
        raise HTTPException(status_code=401, detail='Unauthorized') from None
    if principal != profile:
        raise HTTPException(status_code=403, detail='profile_scope_mismatch')
    try:
        from hermes_cli.plugin_host_http_auth import admitted_for_sensitive_route
    except ImportError:  # outside a gateway: the grant above is the whole gate
        return
    if not admitted_for_sensitive_route(request):
        raise HTTPException(status_code=401, detail='Unauthorized')


def _error(exc: Exception) -> JSONResponse:
    if isinstance(exc, KeyError):
        return JSONResponse({'detail': 'unknown_attempt'}, status_code=404)
    login = login_module()
    if isinstance(exc, login.Unsupported):
        return JSONResponse({'detail': 'unsupported', 'note': str(exc)}, status_code=503)
    if isinstance(exc, login.BadRequest):
        return JSONResponse({'detail': str(exc)}, status_code=400)
    if isinstance(exc, (OSError, ValueError)):
        return JSONResponse({'detail': 'login_failed'}, status_code=500)
    raise exc


def install_login_routes(router: APIRouter, get_store: Callable[[], Any]) -> None:
    """Mount ``/accounts/login`` on the plugin router. ``get_store`` is called per request."""

    @router.get('/accounts/login/{attempt_id}')
    async def login_status(request: Request, attempt_id: str):
        login = login_module()
        try:
            store = get_store()
            _guard(request, store)
            return await asyncio.to_thread(login.status, store, attempt_id)
        except Exception as exc:
            return _error(exc)

    @router.post('/accounts/login/start')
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
                return JSONResponse({'detail': 'unsupported', 'note': note}, status_code=503)
            view = await asyncio.to_thread(login.start, store, body.get('id'), body.get('label'))
            view['supported'] = True
            return view
        except Exception as exc:
            return _error(exc)

    @router.post('/accounts/login/{attempt_id}/cancel')
    async def login_cancel(request: Request, attempt_id: str):
        login = login_module()
        try:
            store = get_store()
            _guard(request, store)
            return await asyncio.to_thread(login.cancel, store, attempt_id)
        except Exception as exc:
            return _error(exc)
