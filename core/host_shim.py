"""Zero-host-patch runtime shim for ``agy-acp-spike`` on stock upstream Hermes.

Lets ``~/.hermes/plugins/agy-acp-spike/`` work cleanly on unmodified upstream Hermes releases
across ``hermes update`` cycles without patching any file in ``hermes-agent``. Every hook is
idempotent, guarded by grouped readiness checks, routes through a process-wide singleton dispatch
table for clean hot-reload, and supports full ``uninstall()``.
"""

from __future__ import annotations

import asyncio
from collections import deque
import concurrent.futures
import contextlib
from contextvars import ContextVar, copy_context
from dataclasses import dataclass
import functools
import inspect
import json
import logging
import os
from pathlib import Path
import re
import sys
import threading
import time
import types
from typing import Any, Callable, Optional
import weakref

from .adapter import (
    _canon_provider as _canonical_provider,
    _is_agy_provider,
    _normalize_error_code,
    _sanitize_projected_call_id as _sanitize_wire_call_id,
    _sanitize_projected_tool_name as _sanitize_wire_tool_name,
)
from .native_usage import (
    CONFIG_KEY as _NATIVE_USAGE_CONFIG_KEY,
    _clean_view as _clean_native_view,
    _db_reader as _db_usage_reader,
)

logger = logging.getLogger(__name__)

_SHIM_STATE_ATTR = "_hermes_agy_acp_shim_state"


def _init_shared_state() -> dict[str, Any]:
    state = getattr(sys, _SHIM_STATE_ATTR, None)
    if isinstance(state, dict) and "lock" in state and "dispatch" in state:
        return state
    state = {
        "lock": threading.RLock(),
        "patched_modules": set(),
        "degraded_targets": {},
        "warned_missing": set(),
        "originals": [],
        "transports_registered": set(),
        "synthetic_registry": False,
        "dispatch": {},
        "runners": {},
        "scoped_runners": {},
        "compactors": {},
        "scoped_compactors": {},
        "finder": None,
        "active_module": None,
        "uninstalled": False,
        "known_agents": weakref.WeakSet(),
        "known_agents_fallback": deque(maxlen=16),
        "orphan_detaches": {},
        "compress_inflight": set(),
        "compress_cache": {},
    }
    setattr(sys, _SHIM_STATE_ATTR, state)
    return state


_STATE: dict[str, Any] = _init_shared_state()
_MISSING: object = _STATE.setdefault("missing_sentinel", object())
_LOCK: threading.RLock = _STATE["lock"]
_PATCHED_MODULES: set[str] = _STATE["patched_modules"]
_DEGRADED_TARGETS: dict[str, dict[str, Any]] = _STATE["degraded_targets"]
_WARNED_MISSING: set[tuple[str, tuple[str, ...]]] = _STATE["warned_missing"]

_PICKER_SESSION_CTX: ContextVar[dict[str, Any] | None] = ContextVar("_agy_picker_session_ctx", default=None)
_PENDING_DETACH_QUEUE: ContextVar[dict[str, dict[str, Any]] | None] = ContextVar(
    "_agy_pending_detach_queue", default=None
)
_MUTATION_REQUEST_ID_CTX: ContextVar[str] = ContextVar("_agy_mutation_request_id", default="")

_AGY_UUID_RE = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", re.I)
_STATE_CONFIG_KEY = "agy_acp_session"
_BINDING_EPOCH_KEY = "agy_acp_binding_epoch"

_CORE_TURN_GROUP = frozenset({
    "agent.transports",
    "agent.agent_init",
    "agent.conversation_loop",
})
_CORE_TURN_MODULES = (
    "agent.transports",
    "hermes_cli.runtime_provider_backends",
    "agent.agent_init",
    "agent.conversation_loop",
    "agent.turn_finalizer",
    "agent.turn_context_compaction",
)


def _finite(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    try:
        num = float(value)
    except (TypeError, ValueError):
        return None
    return round(num, 2) if num == num and 0 < num < 1e6 else None


def _track_agent(agent: Any) -> None:
    if agent is None:
        return
    try:
        _STATE["known_agents"].add(agent)
    except TypeError:
        fb = _STATE.setdefault("known_agents_fallback", deque(maxlen=16))
        if agent not in fb:
            fb.append(agent)


def _iter_tracked_agents() -> list[Any]:
    seen: list[Any] = list(_STATE["known_agents"])
    for item in list(_STATE.get("known_agents_fallback") or ()):
        if item not in seen:
            seen.append(item)
    return seen


def _dispatch_call(key: str, orig: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
    if _STATE.get("uninstalled"):
        return orig(*args, **kwargs)
    impl = _STATE["dispatch"].get(key)
    if impl is None:
        return orig(*args, **kwargs)
    return impl(orig, *args, **kwargs)


async def _dispatch_async_call(key: str, orig: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
    if _STATE.get("uninstalled"):
        return await orig(*args, **kwargs)
    impl = _STATE["dispatch"].get(key)
    if impl is None:
        return await orig(*args, **kwargs)
    return await impl(orig, *args, **kwargs)


def _record_attr_patch(fullname: str, obj: Any, attr: str, new_value: Any) -> None:
    orig = getattr(obj, attr) if hasattr(obj, attr) else _MISSING
    _STATE["originals"].append(("attr", obj, attr, orig, fullname))
    setattr(obj, attr, new_value)


def _record_dict_patch(fullname: str, mapping: dict[Any, Any], key: Any, new_value: Any) -> None:
    orig = mapping[key] if key in mapping else _MISSING
    _STATE["originals"].append(("dict", mapping, key, orig, fullname))
    mapping[key] = new_value


def _rollback_targets(names: set[str] | frozenset[str] | tuple[str, ...]) -> None:
    target_set = set(names)
    kept: list[tuple[Any, ...]] = []
    to_restore: list[tuple[Any, ...]] = []
    for entry in _STATE["originals"]:
        if entry[4] in target_set:
            to_restore.append(entry)
        else:
            kept.append(entry)
    for kind, obj, key, orig, _fullname in reversed(to_restore):
        is_missing = orig is _MISSING or type(orig) is object
        with contextlib.suppress(Exception):
            if kind == "attr":
                if is_missing:
                    if hasattr(obj, key):
                        delattr(obj, key)
                else:
                    setattr(obj, key, orig)
            elif kind == "dict":
                if is_missing:
                    obj.pop(key, None)
                else:
                    obj[key] = orig
    _STATE["originals"] = kept
    for name in target_set:
        _PATCHED_MODULES.discard(name)


# ── 1. Synthetic agent.turn_runtime_registry (only when absent upstream) ──────────────────────


@dataclass(frozen=True)
class WholeTurnContext:
    history: tuple[dict[str, Any], ...] = ()
    turn_memory: str = ""
    current_row_id: str = ""
    user_id: str = ""
    profile_home: str = ""
    platform: str = ""
    notes: tuple[str, ...] = ()


@dataclass(frozen=True)
class WholeTurnRequest:
    text: str
    cwd: str
    session_id: str = ""
    task_id: str = ""
    model: str = ""
    has_prior_assistant_turns: bool = False
    context: Optional[WholeTurnContext] = None
    media: tuple[Any, ...] = ()


@dataclass(frozen=True)
class WholeTurnOutcome:
    text: str = ""
    interrupted: bool = False
    error: Optional[str] = None
    error_code: str = ""
    has_side_effects: bool = False
    stop_reason: str = ""
    missed_steer: str = ""
    unconfirmed_steer: str = ""
    sent_unverified_steer: str = ""
    outcome_unknown: bool = False
    usage: Optional[dict[str, Any]] = None
    partial_streamed: bool = False
    projected_messages: tuple[dict[str, Any], ...] = ()
    reasoning: str = ""


_RUNNERS: dict[str, Callable[..., dict[str, Any]]] = _STATE["runners"]
_SCOPED_RUNNERS: dict[tuple[str, str], Callable[..., dict[str, Any]]] = _STATE["scoped_runners"]
_COMPACTORS: dict[str, Callable[..., dict[str, str]]] = _STATE["compactors"]
_SCOPED_COMPACTORS: dict[tuple[str, str], Callable[..., dict[str, str]]] = _STATE["scoped_compactors"]


def register_whole_turn_runtime(
    api_mode: str,
    runner: Callable[..., dict[str, Any]],
    *,
    provider: str | None = None,
) -> None:
    mode = str(api_mode or "").strip()
    if not mode:
        return
    if provider:
        key = (mode, _canonical_provider(provider))
        _SCOPED_RUNNERS[key] = runner
    else:
        _RUNNERS[mode] = runner


def get_whole_turn_runtime(
    api_mode: str,
    *,
    provider: str | None = None,
) -> Optional[Callable[..., dict[str, Any]]]:
    mode = str(api_mode or "").strip()
    if provider:
        key = (mode, _canonical_provider(provider))
        if key in _SCOPED_RUNNERS:
            return _SCOPED_RUNNERS[key]
    return _RUNNERS.get(mode)


def whole_turn_api_modes() -> frozenset[str]:
    return frozenset({*_RUNNERS, *(m for m, _ in _SCOPED_RUNNERS)})


def register_native_compactor(
    api_mode: str,
    compactor: Callable[..., dict[str, str]],
    *,
    provider: str | None = None,
) -> None:
    mode = str(api_mode or "").strip()
    if not mode:
        return
    if provider:
        _SCOPED_COMPACTORS[(mode, _canonical_provider(provider))] = compactor
    else:
        _COMPACTORS[mode] = compactor


def get_native_compactor(
    api_mode: str,
    *,
    provider: str | None = None,
) -> Optional[Callable[..., dict[str, str]]]:
    mode = str(api_mode or "").strip()
    if provider:
        found = _SCOPED_COMPACTORS.get((mode, _canonical_provider(provider)))
        if found is not None:
            return found
    return _COMPACTORS.get(mode)


def native_compaction_owned(agent_or_mode: Any, *, provider: str | None = None) -> bool:
    if isinstance(agent_or_mode, str):
        return get_native_compactor(agent_or_mode, provider=provider) is not None
    if agent_or_mode is None:
        return False
    return (
        get_native_compactor(
            getattr(agent_or_mode, "api_mode", None),
            provider=getattr(agent_or_mode, "provider", None) if provider is None else provider,
        )
        is not None
    )


def _ensure_registry_module() -> bool:
    """Return True if we installed the synthetic registry shim, False if upstream has a native one."""
    if "agent.turn_runtime_registry" in sys.modules:
        mod = sys.modules["agent.turn_runtime_registry"]
        is_shim = bool(getattr(mod, "_AGY_SHIM_REGISTRY", False))
        _STATE["synthetic_registry"] = is_shim
        return is_shim
    try:
        __import__("agent.turn_runtime_registry")
        _STATE["synthetic_registry"] = False
        return False
    except ImportError:
        pass

    mod = types.ModuleType("agent.turn_runtime_registry")
    mod._AGY_SHIM_REGISTRY = True  # type: ignore[attr-defined]
    mod._canonical_provider = _canonical_provider  # type: ignore[attr-defined]
    mod.WholeTurnContext = WholeTurnContext  # type: ignore[attr-defined]
    mod.WholeTurnRequest = WholeTurnRequest  # type: ignore[attr-defined]
    mod.WholeTurnOutcome = WholeTurnOutcome  # type: ignore[attr-defined]
    mod.register_whole_turn_runtime = register_whole_turn_runtime  # type: ignore[attr-defined]
    mod.get_whole_turn_runtime = get_whole_turn_runtime  # type: ignore[attr-defined]
    mod.whole_turn_api_modes = whole_turn_api_modes  # type: ignore[attr-defined]
    mod.register_native_compactor = register_native_compactor  # type: ignore[attr-defined]
    mod.get_native_compactor = get_native_compactor  # type: ignore[attr-defined]
    mod.native_compaction_owned = native_compaction_owned  # type: ignore[attr-defined]
    sys.modules["agent.turn_runtime_registry"] = mod
    _STATE["synthetic_registry"] = True
    return True


# ── 2. Transport & Keyless Init ───────────────────────────────────────────────────────────────


def _impl_resolve(orig_resolve: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
    res = orig_resolve(*args, **kwargs)
    provider = args[0] if args else kwargs.get("provider", "")
    if isinstance(res, dict):
        with contextlib.suppress(Exception):
            from providers import get_provider_profile

            profile = get_provider_profile(provider)
            if profile is not None and getattr(profile, "api_mode", None):
                res["api_mode"] = profile.api_mode
    return res


def _make_wrapped_resolve(orig_resolve: Callable[..., Any]) -> Callable[..., Any]:
    if getattr(orig_resolve, "_agy_shimmed", False):
        return orig_resolve

    @functools.wraps(orig_resolve)
    def _wrapped_resolve(*args: Any, **kwargs: Any) -> Any:
        return _dispatch_call("resolve", orig_resolve, *args, **kwargs)

    _wrapped_resolve._agy_shimmed = True  # type: ignore[attr-defined]
    return _wrapped_resolve


def _patch_transports(mod: Any) -> None:
    register_transport = getattr(mod, "register_transport", None)
    registered_api_modes = getattr(mod, "registered_api_modes", None)
    if not callable(register_transport) or not callable(registered_api_modes):
        return
    if "acp_agent" in registered_api_modes():
        return
    from agent.transports.base import ProviderTransport

    class _AcpAgentTransportPlaceholder(ProviderTransport):
        """Marker transport so ``agent_init._resolve_api_mode`` preserves ``acp_agent``."""

        @property
        def api_mode(self) -> str:
            return "acp_agent"

        def convert_messages(self, messages, **kwargs):
            return messages

        def convert_tools(self, tools, **kwargs):
            return tools

        def build_kwargs(self, **kwargs):
            return kwargs

        def normalize_response(self, response, **kwargs):
            return response

        def validate_response(self, response) -> bool:
            return True

        def extract_cache_stats(self, response):
            return None

        def map_finish_reason(self, raw_reason: str) -> str:
            return str(raw_reason or "stop")

    register_transport("acp_agent", _AcpAgentTransportPlaceholder)
    registry_map = getattr(mod, "_REGISTRY", None)
    if isinstance(registry_map, dict) and "acp_agent" in registry_map:
        _STATE["originals"].append(("dict", registry_map, "acp_agent", _MISSING, "agent.transports"))
    _STATE["transports_registered"].add("acp_agent")


def _patch_runtime_provider_backends(rpb: Any) -> None:
    orig_resolve = getattr(rpb, "_resolve_external_process_runtime", None)
    if callable(orig_resolve):
        wrapped = _make_wrapped_resolve(orig_resolve)
        if wrapped is not orig_resolve:
            _record_attr_patch("hermes_cli.runtime_provider_backends", rpb, "_resolve_external_process_runtime", wrapped)
        rp = sys.modules.get("hermes_cli.runtime_provider")
        if rp is not None and hasattr(rp, "_resolve_external_process_runtime"):
            if getattr(rp, "_resolve_external_process_runtime", None) is orig_resolve:
                _record_attr_patch("hermes_cli.runtime_provider_backends", rp, "_resolve_external_process_runtime", wrapped)


def _patch_runtime_provider(rp: Any) -> None:
    rpb = sys.modules.get("hermes_cli.runtime_provider_backends")
    if rpb is not None and callable(getattr(rpb, "_resolve_external_process_runtime", None)):
        _patch_runtime_provider_backends(rpb)
        if hasattr(rp, "_resolve_external_process_runtime"):
            if getattr(rp, "_resolve_external_process_runtime", None) is not rpb._resolve_external_process_runtime:
                _record_attr_patch("hermes_cli.runtime_provider", rp, "_resolve_external_process_runtime", rpb._resolve_external_process_runtime)
        return
    orig_resolve = getattr(rp, "_resolve_external_process_runtime", None)
    if callable(orig_resolve):
        wrapped = _make_wrapped_resolve(orig_resolve)
        if wrapped is not orig_resolve:
            _record_attr_patch("hermes_cli.runtime_provider", rp, "_resolve_external_process_runtime", wrapped)


_AGY_MINIMAL_TOOLSETS = ("memory", "session_search", "todo", "delegation", "vision", "skills")


def _impl_build_client(orig_build: Callable[..., Any], agent: Any, *args: Any, **kwargs: Any) -> Any:
    _track_agent(agent)
    from agent.turn_runtime_registry import whole_turn_api_modes as _wt_modes

    if str(getattr(agent, "api_mode", "") or "") in _wt_modes():
        api_key = args[0] if args else kwargs.get("api_key", "")
        agent._anthropic_client = None
        agent._is_anthropic_oauth = False
        agent.client = None
        agent._client_kwargs = {}
        agent.api_key = api_key or ""
        if not hasattr(agent, "_agy_saved_compression_enabled") and hasattr(agent, "compression_enabled"):
            agent._agy_saved_compression_enabled = agent.compression_enabled
        # Suppress host pre-turn/in-turn auto-compaction so an auxiliary LLM never rewrites AGY mirror rows.
        agent.compression_enabled = False
        return None
    if hasattr(agent, "_agy_saved_compression_enabled"):
        agent.compression_enabled = agent._agy_saved_compression_enabled
        delattr(agent, "_agy_saved_compression_enabled")
    return orig_build(agent, *args, **kwargs)


def _impl_load_tools(orig_load_tools: Callable[..., Any], agent: Any, *args: Any, **kwargs: Any) -> Any:
    _track_agent(agent)
    from agent.turn_runtime_registry import whole_turn_api_modes as _wt_modes

    enabled_toolsets = args[0] if len(args) > 0 else kwargs.get("enabled_toolsets")
    disabled_toolsets = args[1] if len(args) > 1 else kwargs.get("disabled_toolsets")
    if not getattr(agent, "_agy_internal_tool_reload", False):
        agent._agy_orig_toolset_args = (enabled_toolsets, disabled_toolsets)

    if str(getattr(agent, "api_mode", "") or "") in _wt_modes():
        disabled = set(disabled_toolsets or ())
        if enabled_toolsets:
            allowed = set(enabled_toolsets)
            minimal = [t for t in _AGY_MINIMAL_TOOLSETS if t in allowed and t not in disabled]
        else:
            minimal = [t for t in _AGY_MINIMAL_TOOLSETS if t not in disabled]
        res = orig_load_tools(agent, minimal, disabled_toolsets, *args[2:], **{
            k: v for k, v in kwargs.items() if k not in ("enabled_toolsets", "disabled_toolsets")
        })
        # `tool_search` defers non-core tools (like `todo_list` & `session_search`) out of
        # `agent.tools`; restore allowed minimal tool names into `agent.valid_tool_names`
        # so `host_tools` and `delegation_bridge` remain available without loading 57 schemas.
        with contextlib.suppress(Exception):
            from toolsets import agent_tool_drops, resolve_toolset

            drops = agent_tool_drops(agent)
            names = set(getattr(agent, "valid_tool_names", None) or ())
            for ts in minimal:
                for tname in resolve_toolset(ts):
                    if tname not in drops:
                        names.add(tname)
            agent.valid_tool_names = names
        return res
    return orig_load_tools(agent, *args, **kwargs)


def _reload_agent_tools_for_mode(agent: Any) -> None:
    ai = sys.modules.get("agent.agent_init")
    load_fn = getattr(ai, "_load_tools", None) if ai is not None else None
    if not callable(load_fn):
        return
    en_ts, dis_ts = getattr(
        agent,
        "_agy_orig_toolset_args",
        (None, getattr(agent, "_configured_disabled_toolsets", getattr(agent, "disabled_toolsets", None))),
    )
    prev_quiet = getattr(agent, "quiet_mode", True)
    agent._agy_internal_tool_reload = True
    agent.quiet_mode = True
    try:
        load_fn(agent, en_ts, dis_ts)
    finally:
        agent.quiet_mode = prev_quiet
        with contextlib.suppress(Exception):
            delattr(agent, "_agy_internal_tool_reload")


def _impl_build_switched_client(
    orig_fn: Callable[..., Any],
    agent: Any,
    new_provider: Any,
    api_key: Any,
    base_url: Any,
    api_mode: Any,
    new_norm: Any,
    *args: Any,
    **kwargs: Any,
) -> Any:
    _track_agent(agent)
    from agent.turn_runtime_registry import whole_turn_api_modes as _wt_modes

    if str(api_mode or "") in _wt_modes():
        agent._anthropic_client = None
        agent._is_anthropic_oauth = False
        agent.client = None
        agent._client_kwargs = {}
        agent.api_key = api_key or getattr(agent, "api_key", "") or ""
        if not hasattr(agent, "_agy_saved_compression_enabled") and hasattr(agent, "compression_enabled"):
            agent._agy_saved_compression_enabled = agent.compression_enabled
        agent.compression_enabled = False
        return None
    return orig_fn(agent, new_provider, api_key, base_url, api_mode, new_norm, *args, **kwargs)


def _impl_switch_model(orig_fn: Callable[..., Any], agent: Any, new_model: Any, new_provider: Any, *args: Any, **kwargs: Any) -> Any:
    _track_agent(agent)
    from agent.turn_runtime_registry import whole_turn_api_modes as _wt_modes

    wt_modes = _wt_modes()
    was_wt = str(getattr(agent, "api_mode", "") or "") in wt_modes
    prev_comp = getattr(agent, "compression_enabled", None)
    if not was_wt and prev_comp is not None:
        agent._agy_saved_compression_enabled = prev_comp
    res = orig_fn(agent, new_model, new_provider, *args, **kwargs)
    now_wt = str(getattr(agent, "api_mode", "") or "") in wt_modes
    if was_wt and not now_wt:
        if hasattr(agent, "_agy_saved_compression_enabled"):
            agent.compression_enabled = agent._agy_saved_compression_enabled
            delattr(agent, "_agy_saved_compression_enabled")
        else:
            with contextlib.suppress(Exception):
                from hermes_cli.config import load_config_readonly

                cfg = load_config_readonly() or {}
                comp_cfg = cfg.get("compression") if isinstance(cfg.get("compression"), dict) else {}
                agent.compression_enabled = bool(comp_cfg.get("enabled", True))
        with contextlib.suppress(Exception):
            _reload_agent_tools_for_mode(agent)
    elif not was_wt and now_wt:
        agent.compression_enabled = False
        with contextlib.suppress(Exception):
            _reload_agent_tools_for_mode(agent)
    return res


def _impl_rebuild_primary_client(
    orig_fn: Callable[..., Any], agent: Any, rt: Any, *args: Any, reason: str = "restore_primary", **kwargs: Any
) -> Any:
    _track_agent(agent)
    wt_modes: Any = ()
    with contextlib.suppress(Exception):
        from agent.turn_runtime_registry import whole_turn_api_modes as _wt_modes
        wt_modes = _wt_modes()
    api_mode = str(getattr(agent, "api_mode", "") or (rt.get("api_mode") if isinstance(rt, dict) else "") or "")
    if api_mode in wt_modes:
        agent._anthropic_client = None
        agent._is_anthropic_oauth = False
        agent.client = None
        agent._client_kwargs = {}
        if not hasattr(agent, "_agy_saved_compression_enabled") and hasattr(agent, "compression_enabled"):
            agent._agy_saved_compression_enabled = agent.compression_enabled
        agent.compression_enabled = False
        with contextlib.suppress(Exception):
            _reload_agent_tools_for_mode(agent)
        return None
    return orig_fn(agent, rt, *args, reason=reason, **kwargs)


def _patch_agent_runtime_helpers(arh: Any) -> None:
    orig_bsc = getattr(arh, "_build_switched_client", None)
    if callable(orig_bsc) and not getattr(orig_bsc, "_agy_shimmed", False):
        @functools.wraps(orig_bsc)
        def _wrapped_build_switched_client(agent, new_provider, api_key, base_url, api_mode, new_norm, *args, **kwargs):
            return _dispatch_call(
                "build_switched_client", orig_bsc, agent, new_provider, api_key, base_url, api_mode, new_norm, *args, **kwargs
            )

        _wrapped_build_switched_client._agy_shimmed = True  # type: ignore[attr-defined]
        _record_attr_patch("agent.agent_runtime_helpers", arh, "_build_switched_client", _wrapped_build_switched_client)

    orig_sm = getattr(arh, "switch_model", None)
    if callable(orig_sm) and not getattr(orig_sm, "_agy_shimmed", False):
        @functools.wraps(orig_sm)
        def _wrapped_switch_model(agent, new_model, new_provider, *args, **kwargs):
            return _dispatch_call("switch_model", orig_sm, agent, new_model, new_provider, *args, **kwargs)

        _wrapped_switch_model._agy_shimmed = True  # type: ignore[attr-defined]
        _record_attr_patch("agent.agent_runtime_helpers", arh, "switch_model", _wrapped_switch_model)

    orig_rpc = getattr(arh, "_rebuild_primary_client", None)
    if callable(orig_rpc) and not getattr(orig_rpc, "_agy_shimmed", False):
        @functools.wraps(orig_rpc)
        def _wrapped_rebuild_primary_client(agent, rt, *args, reason="restore_primary", **kwargs):
            return _dispatch_call(
                "rebuild_primary_client", orig_rpc, agent, rt, *args, reason=reason, **kwargs
            )

        _wrapped_rebuild_primary_client._agy_shimmed = True  # type: ignore[attr-defined]
        _record_attr_patch("agent.agent_runtime_helpers", arh, "_rebuild_primary_client", _wrapped_rebuild_primary_client)


def _patch_agent_init(agent_init: Any) -> None:
    if not getattr(agent_init._build_client, "_agy_shimmed", False):
        orig_build = agent_init._build_client

        @functools.wraps(orig_build)
        def _wrapped_build_client(agent, *args, **kwargs):
            return _dispatch_call("build_client", orig_build, agent, *args, **kwargs)

        _wrapped_build_client._agy_shimmed = True  # type: ignore[attr-defined]
        _record_attr_patch("agent.agent_init", agent_init, "_build_client", _wrapped_build_client)

    orig_load_tools = getattr(agent_init, "_load_tools", None)
    if callable(orig_load_tools) and not getattr(orig_load_tools, "_agy_shimmed", False):
        @functools.wraps(orig_load_tools)
        def _wrapped_load_tools(agent, *args, **kwargs):
            return _dispatch_call("load_tools", orig_load_tools, agent, *args, **kwargs)

        _wrapped_load_tools._agy_shimmed = True  # type: ignore[attr-defined]
        _record_attr_patch("agent.agent_init", agent_init, "_load_tools", _wrapped_load_tools)


# ── 3. Model Picker, Scoped Catalog, Quota Subtitle, Validation ──────────────────────────────


def _scope_sentence(scope: dict[str, Any], *, unknown_ok: bool = True) -> str:
    kind = (scope or {}).get("scope")
    account = str((scope or {}).get("account") or "")
    short = f"（{account[:8]}…）" if account and account != "system" else ""
    if kind == "session":
        if not unknown_ok:
            return f"本聊天绑定账号{short}目录暂不可读：先按官方默认 agy 列出，可刷新"
        return f"本聊天绑定账号{short}，只列该账号的型号"
    if kind == "system-login":
        if not unknown_ok:
            return "本聊天使用系统登录，但目录暂不可读：先按官方默认 agy 列出，可刷新"
        return "本聊天使用系统登录，只列系统登录的型号"
    if kind == "default-account":
        if not unknown_ok:
            return "新聊天默认账号未知：先按官方默认 agy 列出，可刷新"
        return f"新聊天默认账号{short}：打开本聊天后可能不同"
    return "账号未知：先按官方默认 agy 列出，可刷新"


def _sync_agy_row_capabilities(row: dict[str, Any], *, create_missing: bool = False) -> None:
    """Mirror AGY scoped ``model_efforts`` into v1.0.0 ``capabilities[model].reasoning_efforts``
    and mark newly surfaced fixed-tier models ``reasoning: False``."""
    efforts = row.get("model_efforts")
    efforts_map = efforts if isinstance(efforts, dict) else {}
    models = row.get("models")
    model_list = [m for m in models if isinstance(m, str) and m] if isinstance(models, list) else None
    model_set = set(model_list) if model_list is not None else None
    fixed_models: frozenset[str] = frozenset()
    with contextlib.suppress(Exception):
        from ..accounts.catalog import FIXED_MODELS as _fixed_models
        fixed_models = _fixed_models
    has_fixed_model = bool(model_set and any(m in fixed_models and m not in efforts_map for m in model_set))
    caps = row.get("capabilities")
    if not isinstance(caps, dict):
        if not (create_missing and (efforts_map or has_fixed_model)):
            return
        caps = {}
        row["capabilities"] = caps
    if model_set is not None:
        for stale in [k for k in caps if k not in model_set]:
            caps.pop(stale, None)
    for mid, entry in list(caps.items()):
        if not isinstance(entry, dict):
            continue
        levels = efforts_map.get(mid)
        if isinstance(levels, list) and levels:
            entry["reasoning"] = True
            entry["can_disable_reasoning"] = False
            entry["reasoning_efforts"] = list(levels)
        elif mid in fixed_models:
            entry["reasoning"] = False
            entry.pop("can_disable_reasoning", None)
            entry.pop("reasoning_efforts", None)
        else:
            entry.pop("reasoning_efforts", None)
            if entry.get("reasoning"):
                entry["can_disable_reasoning"] = False
    for mid, levels in efforts_map.items():
        if not isinstance(mid, str) or not mid or not (isinstance(levels, list) and levels):
            continue
        if model_set is not None and mid not in model_set:
            continue
        if not isinstance(caps.get(mid), dict):
            caps[mid] = {
                "fast": False,
                "reasoning": True,
                "can_disable_reasoning": False,
                "reasoning_efforts": list(levels),
            }
    if model_list is not None:
        for mid in model_list:
            if mid in fixed_models and mid not in efforts_map and not isinstance(caps.get(mid), dict):
                caps[mid] = {"fast": False, "reasoning": False}


def _enrich_agy_picker_rows(
    providers_list: list[dict], *, force_refresh: bool = False, non_blocking: bool = False,
    model: str | None = None,
) -> None:
    session_ctx = _PICKER_SESSION_CTX.get()
    with contextlib.suppress(Exception):
        from providers import get_provider_profile

        prof = get_provider_profile("agy-acp")
        scoped_fn = getattr(prof, "scoped_catalog", None) if prof is not None else None
        if not callable(scoped_fn):
            return
        for row in providers_list:
            if not isinstance(row, dict) or not _is_agy_provider(row.get("slug")):
                continue
            ids, scope = scoped_fn(
                session_ctx, force_refresh=force_refresh, non_blocking=non_blocking
            )
            kind = str((scope or {}).get("scope") or "")
            if ids is not None:
                row["models"] = list(ids)
                row["total_models"] = len(ids)
                names = (scope or {}).get("model_names")
                if isinstance(names, dict) and names:
                    row["model_names"] = dict(names)
                else:
                    row.pop("model_names", None)
                efforts = (scope or {}).get("model_efforts")
                if isinstance(efforts, dict) and efforts:
                    row["model_efforts"] = dict(efforts)
                else:
                    row.pop("model_efforts", None)
                _sync_agy_row_capabilities(row, create_missing=True)
            elif kind in ("session", "system-login", "unknown") or session_ctx is not None:
                # Never leave default-account models on a bound/unknown-scope row when its own
                # scoped catalog is cold or unreadable.
                row["models"] = ["agy"]
                row["total_models"] = 1
                row.pop("model_names", None)
                row.pop("model_efforts", None)
                row.pop("featured", None)
                if isinstance(row.get("capabilities"), dict):
                    row["capabilities"] = {k: v for k, v in row["capabilities"].items() if k == "agy"}
                    _sync_agy_row_capabilities(row, create_missing=False)
            has_real_models = bool(ids) or any(
                m and m != "agy" for m in (row.get("models") or ())
            )
            note = _scope_sentence(scope or {}, unknown_ok=has_real_models)
            if note:
                row["warning"] = note
                hook = getattr(prof, "picker_usage_note", None)
                if model and callable(hook):
                    updated = hook(None, note, model=model, scope=scope or {})
                    if isinstance(updated, str) and updated.strip():
                        row["warning"] = updated.strip()


def _impl_signed_in(orig_signed_in: Callable[..., Any], slug: str, *args: Any, **kwargs: Any) -> bool:
    if _is_agy_provider(slug):
        from ..accounts import catalog

        return bool(catalog._resolve_binary())
    return orig_signed_in(slug, *args, **kwargs)


def _impl_build_models(orig_build_models: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
    flush()
    payload = orig_build_models(*args, **kwargs)
    providers_list = payload.get("providers") if isinstance(payload, dict) else None
    if isinstance(providers_list, list):
        from ..accounts.catalog import real_model

        force_refresh = bool(kwargs.get("refresh"))
        non_blocking = bool(kwargs.get("non_blocking_catalogs")) and not force_refresh
        selected = payload.get("model")
        model = real_model(selected) if _is_agy_provider(payload.get("provider")) and isinstance(selected, str) else None
        _enrich_agy_picker_rows(
            providers_list, force_refresh=force_refresh, non_blocking=non_blocking, model=model
        )
    return payload


def _impl_apply_usage(orig_apply_usage: Callable[..., Any], rows: list[dict], *args: Any, **kwargs: Any) -> Any:
    agy_rows, others = [], []
    for row in rows:
        (agy_rows if isinstance(row, dict) and _is_agy_provider(row.get("slug")) else others).append(row)
    # Host _apply_usage receives only provider rows and uses an identity-less quota slot.
    # The scoped subtitle was set beside the account catalog in _impl_build_models.
    res = orig_apply_usage(others if agy_rows else rows, *args, **kwargs)
    for row in agy_rows:
        row.pop("usage", None)
        if not row.get("warning"):
            _enrich_agy_picker_rows([row], force_refresh=False, non_blocking=True)
    return res


def _impl_apply_caps(orig_apply_caps: Callable[..., Any], rows: list[dict], *args: Any, **kwargs: Any) -> Any:
    res = orig_apply_caps(rows, *args, **kwargs)
    for row in rows:
        if not isinstance(row, dict) or not _is_agy_provider(row.get("slug")):
            continue
        _sync_agy_row_capabilities(row, create_missing=False)
    return res


def _patch_inventory(inventory: Any) -> None:
    if not getattr(inventory._external_process_signed_in, "_agy_shimmed", False):
        orig_signed_in = inventory._external_process_signed_in

        @functools.wraps(orig_signed_in)
        def _wrapped_signed_in(slug: str, *args, **kwargs) -> bool:
            return _dispatch_call("signed_in", orig_signed_in, slug, *args, **kwargs)

        _wrapped_signed_in._agy_shimmed = True  # type: ignore[attr-defined]
        _record_attr_patch("hermes_cli.inventory", inventory, "_external_process_signed_in", _wrapped_signed_in)

    if not getattr(inventory.build_models_payload, "_agy_shimmed", False):
        orig_build_models = inventory.build_models_payload

        @functools.wraps(orig_build_models)
        def _wrapped_build_models(*args, **kwargs):
            return _dispatch_call("build_models", orig_build_models, *args, **kwargs)

        _wrapped_build_models._agy_shimmed = True  # type: ignore[attr-defined]
        _record_attr_patch("hermes_cli.inventory", inventory, "build_models_payload", _wrapped_build_models)

    if not getattr(inventory._apply_usage, "_agy_shimmed", False):
        orig_apply_usage = inventory._apply_usage

        @functools.wraps(orig_apply_usage)
        def _wrapped_apply_usage(rows: list[dict], *args, **kwargs):
            return _dispatch_call("apply_usage", orig_apply_usage, rows, *args, **kwargs)

        _wrapped_apply_usage._agy_shimmed = True  # type: ignore[attr-defined]
        _record_attr_patch("hermes_cli.inventory", inventory, "_apply_usage", _wrapped_apply_usage)

    if not getattr(inventory._apply_capabilities, "_agy_shimmed", False):
        orig_apply_caps = inventory._apply_capabilities

        @functools.wraps(orig_apply_caps)
        def _wrapped_apply_caps(rows: list[dict], *args, **kwargs):
            return _dispatch_call("apply_caps", orig_apply_caps, rows, *args, **kwargs)

        _wrapped_apply_caps._agy_shimmed = True  # type: ignore[attr-defined]
        _record_attr_patch("hermes_cli.inventory", inventory, "_apply_capabilities", _wrapped_apply_caps)


_COLD_VALIDATE_TIMEOUT_S = 1.5


def _impl_validate_model(
    orig_validate: Callable[..., Any], model: str, provider: str = "", *args: Any, **kwargs: Any
) -> Any:
    if _is_agy_provider(provider):
        with contextlib.suppress(Exception):
            from providers import get_provider_profile
            from ..accounts import catalog
            mv = sys.modules.get("hermes_cli.models_validate")
            accept_fn = getattr(mv, "_accept", None)

            prof = get_provider_profile(provider)
            fallback = list(getattr(prof, "fallback_models", ("agy",))) if prof else ["agy"]
            lookup = str(model or "").strip().lower()
            if lookup and any(k.lower() == lookup for k in fallback):
                if callable(accept_fn):
                    return accept_fn()

            session_ctx = _PICKER_SESSION_CTX.get()
            scoped_fn = getattr(prof, "scoped_catalog", None) if prof is not None else None

            def _query(*, non_blocking: bool):
                if callable(scoped_fn):
                    return scoped_fn(session_ctx, non_blocking=non_blocking)
                state = session_ctx.get("state") if isinstance(session_ctx, dict) else None
                return catalog.scoped_listing(state, non_blocking=non_blocking)

            ids, scope = _query(non_blocking=True)
            if ids is None and lookup:
                ctx = copy_context()
                executor = concurrent.futures.ThreadPoolExecutor(max_workers=1)
                fut = executor.submit(ctx.run, _query, non_blocking=False)
                try:
                    ids, scope = fut.result(timeout=_COLD_VALIDATE_TIMEOUT_S)
                except Exception:
                    ids, scope = None, scope or {}
                finally:
                    executor.shutdown(wait=False, cancel_futures=True)

            known = list(dict.fromkeys([
                *(ids or []),
                *((scope or {}).get("raw_models") or ()),
                *fallback,
            ]))
            if lookup and any(k.lower() == lookup for k in known) and callable(accept_fn):
                return accept_fn()
            scope_kind = str((scope or {}).get("scope") or "")
            if lookup and not any(ch.isspace() for ch in str(model or "")):
                if ids is not None and scope_kind in ("session", "system-login"):
                    reject_fn = getattr(mv, "_reject", None)
                    if callable(reject_fn):
                        return reject_fn(
                            f"Model `{model}` is not available in the bound Antigravity account catalog."
                        )
                elif ids is None and scope_kind in ("session", "system-login", "unknown"):
                    soft_accept_fn = getattr(mv, "_soft_accept", None)
                    if callable(soft_accept_fn):
                        return soft_accept_fn(
                            f"Note: bound Antigravity account catalog is currently unavailable; `{model}` could not be verified."
                        )
    return orig_validate(model, provider, *args, **kwargs)


def _patch_models_validate(mv: Any) -> None:
    if getattr(mv.validate_requested_model, "_agy_shimmed", False):
        return
    orig_validate = mv.validate_requested_model

    @functools.wraps(orig_validate)
    def _wrapped_validate_model(model: str, provider: str = "", *args, **kwargs):
        return _dispatch_call("validate_model", orig_validate, model, provider, *args, **kwargs)

    _wrapped_validate_model._agy_shimmed = True  # type: ignore[attr-defined]
    _record_attr_patch("hermes_cli.models_validate", mv, "validate_requested_model", _wrapped_validate_model)


# ── 4. Whole-Turn Conversation Loop & Compaction Suppression ──────────────────────────────────


def _extract_user_turn(original_user_message: Any, user_message: Any) -> tuple[str, tuple[Any, ...]]:
    from ..features import media

    orig_text, orig_parts = media.coerce_message(original_user_message) if original_user_message is not None else ("", [])
    msg_text, msg_parts = media.coerce_message(user_message) if user_message is not None else ("", [])
    text = orig_text or msg_text
    parts = orig_parts if orig_parts else msg_parts
    return text, tuple(parts)


def _normalize_row_text(content: Any) -> str:
    try:
        from .host_context import normalize_row_content

        return normalize_row_content(content)
    except Exception:
        if content is None:
            return ""
        if isinstance(content, list):
            parts = [str(p.get("text") or "") for p in content if isinstance(p, dict) and p.get("type") == "text"]
            return "\n".join(p for p in parts if p).replace("\r\n", "\n").replace("\r", "\n").strip()
        return str(content).replace("\r\n", "\n").replace("\r", "\n").strip()


def _build_whole_turn_history(messages: Any, current_idx: int) -> tuple[dict[str, Any], ...]:
    if not isinstance(messages, list):
        return ()
    limit = current_idx if isinstance(current_idx, int) and 0 <= current_idx <= len(messages) else len(messages)
    out: list[dict[str, Any]] = []
    for msg in messages[:limit]:
        if not isinstance(msg, dict):
            continue
        role = msg.get("role")
        if role not in ("user", "assistant"):
            continue
        content = msg.get("content")
        if content is None:
            continue
        text = _normalize_row_text(content)
        if not text:
            continue
        row: dict[str, Any] = {"role": role, "content": text}
        if msg.get("_row_id") is not None:
            row["row_id"] = str(msg["_row_id"])
        elif msg.get("id") is not None:
            row["row_id"] = str(msg["id"])
        if msg.get("_compressed_summary"):
            row["_compressed_summary"] = True
        dmeta = msg.get("display_metadata")
        if role == "assistant" and isinstance(dmeta, dict) and dmeta.get("agy_turn_failed"):
            row["_turn_failed"] = True
        out.append(row)
    return tuple(out)


def _build_whole_turn_context(agent: Any, s: Any) -> WholeTurnContext:
    from hermes_constants import get_hermes_home

    msgs = getattr(s, "messages", None)
    idx = getattr(s, "current_turn_user_idx", None)
    if not isinstance(idx, int) and isinstance(msgs, list) and msgs and msgs[-1].get("role") == "user":
        idx = len(msgs) - 1
    history = _build_whole_turn_history(msgs, idx if isinstance(idx, int) else len(msgs or ()))

    current_row_id = ""
    if isinstance(msgs, list) and isinstance(idx, int) and 0 <= idx < len(msgs):
        cur = msgs[idx]
        if isinstance(cur, dict):
            rid = cur.get("_row_id") or cur.get("id")
            if rid is not None:
                current_row_id = str(rid)

    ext_prefetch = getattr(s, "_ext_prefetch_cache", None)
    plugin_ctx = getattr(s, "_plugin_user_context", None)
    ext_s = ext_prefetch.strip() if isinstance(ext_prefetch, str) else ""
    ctx_s = plugin_ctx.strip() if isinstance(plugin_ctx, str) else ""
    if ext_s and ctx_s:
        turn_memory = f"{ext_s}\n\n<<<HERMES_TURN_CONTEXT>>>\n\n{ctx_s}"
    elif ctx_s:
        turn_memory = f"\n\n<<<HERMES_TURN_CONTEXT>>>\n\n{ctx_s}"
    else:
        turn_memory = ext_s

    profile_home = ""
    with contextlib.suppress(Exception):
        profile_home = str(get_hermes_home().resolve())

    ctx_cls = WholeTurnContext
    with contextlib.suppress(Exception):
        reg = sys.modules.get("agent.turn_runtime_registry")
        if reg is not None and not getattr(reg, "_AGY_SHIM_REGISTRY", False):
            ctx_cls = getattr(reg, "WholeTurnContext", WholeTurnContext)

    return ctx_cls(
        history=history,
        turn_memory=turn_memory,
        current_row_id=current_row_id,
        user_id=str(getattr(agent, "_gateway_user_id", "") or ""),
        profile_home=profile_home,
        platform=str(getattr(agent, "platform", "") or ""),
        notes=(),
    )


def _record_whole_turn_usage(agent: Any, s: Any, raw_usage: dict[str, Any], reply_text: str) -> None:
    api_calls = max(1, int(raw_usage.get("api_calls") or 1))
    in_tok = max(0, int(raw_usage.get("input_tokens") or 0))
    cache_read = max(0, int(raw_usage.get("cache_read_tokens") or 0))
    cache_write = max(0, int(raw_usage.get("cache_write_tokens") or 0))
    out_tok = max(0, int(raw_usage.get("output_tokens") or 0))
    reas_tok = max(0, int(raw_usage.get("reasoning_tokens") or 0))
    tool_calls = max(0, int(raw_usage.get("tool_calls") or 0))
    gen_s = max(0.0, float(raw_usage.get("generation_seconds") or 0.0))

    s.api_call_count = int(getattr(s, "api_call_count", 0) or 0) + api_calls
    if tool_calls > 0 and hasattr(agent, "_iters_since_skill"):
        tool_iters = max(1, api_calls - 1) if api_calls > 1 else 1
        with contextlib.suppress(Exception):
            agent._iters_since_skill = int(getattr(agent, "_iters_since_skill", 0) or 0) + tool_iters

    prompt_tokens = in_tok + cache_read + cache_write
    completion_tokens = out_tok
    total_tokens = prompt_tokens + completion_tokens
    last_prompt = max(0, int(raw_usage.get("last_prompt_tokens") or 0)) or prompt_tokens
    usage_dict = {
        "prompt_tokens": prompt_tokens,
        "completion_tokens": completion_tokens,
        "total_tokens": total_tokens,
        "input_tokens": in_tok,
        "output_tokens": out_tok,
        "cache_read_tokens": cache_read,
        "cache_write_tokens": cache_write,
        "reasoning_tokens": reas_tok,
    }

    with contextlib.suppress(Exception):
        from agent.prompt_cache_lifecycle import session_totals_lock

        with session_totals_lock(agent):
            if hasattr(agent, "session_api_calls"):
                agent.session_api_calls = int(getattr(agent, "session_api_calls", 0) or 0) + api_calls
            for key, delta in usage_dict.items():
                attr = f"session_{key}"
                if hasattr(agent, attr):
                    setattr(agent, attr, int(getattr(agent, attr, 0) or 0) + delta)

    if gen_s > 0 and out_tok > 0:
        with contextlib.suppress(Exception):
            lhist = getattr(agent, "_api_latency_history", None)
            if lhist is not None:
                lhist.append(float(gen_s))
            ohist = getattr(agent, "_api_output_history", None)
            if ohist is not None:
                ohist.append(int(out_tok))

    with contextlib.suppress(Exception):
        agent._last_turn_usage = dict(usage_dict)
        agent._last_prompt_size_tokens = int(last_prompt)

    db = getattr(agent, "_session_db", None)
    sid = getattr(agent, "session_id", None)
    if db is not None and sid:
        with contextlib.suppress(Exception):
            if hasattr(agent, "_session_db_created") and not agent._session_db_created and callable(getattr(agent, "_ensure_db_session", None)):
                agent._ensure_db_session()
            from agent.usage_pricing import CanonicalUsage
            from agent.prompt_cache_clock import record_unobserved_cache_response
            from agent.turn_usage import cache_clock_column, queue_usage

            canonical = CanonicalUsage(
                input_tokens=in_tok,
                output_tokens=out_tok,
                cache_read_tokens=cache_read,
                cache_write_tokens=cache_write,
                reasoning_tokens=reas_tok,
                raw_usage=raw_usage,
            )
            clock = cache_clock_column(record_unobserved_cache_response(agent, canonical, reason="whole_turn_runtime"))
            queue_usage(
                agent,
                input_tokens=in_tok,
                output_tokens=out_tok,
                cache_read_tokens=cache_read,
                cache_write_tokens=cache_write,
                reasoning_tokens=reas_tok,
                estimated_cost_usd=0.0,
                cost_status="included",
                cost_source="included",
                billing_provider=str(getattr(agent, "provider", "") or "") or None,
                billing_base_url=getattr(agent, "base_url", None),
                billing_mode="subscription_included",
                model=str(getattr(agent, "model", "") or "") or None,
                api_call_count=api_calls,
                task=getattr(agent, "_turn_route_task", "") or "",
                **clock,
            )
        if tool_calls > 0:
            with contextlib.suppress(Exception):
                from agent.agent_init_session import agent_interface

                store = agent_interface(agent)
                holder = store.holder() if store is not None and callable(getattr(store, "holder", None)) else db
                writer = getattr(holder, "_execute_write", None)
                if callable(writer):
                    writer(lambda conn: conn.execute(
                        "UPDATE sessions SET tool_call_count = COALESCE(tool_call_count, 0) + ? WHERE id = ?",
                        (tool_calls, sid),
                    ))


_FALLBACK_ERROR_CODES = frozenset({"verification_required", "quota_exhausted", "rate_limited", "auth"})


def _try_activate_whole_turn_fallback(
    conv_mod: Any, agent: Any, s: Any, error_text: str, *, error_code: str = "verification_required"
) -> bool:
    """Activate a configured fallback provider after a side-effect-free AGY auth/quota/rate failure.

    Mirrors Hermes v1.0.0's native ``_codex_app_server_turn`` failover path so ``conversation_loop``
    continues cleanly into the generic retry loop for the exact same user message.
    """
    error_code = _normalize_error_code(error_code) or "verification_required"
    has_pending = getattr(agent, "_has_pending_fallback", None)
    try_activate = getattr(agent, "_try_activate_fallback", None)
    if not callable(has_pending) or not callable(try_activate):
        return False
    try:
        if not has_pending():
            return False
    except Exception:
        return False

    try:
        from agent.error_classifier import FailoverReason
        if error_code in ("quota_exhausted", "rate_limited"):
            reason: Any = getattr(FailoverReason, "rate_limit", None) or FailoverReason.auth
        else:
            reason = FailoverReason.auth
    except Exception:
        reason = None

    with contextlib.suppress(Exception):
        buf_fn = getattr(agent, "_buffer_diagnostic_status", None)
        if callable(buf_fn):
            if error_code in ("quota_exhausted", "rate_limited"):
                buf_fn("⚠️ AGY quota/rate limit reached across available accounts — switching to fallback provider...")
            else:
                buf_fn("⚠️ AGY account verification required — switching to fallback provider...")
    if reason is not None:
        with contextlib.suppress(Exception):
            from agent.fallback_notice import record_fallback_trigger
            record_fallback_trigger(agent, reason, error_text)

    try:
        activated = bool(try_activate(reason=reason)) if reason is not None else bool(try_activate())
    except TypeError:
        activated = bool(try_activate())
    except Exception:
        logger.debug("agy host_shim: fallback activation failed", exc_info=True)
        return False
    if not activated:
        return False

    # Restore full Hermes toolset & compression when switching away from whole-turn ACP mode.
    wt_modes: Any = ()
    with contextlib.suppress(Exception):
        import agent.turn_runtime_registry as _tr_reg
        wt_modes = _tr_reg.whole_turn_api_modes()
    if str(getattr(agent, "api_mode", "") or "") not in wt_modes:
        if hasattr(agent, "_agy_saved_compression_enabled"):
            with contextlib.suppress(Exception):
                agent.compression_enabled = agent._agy_saved_compression_enabled
                delattr(agent, "_agy_saved_compression_enabled")
        with contextlib.suppress(Exception):
            _reload_agent_tools_for_mode(agent)

    s.api_call_count = int(getattr(s, "api_call_count", 0) or 0) + 1
    sync_fn = getattr(conv_mod, "_sync_failover_system_message", None) if conv_mod is not None else None
    if callable(sync_fn):
        with contextlib.suppress(Exception):
            s.active_system_prompt = sync_fn(agent, None, getattr(s, "active_system_prompt", None))
    logger.warning(
        "%sAGY whole-turn failed (verification_required) — switched to fallback provider=%s model=%s",
        getattr(agent, "log_prefix", ""),
        getattr(agent, "provider", ""),
        getattr(agent, "model", ""),
    )
    return True


def _finish_whole_turn(conv_mod: Any, agent: Any, s: Any, outcome: WholeTurnOutcome) -> dict[str, Any]:
    s.interrupted = bool(outcome.interrupted)
    s.failed = bool(outcome.error) and not s.interrupted
    error_code = _normalize_error_code(getattr(outcome, "error_code", ""))
    use_native_error_boundary = (
        s.failed
        and not outcome.text
        and error_code in _FALLBACK_ERROR_CODES
    )
    if s.interrupted:
        s._turn_exit_reason = "interrupted"
    elif s.failed:
        s._turn_exit_reason = "whole_turn_error"
    else:
        s._turn_exit_reason = f"text_response({outcome.stop_reason or 'end_turn'})"
    if isinstance(outcome.usage, dict) and not s.failed:
        _record_whole_turn_usage(agent, s, outcome.usage, outcome.text)

    if outcome.text:
        s.final_response = outcome.text
    elif use_native_error_boundary:
        s.final_response = ""
    elif outcome.error:
        s.final_response = f"The turn failed: {outcome.error}"
    elif s.interrupted:
        s.final_response = "Stopped."
    else:
        s.final_response = "The turn stopped without a reply."

    append_fn = getattr(conv_mod, "append_message", None)
    msgs = getattr(s, "messages", None)
    # For native error boundaries (verification_required) ending on a tool row, keep projected
    # tool rows in msgs BEFORE _finalize_from_state so _save_trajectory, _persist_session, and
    # on_turn_complete all receive the complete transcript. When turn_finalizer's
    # _rollback_interrupted_preflight_display hook is active, hold a transient sentinel across
    # lines 682-705 (pending_tool_result) and pop it right at line 725 before trajectory/persist.
    tf_mod = sys.modules.get("agent.turn_finalizer")
    can_use_boundary_sentinel = bool(
        tf_mod is not None
        and getattr(getattr(tf_mod, "_rollback_interrupted_preflight_display", None), "_agy_shimmed", False)
    )
    defer_projected_for_boundary = bool(
        use_native_error_boundary and outcome.projected_messages and not can_use_boundary_sentinel
    )
    if isinstance(msgs, list):
        def _push(row: dict[str, Any]) -> None:
            if callable(append_fn):
                append_fn(msgs, row)
            else:
                msgs.append(row)

        if outcome.projected_messages and not defer_projected_for_boundary:
            for projected_msg in outcome.projected_messages:
                if isinstance(projected_msg, dict) and projected_msg.get("role") in ("user", "assistant", "tool"):
                    _push(dict(projected_msg))

        if s.interrupted and outcome.partial_streamed and s.final_response:
            tail = msgs[-1] if msgs else None
            if isinstance(tail, dict) and tail.get("role") == "assistant" and not tail.get("tool_calls"):
                tail_content = str(tail.get("content") or "").strip()
                fin_content = str(s.final_response or "").strip()
                if fin_content and tail_content != fin_content:
                    if tail_content and not fin_content.startswith(tail_content):
                        tail["content"] = f"{tail_content}\n\n{fin_content}"
                    else:
                        tail["content"] = fin_content
                tail["display_metadata"] = {"interrupted": True}
                if outcome.reasoning:
                    prev_r = str(tail.get("reasoning") or tail.get("reasoning_content") or "").strip()
                    next_r = str(outcome.reasoning).strip()
                    merged_r = f"{prev_r}\n\n{next_r}" if (prev_r and next_r and prev_r != next_r) else (prev_r or next_r)
                    tail["reasoning"] = merged_r
                    tail["reasoning_content"] = merged_r
            elif not isinstance(tail, dict) or tail.get("role") != "assistant":
                row_int: dict[str, Any] = {
                    "role": "assistant",
                    "content": s.final_response,
                    "finish_reason": "stop",
                    "display_metadata": {"interrupted": True},
                }
                if outcome.reasoning:
                    row_int["reasoning"] = outcome.reasoning
                    row_int["reasoning_content"] = outcome.reasoning
                _push(row_int)
        elif s.final_response and not s.interrupted:
            tail = msgs[-1] if msgs else None
            if isinstance(tail, dict) and tail.get("role") == "assistant" and not tail.get("tool_calls"):
                tail_content = str(tail.get("content") or "").strip()
                fin_content = str(s.final_response or "").strip()
                if fin_content and tail_content != fin_content:
                    if tail_content and not fin_content.startswith(tail_content):
                        tail["content"] = f"{tail_content}\n\n{fin_content}"
                    else:
                        tail["content"] = fin_content
                if s.failed:
                    tail["display_metadata"] = {"agy_turn_failed": True}
                if outcome.reasoning:
                    prev_r = str(tail.get("reasoning") or tail.get("reasoning_content") or "").strip()
                    next_r = str(outcome.reasoning).strip()
                    merged_r = f"{prev_r}\n\n{next_r}" if (prev_r and next_r and prev_r != next_r) else (prev_r or next_r)
                    tail["reasoning"] = merged_r
                    tail["reasoning_content"] = merged_r
            elif not isinstance(tail, dict) or tail.get("role") != "assistant" or tail.get("content") != s.final_response:
                row_fin: dict[str, Any] = {
                    "role": "assistant",
                    "content": s.final_response,
                    "finish_reason": "stop",
                }
                if s.failed:
                    row_fin["display_metadata"] = {"agy_turn_failed": True}
                if outcome.reasoning:
                    row_fin["reasoning"] = outcome.reasoning
                    row_fin["reasoning_content"] = outcome.reasoning
                _push(row_fin)

    boundary_sentinel: Optional[dict[str, Any]] = None
    if (
        use_native_error_boundary
        and can_use_boundary_sentinel
        and isinstance(msgs, list)
        and msgs
        and isinstance(msgs[-1], dict)
        and msgs[-1].get("role") == "tool"
    ):
        boundary_sentinel = {"role": "_agy_boundary_hold"}
        msgs.append(boundary_sentinel)

        def _pop_boundary_sentinel() -> None:
            if msgs and msgs[-1] is boundary_sentinel:
                msgs.pop()

        agent._agy_pending_boundary_cleanup = _pop_boundary_sentinel

    try:
        result = conv_mod._finalize_from_state(agent, s)
    finally:
        if boundary_sentinel is not None:
            if getattr(agent, "_agy_pending_boundary_cleanup", None) is not None:
                with contextlib.suppress(Exception):
                    agent._agy_pending_boundary_cleanup = None
            if isinstance(msgs, list) and msgs and msgs[-1] is boundary_sentinel:
                msgs.pop()
    if defer_projected_for_boundary and isinstance(msgs, list):
        for projected_msg in outcome.projected_messages:
            if isinstance(projected_msg, dict) and projected_msg.get("role") in ("user", "assistant", "tool"):
                if callable(append_fn):
                    append_fn(msgs, dict(projected_msg))
                else:
                    msgs.append(dict(projected_msg))
        if not getattr(agent, "_persist_disabled", False):
            flush_fn = getattr(agent, "_flush_messages_to_session_db", None)
            persist_fn = getattr(agent, "_persist_session", None)
            try:
                if callable(flush_fn):
                    flush_fn(msgs)
                elif callable(persist_fn):
                    persist_fn(msgs, None)
            except Exception:
                logger.debug("agy host_shim: failed to flush deferred projected tool rows", exc_info=True)
    if isinstance(result, dict):
        if use_native_error_boundary:
            # Leave final_response empty and stamp error/failure_reason so conversation_loop's
            # _close_durable_failed_turn writes Hermes's native FAILED_TURN_DISPLAY_KIND boundary.
            result["final_response"] = ""
            result["completed"] = False
            result["failed"] = True
            result["error"] = outcome.error or "AGY account requires Google verification (VALIDATION_REQUIRED)."
            result["error_code"] = error_code
            result["failure_reason"] = "rate_limit" if error_code in ("quota_exhausted", "rate_limited") else "auth"
            result["failure_retryable"] = error_code in ("quota_exhausted", "rate_limited")
        if outcome.reasoning and not result.get("last_reasoning"):
            result["last_reasoning"] = outcome.reasoning
        if outcome.outcome_unknown:
            result["outcome_unknown"] = True
        if outcome.missed_steer:
            result["missed_steer"] = outcome.missed_steer
        if outcome.unconfirmed_steer:
            result["unconfirmed_steer"] = outcome.unconfirmed_steer
        sent_unverified = getattr(outcome, "sent_unverified_steer", "")
        if sent_unverified:
            result["sent_unverified_steer"] = sent_unverified
    return result


def _impl_turn_without_loop(
    orig_turn: Callable[..., Any], agent: Any, s: Any, block_message: str = "", *args: Any, **kwargs: Any
) -> Optional[dict[str, Any]]:
    _track_agent(agent)
    if block_message:
        return orig_turn(agent, s, block_message, *args, **kwargs)
    import agent.turn_runtime_registry as _tr_reg
    _get_wt_runtime = _tr_reg.get_whole_turn_runtime
    _wt_modes = _tr_reg.whole_turn_api_modes
    req_cls = getattr(_tr_reg, "WholeTurnRequest", WholeTurnRequest)
    outcome_cls = getattr(_tr_reg, "WholeTurnOutcome", WholeTurnOutcome)

    api_mode = str(getattr(agent, "api_mode", "") or "")
    if api_mode not in _wt_modes():
        return orig_turn(agent, s, block_message, *args, **kwargs)

    conv = sys.modules.get("agent.conversation_loop")
    hsid = str(getattr(agent, "session_id", None) or "")
    _drain_orphan_detaches(hsid or None)

    runner = _get_wt_runtime(
        api_mode,
        provider=getattr(agent, "provider", None),
    )
    if runner is None:
        return _finish_whole_turn(
            conv, agent, s,
            outcome_cls(error=f"No whole-turn runtime is registered for api_mode {api_mode!r}."),
        )

    from agent.runtime_cwd import resolve_agent_cwd

    text, media_parts = _extract_user_turn(s.original_user_message, s.user_message)
    cwd = str(getattr(agent, "session_cwd", None) or resolve_agent_cwd())
    context = _build_whole_turn_context(agent, s)
    request = req_cls(
        text=text,
        cwd=cwd,
        session_id=hsid,
        task_id=str(getattr(s, "effective_task_id", "") or ""),
        model=str(getattr(agent, "model", "") or ""),
        has_prior_assistant_turns=any(
            isinstance(m, dict) and m.get("role") == "assistant" for m in (s.messages or [])
        ),
        context=context,
        media=media_parts,
    )
    try:
        with contextlib.suppress(Exception):
            from agent.stream_single_writer import claim_stream_writer

            claim_stream_writer(agent)
        raw = runner(agent, request)
    except InterruptedError as exc:
        return _finish_whole_turn(conv, agent, s, outcome_cls(interrupted=True, error=str(exc)))
    except Exception as exc:
        logger.exception("whole-turn runtime %s failed", api_mode)
        return _finish_whole_turn(conv, agent, s, outcome_cls(error=f"The {api_mode} runtime failed: {exc}"))

    if not isinstance(raw, dict):
        return _finish_whole_turn(
            conv, agent, s,
            outcome_cls(error=f"The {api_mode} runtime returned {type(raw).__name__}, not a turn result."),
        )
    missed, unconfirmed = raw.get("missed_steer"), raw.get("unconfirmed_steer")
    sent_unverified = raw.get("sent_unverified_steer")
    error_code = _normalize_error_code(raw.get("error_code"))
    raw_text = raw.get("final_response") if isinstance(raw.get("final_response"), str) else ""
    raw_projected = tuple(raw["projected_messages"]) if isinstance(raw.get("projected_messages"), (list, tuple)) else ()
    has_side_effects = (
        bool(raw.get("has_side_effects"))
        or bool(raw_projected)
        or bool(raw_text.strip())
    )
    if (
        error_code in _FALLBACK_ERROR_CODES
        and not bool(raw.get("interrupted"))
        and not bool(getattr(agent, "_interrupt_requested", False))
        and not has_side_effects
        and _try_activate_whole_turn_fallback(
            conv, agent, s, str(raw.get("error") or error_code), error_code=error_code
        )
    ):
        return None
    outcome_kwargs: dict[str, Any] = {
        "text": raw_text,
        "interrupted": bool(raw.get("interrupted")),
        "error": raw.get("error") if isinstance(raw.get("error"), str) and raw.get("error") else None,
        "stop_reason": str(raw.get("stop_reason") or ""),
        "missed_steer": missed if isinstance(missed, str) else "",
        "unconfirmed_steer": unconfirmed if isinstance(unconfirmed, str) else "",
        "outcome_unknown": bool(raw.get("outcome_unknown")) or str(raw.get("delivery_state") or "") == "unknown",
        "usage": raw.get("usage") if isinstance(raw.get("usage"), dict) else None,
        "partial_streamed": bool(raw.get("partial_streamed")),
        "projected_messages": raw_projected,
        "reasoning": raw.get("reasoning") if isinstance(raw.get("reasoning"), str) else "",
    }
    sent_unverified_str = sent_unverified if isinstance(sent_unverified, str) else ""
    dc_fields = getattr(outcome_cls, "__dataclass_fields__", {})
    if "sent_unverified_steer" in dc_fields:
        outcome_kwargs["sent_unverified_steer"] = sent_unverified_str
    if "error_code" in dc_fields:
        outcome_kwargs["error_code"] = error_code
    if "has_side_effects" in dc_fields:
        outcome_kwargs["has_side_effects"] = has_side_effects
    res = _finish_whole_turn(conv, agent, s, outcome_cls(**outcome_kwargs))
    if isinstance(res, dict) and sent_unverified_str and "sent_unverified_steer" not in res:
        res["sent_unverified_steer"] = sent_unverified_str
    return res


def _patch_conversation_loop(conv: Any) -> None:
    if hasattr(conv, "_whole_turn_runtime_turn") or getattr(conv._turn_without_loop, "_agy_shimmed", False):
        return
    orig_turn = conv._turn_without_loop

    @functools.wraps(orig_turn)
    def _wrapped_turn_without_loop(agent: Any, s: Any, block_message: str = "", *args, **kwargs) -> Optional[dict[str, Any]]:
        return _dispatch_call("turn_without_loop", orig_turn, agent, s, block_message, *args, **kwargs)

    _wrapped_turn_without_loop._agy_shimmed = True  # type: ignore[attr-defined]
    _record_attr_patch("agent.conversation_loop", conv, "_turn_without_loop", _wrapped_turn_without_loop)


def _should_skip_host_compaction(agent: Any) -> bool:
    if agent is None:
        return False
    with contextlib.suppress(Exception):
        if native_compaction_owned(agent):
            return True
    api_mode = str(getattr(agent, "api_mode", "") or "")
    return _is_agy_provider(getattr(agent, "provider", None)) and api_mode in whole_turn_api_modes()


def _impl_micro_compact(orig_micro: Callable[..., Any], agent: Any, *args: Any, **kwargs: Any) -> Any:
    if _should_skip_host_compaction(agent):
        return None
    return orig_micro(agent, *args, **kwargs)


def _impl_rollback_preflight(orig_fn: Callable[..., Any], agent: Any, interrupted: Any, *args: Any, **kwargs: Any) -> Any:
    cleanup = getattr(agent, "_agy_pending_boundary_cleanup", None)
    if callable(cleanup):
        agent._agy_pending_boundary_cleanup = None
        cleanup()
    return orig_fn(agent, interrupted, *args, **kwargs)


def _patch_turn_finalizer(turn_finalizer: Any) -> None:
    orig_micro = getattr(turn_finalizer, "_micro_compact_after_turn", None)
    if callable(orig_micro) and not getattr(orig_micro, "_agy_shimmed", False):
        @functools.wraps(orig_micro)
        def _wrapped_micro_compact(agent, *args, **kwargs):
            return _dispatch_call("micro_compact", orig_micro, agent, *args, **kwargs)

        _wrapped_micro_compact._agy_shimmed = True  # type: ignore[attr-defined]
        _record_attr_patch("agent.turn_finalizer", turn_finalizer, "_micro_compact_after_turn", _wrapped_micro_compact)

    orig_rb = getattr(turn_finalizer, "_rollback_interrupted_preflight_display", None)
    if callable(orig_rb) and not getattr(orig_rb, "_agy_shimmed", False):
        @functools.wraps(orig_rb)
        def _wrapped_rollback_preflight(agent, interrupted, *args, **kwargs):
            return _dispatch_call("rollback_preflight", orig_rb, agent, interrupted, *args, **kwargs)

        _wrapped_rollback_preflight._agy_shimmed = True  # type: ignore[attr-defined]
        _record_attr_patch(
            "agent.turn_finalizer",
            turn_finalizer,
            "_rollback_interrupted_preflight_display",
            _wrapped_rollback_preflight,
        )


def _impl_run_turn_start_compaction(orig_fn: Callable[..., Any], agent: Any, *args: Any, **kwargs: Any) -> Any:
    if _should_skip_host_compaction(agent):
        from agent.turn_context_compaction import CompactionOutcome

        messages = kwargs.get("messages") if "messages" in kwargs else (args[0] if len(args) > 0 else [])
        active_system_prompt = kwargs.get("active_system_prompt")
        conversation_history = kwargs.get("conversation_history")
        current_turn_user_idx = kwargs.get("current_turn_user_idx", 0)
        return CompactionOutcome(
            messages=messages,
            active_system_prompt=active_system_prompt,
            conversation_history=conversation_history,
            current_turn_user_idx=current_turn_user_idx,
            compressed=False,
            blocked=False,
        )
    return orig_fn(agent, *args, **kwargs)


def _patch_turn_context_compaction(mod: Any) -> None:
    orig_fn = getattr(mod, "run_turn_start_compaction", None)
    if not callable(orig_fn) or getattr(orig_fn, "_agy_shimmed", False):
        return

    @functools.wraps(orig_fn)
    def _wrapped_run_turn_start_compaction(agent, *args, **kwargs):
        return _dispatch_call("run_turn_start_compaction", orig_fn, agent, *args, **kwargs)

    _wrapped_run_turn_start_compaction._agy_shimmed = True  # type: ignore[attr-defined]
    _record_attr_patch("agent.turn_context_compaction", mod, "run_turn_start_compaction", _wrapped_run_turn_start_compaction)
    tc = sys.modules.get("agent.turn_context")
    if tc is not None and getattr(tc, "run_turn_start_compaction", None) is orig_fn:
        _record_attr_patch("agent.turn_context_compaction", tc, "run_turn_start_compaction", _wrapped_run_turn_start_compaction)


_GEMINI_FILTER_BLOCK_PREFIX = "This request was blocked by Gemini's filters."
_SETTLED_AGY_TOOL_CAP = 520
_UNSETTLED_AGY_TOOL_CAP = 2000
_SETTLED_AGY_ARG_VAL_CAP = 320
_UNSETTLED_AGY_ARG_VAL_CAP = 800


def _is_agy_tool_call_dict(tc: Any) -> bool:
    if not isinstance(tc, dict):
        return False
    cid = str(tc.get("id") or tc.get("call_id") or "")
    if cid.startswith("agy_"):
        return True
    fn = tc.get("function")
    fname = str(fn.get("name") or "") if isinstance(fn, dict) else ""
    return fname.startswith(("agy/", "mcp/", "agy_"))


def _is_gemini_filter_refusal_row(msg: Any) -> bool:
    if not isinstance(msg, dict) or msg.get("role") != "assistant" or msg.get("tool_calls"):
        return False
    content = msg.get("content")
    return isinstance(content, str) and content.strip().startswith(_GEMINI_FILTER_BLOCK_PREFIX)


def _compact_head_tail_text(text: str, cap: int) -> str:
    if len(text) <= cap:
        return text
    marker = "\n… [agy tool output compacted for cross-model handoff] …\n"
    budget = max(160, cap - len(marker))
    head = int(budget * 0.65)
    tail = max(60, budget - head)
    return f"{text[:head].rstrip()}{marker}{text[-tail:].lstrip()}"


def _compact_agy_tool_content(raw_content: str, cap: int) -> str:
    if len(raw_content) <= cap:
        return raw_content
    stripped = raw_content.strip()
    if stripped.startswith("{") and stripped.endswith("}"):
        with contextlib.suppress(Exception):
            parsed = json.loads(stripped)
            if isinstance(parsed, dict):
                changed = False
                for key in ("output", "content", "diff", "result", "analysis"):
                    val = parsed.get(key)
                    if isinstance(val, str) and len(val) > cap:
                        parsed[key] = _compact_head_tail_text(val, max(200, cap - 80))
                        changed = True
                if changed:
                    dumped = json.dumps(parsed, ensure_ascii=False)
                    if len(dumped) <= cap + 240:
                        return dumped
    return _compact_head_tail_text(raw_content, cap)


def _compact_agy_tool_args_json(raw_args: str, val_cap: int) -> str:
    if not isinstance(raw_args, str) or len(raw_args) <= val_cap * 2:
        return raw_args
    with contextlib.suppress(Exception):
        parsed = json.loads(raw_args)
        if isinstance(parsed, dict):
            changed = False
            for k, v in list(parsed.items()):
                if isinstance(v, str) and len(v) > val_cap:
                    parsed[k] = _compact_head_tail_text(v, val_cap)
                    changed = True
            if changed:
                return json.dumps(parsed, ensure_ascii=False)
    return raw_args


def _normalize_agy_replay_for_foreign_model(api_messages: list[dict[str, Any]]) -> None:
    """Normalize and compact historical AGY rows on wire copies when running a non-AGY model.

    Operates strictly in-place on the per-request ``api_messages`` clone (never ``s.messages`` or
    ``state.db``). Settledness is determined strictly within each historical user-turn segment and
    relative to ``last_agy_seg``, so wire bytes stay 100% prefix-stable across subsequent turns.
    """
    has_agy_or_refusal = False
    for m in api_messages:
        if not isinstance(m, dict):
            continue
        if _is_gemini_filter_refusal_row(m):
            has_agy_or_refusal = True
            break
        tcs = m.get("tool_calls")
        if isinstance(tcs, list) and any(_is_agy_tool_call_dict(tc) for tc in tcs):
            has_agy_or_refusal = True
            break
        if m.get("role") == "tool" and str(m.get("tool_call_id") or "").startswith("agy_"):
            has_agy_or_refusal = True
            break
    if not has_agy_or_refusal:
        return

    # Partition into user-turn segments to compute prefix-stable settledness per AGY batch.
    seg_of_idx: list[int] = []
    seg_has_agy: dict[int, bool] = {}
    seg_last_tool_pos: dict[int, int] = {}
    seg_substantive_after: dict[int, int] = {}
    cur_seg = 0
    for idx, m in enumerate(api_messages):
        if isinstance(m, dict) and m.get("role") == "user":
            cur_seg += 1
        seg_of_idx.append(cur_seg)
        if not isinstance(m, dict):
            continue
        tcs = m.get("tool_calls")
        if isinstance(tcs, list) and any(_is_agy_tool_call_dict(tc) for tc in tcs):
            seg_has_agy[cur_seg] = True
            seg_last_tool_pos[cur_seg] = idx
        elif m.get("role") == "tool" and str(m.get("tool_call_id") or "").startswith("agy_"):
            seg_has_agy[cur_seg] = True
            seg_last_tool_pos[cur_seg] = idx
        elif (
            m.get("role") == "assistant"
            and not m.get("tool_calls")
            and not _is_gemini_filter_refusal_row(m)
            and isinstance(m.get("content"), str)
            and len(m["content"].strip()) >= 80
        ):
            seg_substantive_after[cur_seg] = idx

    last_agy_seg = max(seg_has_agy.keys(), default=-1)
    settled_segs: set[int] = set()
    for seg_id in seg_has_agy:
        if seg_id < last_agy_seg:
            settled_segs.add(seg_id)
        elif seg_substantive_after.get(seg_id, -1) > seg_last_tool_pos.get(seg_id, 10**9):
            settled_segs.add(seg_id)

    id_map: dict[str, str] = {}
    settled_call_ids: set[str] = set()
    for idx, m in enumerate(api_messages):
        if not isinstance(m, dict):
            continue
        seg_id = seg_of_idx[idx]
        is_settled = seg_id in settled_segs
        role = m.get("role")

        if _is_gemini_filter_refusal_row(m):
            m["content"] = "[Prior model declined this turn before model switch.]"
            if "reasoning_content" in m:
                m["reasoning_content"] = " "
            m.pop("reasoning", None)
            continue

        if role == "assistant" and isinstance(m.get("tool_calls"), list):
            tcs = m["tool_calls"]
            if any(_is_agy_tool_call_dict(tc) for tc in tcs):
                if m.get("content") is None:
                    m["content"] = ""
                arg_cap = _SETTLED_AGY_ARG_VAL_CAP if is_settled else _UNSETTLED_AGY_ARG_VAL_CAP
                new_tcs = []
                for tc in tcs:
                    if not isinstance(tc, dict) or not _is_agy_tool_call_dict(tc):
                        new_tcs.append(tc)
                        continue
                    tc_copy = dict(tc)
                    raw_id = str(tc_copy.get("id") or tc_copy.get("call_id") or "")
                    safe_id = id_map.get(raw_id) or _sanitize_wire_call_id(raw_id)
                    if raw_id:
                        id_map[raw_id] = safe_id
                    tc_copy["id"] = safe_id
                    if "call_id" in tc_copy:
                        tc_copy["call_id"] = safe_id
                    if is_settled:
                        settled_call_ids.add(safe_id)
                    fn = tc_copy.get("function")
                    if isinstance(fn, dict):
                        fn_copy = dict(fn)
                        fn_copy["name"] = _sanitize_wire_tool_name(fn_copy.get("name"))
                        if isinstance(fn_copy.get("arguments"), str):
                            fn_copy["arguments"] = _compact_agy_tool_args_json(fn_copy["arguments"], arg_cap)
                        tc_copy["function"] = fn_copy
                    new_tcs.append(tc_copy)
                m["tool_calls"] = new_tcs
        elif role == "tool":
            raw_tcid = str(m.get("tool_call_id") or "")
            if raw_tcid in id_map or raw_tcid.startswith("agy_"):
                safe_tcid = id_map.get(raw_tcid) or _sanitize_wire_call_id(raw_tcid)
                m["tool_call_id"] = safe_tcid
                if isinstance(m.get("content"), str):
                    cap = _SETTLED_AGY_TOOL_CAP if (safe_tcid in settled_call_ids or is_settled) else _UNSETTLED_AGY_TOOL_CAP
                    m["content"] = _compact_agy_tool_content(m["content"], cap)


def _impl_build_api_messages(orig_fn: Callable[..., Any], agent: Any, messages: Any, *args: Any, **kwargs: Any) -> Any:
    res = orig_fn(agent, messages, *args, **kwargs)
    if (
        isinstance(res, tuple)
        and len(res) == 2
        and isinstance(res[0], list)
        and agent is not None
        and not _is_agy_provider(getattr(agent, "provider", None))
    ):
        with contextlib.suppress(Exception):
            _normalize_agy_replay_for_foreign_model(res[0])
    return res


def _patch_turn_context(tc: Any) -> None:
    orig_fn = getattr(tc, "build_api_messages", None)
    if not callable(orig_fn) or getattr(orig_fn, "_agy_shimmed", False):
        return

    @functools.wraps(orig_fn)
    def _wrapped_build_api_messages(agent, messages, *args, **kwargs):
        return _dispatch_call("build_api_messages", orig_fn, agent, messages, *args, **kwargs)

    _wrapped_build_api_messages._agy_shimmed = True  # type: ignore[attr-defined]
    _record_attr_patch("agent.turn_context", tc, "build_api_messages", _wrapped_build_api_messages)
    tra = sys.modules.get("agent.turn_request_assembly")
    if tra is not None and getattr(tra, "build_api_messages", None) is orig_fn:
        _record_attr_patch("agent.turn_context", tra, "build_api_messages", _wrapped_build_api_messages)


def _patch_turn_request_assembly(tra: Any) -> None:
    cur_fn = getattr(tra, "build_api_messages", None)
    if not callable(cur_fn) or getattr(cur_fn, "_agy_shimmed", False):
        return
    tc = sys.modules.get("agent.turn_context")
    tc_fn = getattr(tc, "build_api_messages", None) if tc is not None else None
    if callable(tc_fn) and getattr(tc_fn, "_agy_shimmed", False):
        _record_attr_patch("agent.turn_request_assembly", tra, "build_api_messages", tc_fn)
        return

    @functools.wraps(cur_fn)
    def _wrapped_tra_build_api_messages(agent, messages, *args, **kwargs):
        return _dispatch_call("build_api_messages", cur_fn, agent, messages, *args, **kwargs)

    _wrapped_tra_build_api_messages._agy_shimmed = True  # type: ignore[attr-defined]
    _record_attr_patch("agent.turn_request_assembly", tra, "build_api_messages", _wrapped_tra_build_api_messages)


# ── 5. Live Usage, Native Context, TPS, and /context Breakdown ───────────────────────────────


def _read_db_usage_record(agent: Any, session_id: str | None) -> dict[str, Any] | None:
    if not session_id or agent is None:
        return None
    db = getattr(agent, "_session_db", None)
    reader = _db_usage_reader(db) if db is not None else None
    if reader is None:
        return None
    with contextlib.suppress(Exception):
        rec = reader(session_id)
        return rec if isinstance(rec, dict) else None
    return None


def _native_usage_view(agent: Any, session_id: str | None = None) -> dict[str, Any] | None:
    provider = _canonical_provider(getattr(agent, "provider", None)) if agent is not None else ""
    if provider != "agy-acp":
        return None
    views = getattr(agent, "_agy_acp_native_usage", None)
    if isinstance(views, dict) and views:
        rec = None
        if session_id and session_id in views:
            rec = views.get(session_id)
        elif not session_id and len(views) == 1:
            rec = next(iter(views.values()))
        if isinstance(rec, dict) and _canonical_provider(rec.get("provider")) == provider:
            return _clean_native_view(rec)
    stored = _read_db_usage_record(agent, session_id)
    if isinstance(stored, dict) and _canonical_provider(stored.get("provider")) == provider:
        return _clean_native_view(stored)
    return None


def _live_tps_only(agent: Any, session_id: str | None = None) -> float | None:
    if agent is None:
        return None
    live = getattr(agent, "_agy_live_tps", None)
    if isinstance(live, tuple) and len(live) == 2:
        live_sid, val = live
        if not session_id or not live_sid or live_sid == session_id:
            return _finite(val)
    return None


def _live_or_persisted_tps(agent: Any, session_id: str | None = None) -> float | None:
    if (v := _live_tps_only(agent, session_id)) is not None:
        return v
    if agent is None:
        return None
    provider = _canonical_provider(getattr(agent, "provider", None))
    if provider != "agy-acp":
        return None
    views = getattr(agent, "_agy_acp_native_usage", None)
    if isinstance(views, dict) and views:
        rec = views.get(session_id) if (session_id and session_id in views) else (
            next(iter(views.values())) if (not session_id and len(views) == 1) else None
        )
        if isinstance(rec, dict) and _canonical_provider(rec.get("provider")) == provider:
            if (v := _finite(rec.get("avg_tps"))) is not None:
                return v
    stored = _read_db_usage_record(agent, session_id)
    if isinstance(stored, dict) and _canonical_provider(stored.get("provider")) == provider:
        return _finite(stored.get("avg_tps"))
    return None


def _apply_native_usage_to_dict(target: dict[str, Any], native: dict[str, Any] | None, tps: float | None) -> None:
    if isinstance(native, dict) and native:
        target["native_context"] = dict(native)
        target["context_source"] = "native_acp"
        target["context_estimated"] = True
        n_used, n_size = native.get("used"), native.get("size")
        if isinstance(n_size, int) and n_size > 0:
            target["context_max"] = n_size
            if isinstance(n_used, int) and n_used >= 0:
                clamped = min(n_used, n_size)
                target["context_used"] = clamped
                target["context_percent"] = max(0, min(100, round(clamped / n_size * 100)))
    if tps is not None:
        target["avg_tps"] = round(float(tps), 1)


def _impl_wire(orig_wire: Callable[..., Any], turn: Any, agent: Any, *args: Any, **kwargs: Any) -> dict:
    saved = orig_wire(turn, agent, *args, **kwargs)
    last_live = [0.0]

    def _live_usage(_sid: str = "") -> None:
        now = time.monotonic()
        if now - last_live[0] < 0.15:
            return
        last_live[0] = now
        from gateway.session_usage import publish_usage

        publish_usage(turn, agent, record=False)

    agent._live_usage_callback = _live_usage
    return saved


def _patch_local_viewer_events(lve: Any) -> None:
    if getattr(lve.wire, "_agy_shimmed", False):
        return
    if "_live_usage_callback" not in lve._TURN_ATTRS:
        _record_attr_patch("gateway.local_viewer_events", lve, "_TURN_ATTRS", (*lve._TURN_ATTRS, "_live_usage_callback"))
    orig_wire = lve.wire

    @functools.wraps(orig_wire)
    def _wrapped_wire(turn, agent, *args, **kwargs) -> dict:
        return _dispatch_call("wire", orig_wire, turn, agent, *args, **kwargs)

    _wrapped_wire._agy_shimmed = True  # type: ignore[attr-defined]
    _record_attr_patch("gateway.local_viewer_events", lve, "wire", _wrapped_wire)
    with contextlib.suppress(Exception):
        from . import acp_client

        acp_client.schedule_prewarm()


def _apply_native_stats_fields(
    target: dict[str, Any], native: dict[str, Any] | None, tps: float | None = None
) -> None:
    if isinstance(native, dict) and native:
        target["native_context"] = dict(native)
        target["context_source"] = "native_acp"
        n_used, n_size = native.get("used"), native.get("size")
        if isinstance(n_used, int) and n_used >= 0:
            target["last_prompt_tokens"] = n_used
            target["context_tokens"] = min(n_used, n_size) if isinstance(n_size, int) and n_size > 0 else n_used
        if isinstance(n_size, int) and n_size > 0:
            target["context_length"] = n_size
    if tps is not None and target.get("tokens_per_s") is None:
        target["tokens_per_s"] = tps


def _read_cold_native_usage(
    authority: Any, session_id: Any, agent: Any = None
) -> tuple[dict[str, Any] | None, float | None]:
    if authority is None or not session_id:
        return None, None
    with contextlib.suppress(Exception):
        from gateway.session_persistence import authority_persistence

        store = authority_persistence(authority)
        row = store.sessions.get(session_id)
        mc = (getattr(row, "model_config", None) or {}) if row is not None else {}
        if isinstance(mc, str):
            mc = json.loads(mc)
        current_provider = _row_current_provider(row, mc, agent)
        if not _is_agy_provider(current_provider):
            return None, None
        raw_u = None
        if callable(getattr(store.sessions, "get_model_config_value", None)):
            raw_u = store.sessions.get_model_config_value(session_id, _NATIVE_USAGE_CONFIG_KEY, None)
        if not isinstance(raw_u, dict) and isinstance(mc, dict):
            raw_u = mc.get(_NATIVE_USAGE_CONFIG_KEY)
        if isinstance(raw_u, dict) and _is_agy_provider(raw_u.get("provider")):
            return _clean_native_view(raw_u), _finite(raw_u.get("avg_tps"))
    return None, None


def _impl_usage_stats(orig_usage_stats: Callable[..., Any], agent: Any, *args: Any, **kwargs: Any) -> dict:
    _track_agent(agent)
    sid = kwargs.pop("session_id", None) or (args[0] if args else None) or getattr(agent, "session_id", None)
    stats = orig_usage_stats(agent, **kwargs) if kwargs else orig_usage_stats(agent)
    native = _native_usage_view(agent, sid)
    _apply_native_stats_fields(stats, native)
    if (live_tps := _live_tps_only(agent, sid)) is not None:
        stats["tokens_per_s"] = live_tps
    elif stats.get("tokens_per_s") is None:
        persisted_tps = _live_or_persisted_tps(agent, sid)
        if persisted_tps is not None:
            stats["tokens_per_s"] = persisted_tps
    return stats


def _impl_tui_usage(orig_tui_usage: Callable[..., Any], stats: dict, *args: Any, **kwargs: Any) -> dict:
    usage = orig_tui_usage(stats, *args, **kwargs)
    native = stats.get("native_context") if isinstance(stats, dict) else None
    if isinstance(native, dict) and native:
        _apply_native_usage_to_dict(usage, native, None)
    return usage


def _row_current_provider(row: Any, mc: Any, agent: Any) -> Any:
    if agent is not None and getattr(agent, "provider", None):
        return getattr(agent, "provider")
    if isinstance(mc, dict):
        if mc.get("provider"):
            return mc.get("provider")
        gr = mc.get("gateway_runtime")
        if isinstance(gr, dict) and gr.get("provider"):
            return gr.get("provider")
    if row is not None:
        if getattr(row, "provider", None):
            return getattr(row, "provider")
        if getattr(row, "billing_provider", None):
            return getattr(row, "billing_provider")
    if isinstance(mc, dict):
        state_val = mc.get(_STATE_CONFIG_KEY)
        if isinstance(state_val, dict) and state_val.get("provider"):
            return state_val.get("provider")
    return None


def _impl_snapshot_usage(
    orig_snapshot_usage: Callable[..., Any], authority: Any, ref: Any, agent: Any, *args: Any, **kwargs: Any
) -> dict | None:
    _track_agent(agent)
    su = sys.modules.get("gateway.session_usage")
    has_live_calls = agent is not None and bool(getattr(agent, "session_api_calls", 0))
    if has_live_calls and _is_agy_provider(getattr(agent, "provider", None)):
        orig_us = getattr(su, "_agy_orig_usage_stats", None) if su is not None else None
        stats = _impl_usage_stats(
            orig_us if callable(orig_us) else (lambda a: {}),
            agent,
            session_id=getattr(ref, "session_id", None),
        )
        with contextlib.suppress(Exception):
            stats["compression_count"] = su.carried_compression_count(
                authority.sessions.get(ref.session_id), agent
            )
        orig_tu = getattr(su, "_agy_orig_tui_usage", None) if su is not None else None
        if callable(orig_tu):
            return _impl_tui_usage(orig_tu, stats)
        return su.tui_usage(stats)
    res = orig_snapshot_usage(authority, ref, agent, *args, **kwargs)
    # Cold resume of an AGY session (no live calls since restart): overlay persisted
    # agy_acp_usage (`used`/`size` + `avg_tps`) ONLY when the session's current provider is still AGY.
    if isinstance(res, dict) and not has_live_calls:
        native, tps = _read_cold_native_usage(authority, getattr(ref, "session_id", None), agent)
        if native is not None or tps is not None:
            _apply_native_usage_to_dict(res, native, tps)
    return res


async def _impl_session_stats(
    orig_stats: Callable[..., Any], connection: Any, ref: Any, *args: Any, **kwargs: Any
) -> dict:
    result = await orig_stats(connection, ref, *args, **kwargs)
    if isinstance(result, dict) and not result.get("native_context"):
        authority = getattr(connection, "authority", None)
        sid = getattr(ref, "session_id", None)
        agent = None
        if authority is not None and callable(getattr(authority, "agent", None)):
            with contextlib.suppress(Exception):
                agent = authority.agent(ref)
        native, tps = _read_cold_native_usage(authority, sid, agent)
        _apply_native_stats_fields(result, native, tps)
    return result


def _patch_session_usage(su: Any) -> None:
    if not getattr(su.usage_stats, "_agy_shimmed", False):
        orig_usage_stats = su.usage_stats
        orig_tui_usage = su.tui_usage
        orig_snapshot_usage = su.snapshot_usage
        _record_attr_patch("gateway.session_usage", su, "_agy_orig_usage_stats", orig_usage_stats)
        _record_attr_patch("gateway.session_usage", su, "_agy_orig_tui_usage", orig_tui_usage)

        @functools.wraps(orig_usage_stats)
        def _wrapped_usage_stats(agent, *args, **kwargs) -> dict:
            return _dispatch_call("usage_stats", orig_usage_stats, agent, *args, **kwargs)

        @functools.wraps(orig_tui_usage)
        def _wrapped_tui_usage(stats: dict, *args, **kwargs) -> dict:
            return _dispatch_call("tui_usage", orig_tui_usage, stats, *args, **kwargs)

        @functools.wraps(orig_snapshot_usage)
        def _wrapped_snapshot_usage(authority, ref, agent, *args, **kwargs) -> dict | None:
            return _dispatch_call("snapshot_usage", orig_snapshot_usage, authority, ref, agent, *args, **kwargs)

        _wrapped_usage_stats._agy_shimmed = True  # type: ignore[attr-defined]
        _wrapped_tui_usage._agy_shimmed = True  # type: ignore[attr-defined]
        _wrapped_snapshot_usage._agy_shimmed = True  # type: ignore[attr-defined]
        _record_attr_patch("gateway.session_usage", su, "usage_stats", _wrapped_usage_stats)
        _record_attr_patch("gateway.session_usage", su, "tui_usage", _wrapped_tui_usage)
        _record_attr_patch("gateway.session_usage", su, "snapshot_usage", _wrapped_snapshot_usage)

    orig_stats = getattr(su, "stats", None)
    if callable(orig_stats) and not getattr(orig_stats, "_agy_shimmed", False):
        @functools.wraps(orig_stats)
        async def _wrapped_stats(connection, ref, *args, **kwargs) -> dict:
            return await _dispatch_async_call("session_stats", orig_stats, connection, ref, *args, **kwargs)

        _wrapped_stats._agy_shimmed = True  # type: ignore[attr-defined]
        _record_attr_patch("gateway.session_usage", su, "stats", _wrapped_stats)


def _safe_publish_resume_usage(publish: Any, sid: str, payload: dict[str, Any]) -> None:
    with contextlib.suppress(Exception):
        publish(sid, payload, event_type="session.usage")


async def _impl_resume(orig_resume: Callable[..., Any], self: Any, ref: Any, *args: Any, **kwargs: Any) -> Any:
    res = await orig_resume(self, ref, *args, **kwargs)
    if isinstance(res, dict):
        info = res.get("info")
        usage = info.get("usage") if isinstance(info, dict) else None
        sid = res.get("session_id") or getattr(ref, "session_id", None)
        if isinstance(usage, dict) and usage and isinstance(sid, str) and sid:
            # Never add top-level `usage` to `res` (CanonicalSnapshot forbids extra keys).
            # Emit a contract-valid `session.usage` event right after resume settles so
            # secondary/split Desktop tiles populate `state.usage` cleanly.
            authority = getattr(self, "authority", None)
            sessions = getattr(authority, "sessions", None) if authority is not None else None
            live = sessions.get(sid) if isinstance(sessions, dict) else None
            stream = getattr(live, "event_stream", None) if live is not None else None
            publish = getattr(stream, "publish", None) if stream is not None else None
            if callable(publish):
                payload = {"usage": dict(usage)}
                try:
                    loop = asyncio.get_running_loop()
                    loop.call_later(
                        0.05,
                        _safe_publish_resume_usage,
                        publish,
                        sid,
                        payload,
                    )
                except RuntimeError:
                    _safe_publish_resume_usage(publish, sid, payload)
    return res


def _patch_session_controls(sc: Any) -> None:
    conn_cls = getattr(sc, "AuthorityConnection", None)
    orig_resume = getattr(conn_cls, "resume", None) if conn_cls is not None else None
    if conn_cls is None or not callable(orig_resume) or getattr(orig_resume, "_agy_shimmed", False):
        return

    @functools.wraps(orig_resume)
    async def _wrapped_resume(self, ref, *args, **kwargs):
        return await _dispatch_async_call("resume", orig_resume, self, ref, *args, **kwargs)

    _wrapped_resume._agy_shimmed = True  # type: ignore[attr-defined]
    _record_attr_patch("gateway.session_controls", conn_cls, "resume", _wrapped_resume)


async def _impl_context_breakdown(
    orig_cb: Callable[..., Any], connection: Any, ref: Any, *args: Any, **kwargs: Any
) -> dict:
    from gateway.session_busy_controls import authorize
    from persistence.core.errors import AuthorityRefusal

    params = args[0] if args else kwargs.get("params")
    sid = getattr(ref, "session_id", None)
    if (
        not isinstance(params, dict)
        or set(params) - {"session_id", "profile"}
        or not isinstance(sid, str)
        or not sid
    ):
        raise AuthorityRefusal("invalid_params")
    authorize(connection, ref, params, "session:read")
    authority = connection.authority
    live = authority.sessions.get(sid)
    if live is None:
        raise AuthorityRefusal("not_found")

    with contextlib.suppress(Exception):
        from gateway.session_persistence import authority_persistence
        from . import native_usage

        agent = authority.agent(ref) if hasattr(authority, "agent") else None
        _track_agent(agent)
        store = authority_persistence(authority)
        row = store.sessions.get(sid)
        mc = (getattr(row, "model_config", None) or {}) if row is not None else {}
        if isinstance(mc, str):
            mc = json.loads(mc)
        provider = _row_current_provider(row, mc, agent)
        if _is_agy_provider(provider):
            state_val = mc.get(_STATE_CONFIG_KEY) if isinstance(mc, dict) else None
            usage_val = _native_usage_view(agent, sid) or (
                _clean_native_view(mc.get(_NATIVE_USAGE_CONFIG_KEY)) if isinstance(mc, dict) else None
            )
            agy_sid = state_val.get("session_id") if isinstance(state_val, dict) else None
            used = usage_val.get("used") if isinstance(usage_val, dict) else None
            size = usage_val.get("size") if isinstance(usage_val, dict) else None
            model = (getattr(agent, "model", "") if agent is not None else "") or (getattr(row, "model", "") if row else "")
            managed_home = None
            if isinstance(state_val, dict) and state_val:
                with contextlib.suppress(Exception):
                    from ..accounts.account_runtime import route_for_turn

                    _, managed_home = route_for_turn(state_val)
            payload = await asyncio.to_thread(
                native_usage.build_agy_context_breakdown,
                agy_sid,
                used=used,
                size=size,
                model=model,
                managed_home=managed_home,
            )
            if isinstance(payload, dict):
                return payload
    return await orig_cb(connection, ref, *args, **kwargs)


def _patch_session_tui_reads(str_mod: Any) -> None:
    if not getattr(str_mod.context_breakdown, "_agy_shimmed", False):
        orig_cb = str_mod.context_breakdown

        @functools.wraps(orig_cb)
        async def _wrapped_context_breakdown(connection, ref, *args, **kwargs) -> dict:
            return await _dispatch_async_call("context_breakdown", orig_cb, connection, ref, *args, **kwargs)

        _wrapped_context_breakdown._agy_shimmed = True  # type: ignore[attr-defined]
        _record_attr_patch("gateway.session_tui_reads", str_mod, "context_breakdown", _wrapped_context_breakdown)

    ops = sys.modules.get("gateway.session_tui_ops")
    if ops is not None and hasattr(ops, "context_breakdown"):
        if getattr(ops, "context_breakdown", None) is not str_mod.context_breakdown:
            _record_attr_patch("gateway.session_tui_reads", ops, "context_breakdown", str_mod.context_breakdown)


def _patch_session_tui_ops(ops: Any) -> None:
    str_mod = sys.modules.get("gateway.session_tui_reads")
    if str_mod is not None and callable(getattr(str_mod, "context_breakdown", None)):
        _patch_session_tui_reads(str_mod)
        if hasattr(ops, "context_breakdown") and getattr(ops, "context_breakdown", None) is not str_mod.context_breakdown:
            _record_attr_patch("gateway.session_tui_ops", ops, "context_breakdown", str_mod.context_breakdown)


def _build_picker_session_ctx(
    authority: Any, session_id: str, *, ref: Any = None, live: Any = None
) -> dict[str, Any] | None:
    sid = str(session_id or "").strip()
    if not sid or authority is None:
        return None
    agent = None
    state: dict[str, Any] | None = None
    with contextlib.suppress(Exception):
        if ref is not None and callable(getattr(authority, "agent", None)):
            agent = authority.agent(ref)
        elif callable(getattr(getattr(authority, "runner", None), "_cached_agent_for", None)) and getattr(live, "route", None):
            agent = authority.runner._cached_agent_for(live.route)
        elif callable(getattr(authority, "agent", None)):
            agent = authority.agent(
                types.SimpleNamespace(session_id=sid, profile_id=getattr(authority, "profile_id", ""))
            )
    with contextlib.suppress(Exception):
        from gateway.session_persistence import authority_persistence

        row = authority_persistence(authority).sessions.get(sid)
        mc = getattr(row, "model_config", None) if row is not None else None
        if isinstance(mc, str):
            mc = json.loads(mc)
        state = dict(mc) if isinstance(mc, dict) else {}
    ctx: dict[str, Any] = {"agent": agent, "session_id": sid}
    if state is not None:
        ctx["state"] = state
    return ctx


async def _impl_model_options(
    orig_model_options: Callable[..., Any], connection: Any, ref: Any, *args: Any, **kwargs: Any
) -> Any:
    sid = str(getattr(ref, "session_id", "") or "").strip()
    ctx = _build_picker_session_ctx(getattr(connection, "authority", None), sid, ref=ref)
    tok = _PICKER_SESSION_CTX.set(ctx)
    try:
        return await orig_model_options(connection, ref, *args, **kwargs)
    finally:
        _PICKER_SESSION_CTX.reset(tok)


def _patch_session_config(sc: Any) -> None:
    if getattr(sc.model_options, "_agy_shimmed", False):
        return
    orig_model_options = sc.model_options

    @functools.wraps(orig_model_options)
    async def _wrapped_model_options(connection, ref, *args, **kwargs):
        return await _dispatch_async_call("model_options", orig_model_options, connection, ref, *args, **kwargs)

    _wrapped_model_options._agy_shimmed = True  # type: ignore[attr-defined]
    _record_attr_patch("gateway.session_config", sc, "model_options", _wrapped_model_options)


async def _impl_prepare_model(
    orig_prepare_model: Callable[..., Any], authority: Any, live: Any, payload: Any, prepared: Any, *args: Any, **kwargs: Any
) -> Any:
    snapshot = prepared.get("snapshot") if isinstance(prepared, dict) else None
    target_sid = str((snapshot or {}).get("target") or getattr(live, "session_id", "") or "").strip()
    ctx = _build_picker_session_ctx(authority, target_sid, live=live)
    tok = _PICKER_SESSION_CTX.set(ctx)
    try:
        return await orig_prepare_model(authority, live, payload, prepared, *args, **kwargs)
    finally:
        _PICKER_SESSION_CTX.reset(tok)


def _patch_session_mutation_model(smm: Any) -> None:
    orig_prepare = getattr(smm, "prepare_model", None)
    if not callable(orig_prepare) or getattr(orig_prepare, "_agy_shimmed", False):
        return

    @functools.wraps(orig_prepare)
    async def _wrapped_prepare_model(authority, live, payload, prepared, *args, **kwargs):
        return await _dispatch_async_call("prepare_model", orig_prepare, authority, live, payload, prepared, *args, **kwargs)

    _wrapped_prepare_model._agy_shimmed = True  # type: ignore[attr-defined]
    _record_attr_patch("gateway.session_mutation_model", smm, "prepare_model", _wrapped_prepare_model)


# ── 6. Native /compress Routing ───────────────────────────────────────────────────────────────


def _read_session_msg_count_and_usage(store: Any, resident: Any, target_sid: str) -> tuple[int, dict[str, Any] | None]:
    msg_count = 0
    row = None
    with contextlib.suppress(Exception):
        row = store.sessions.get(target_sid)
        msg_count = int(getattr(row, "message_count", 0) or 0)
    if not msg_count:
        with contextlib.suppress(Exception):
            msg_count = len(list(store.messages.read_conversation(target_sid)))
    native_u = _native_usage_view(resident, target_sid)
    if native_u is None and row is not None:
        mc = getattr(row, "model_config", None) or {}
        if isinstance(mc, str):
            with contextlib.suppress(Exception):
                mc = json.loads(mc)
        if isinstance(mc, dict):
            native_u = _clean_native_view(mc.get(_NATIVE_USAGE_CONFIG_KEY))
    return msg_count, native_u


def _check_compress_idle(authority: Any, store: Any, live: Any, target_sid: str) -> None:
    from persistence.core.errors import AuthorityRefusal

    handle_fn = getattr(authority, "_handle", None)
    if callable(handle_fn):
        ref = types.SimpleNamespace(session_id=target_sid, profile_id=getattr(authority, "profile_id", ""))
        try:
            handle = handle_fn(ref)
            exec_state = getattr(handle, "execution_state", "idle")
        except AuthorityRefusal:
            raise
        except Exception:
            exec_state = "idle"
        if exec_state == "unknown":
            raise AuthorityRefusal("unknown_execution")
        if exec_state != "idle":
            raise AuthorityRefusal("session_busy")
    elif hasattr(getattr(store, "admissions", None), "list"):
        with contextlib.suppress(Exception):
            for adm in store.admissions.list(session_id=target_sid) or ():
                st = getattr(adm, "status", "")
                if st == "unknown":
                    raise AuthorityRefusal("unknown_execution")
                if st in ("queued", "started"):
                    raise AuthorityRefusal("session_busy")
    if bool(getattr(live, "running", False)) or bool(getattr(live, "settling", None)):
        raise AuthorityRefusal("session_busy")


def _build_native_compress_summary(
    status: str, detail_text: str, msg_count: int, native_u: dict[str, Any] | None
) -> dict[str, Any]:
    used = native_u.get("used") if isinstance(native_u, dict) else None
    size = native_u.get("size") if isinstance(native_u, dict) else None
    if isinstance(used, int) and isinstance(size, int) and size > 0:
        token_line = f"Native AGY context: ~{used:,} / {size:,} tokens ({msg_count} mirror message(s) preserved)"
    elif isinstance(used, int):
        token_line = f"Native AGY context: ~{used:,} tokens ({msg_count} mirror message(s) preserved)"
    else:
        token_line = f"Mirror messages: {msg_count} preserved"

    if status == "compacted":
        return {
            "noop": False,
            "aborted": False,
            "refused_would_grow": False,
            "fallback_used": False,
            "headline": "Compacted native Antigravity session",
            "token_line": token_line,
            "note": detail_text,
        }
    if status == "skipped":
        return {
            "noop": True,
            "aborted": False,
            "refused_would_grow": False,
            "fallback_used": False,
            "headline": "No changes from native Antigravity compaction",
            "token_line": token_line,
            "note": detail_text,
        }
    return {
        "noop": True,
        "aborted": True,
        "refused_would_grow": False,
        "fallback_used": False,
        "headline": (
            "Native Antigravity compaction cancelled"
            if status == "cancelled"
            else "Native Antigravity compaction unconfirmed"
        ),
        "token_line": token_line,
        "note": detail_text,
    }


def _current_step_watermark(store: Any, target_sid: str) -> int:
    with contextlib.suppress(Exception):
        row = store.sessions.get(target_sid)
        mc = (getattr(row, "model_config", None) or {}) if row is not None else {}
        if isinstance(mc, str):
            mc = json.loads(mc)
        st = mc.get(_STATE_CONFIG_KEY) if isinstance(mc, dict) else None
        agy_sid = st.get("session_id") if isinstance(st, dict) else None
        if agy_sid:
            from .native_usage import transcript_step_watermark
            from ..accounts.account_runtime import route_for_turn

            _, home = route_for_turn(st)
            return transcript_step_watermark(agy_sid, home)
    return -1


async def _impl_prepare_compress(
    orig_prepare: Callable[..., Any], authority: Any, live: Any, payload: Any, prepared: Any, *args: Any, **kwargs: Any
) -> Any:
    from gateway.session_persistence import authority_persistence
    from gateway.session_policy import policy_scope, restore_policy
    from persistence.core.errors import AuthorityRefusal

    smc = sys.modules["gateway.session_mutation_compress"]
    request = smc.compress_request(payload)
    snapshot = prepared["snapshot"]
    policy = restore_policy(snapshot["receipt"]["policy"])
    config = policy.config(authority)
    options = config.get("compression") or {}
    if options.get("checkpoint_required"):
        raise AuthorityRefusal("compression_checkpoint_required")

    model, runtime = authority.runner._resolve_session_agent_runtime(
        source=live.source, session_key=live.route
    )
    from agent.turn_runtime_registry import get_native_compactor as _get_nc

    api_mode = str(runtime.get("api_mode") or "")
    provider = str(runtime.get("provider") or "")
    compactor = _get_nc(api_mode, provider=provider)
    if compactor is None and _is_agy_provider(provider):
        from . import native_compact

        compactor = native_compact.compact
    if compactor is None:
        return await orig_prepare(authority, live, payload, prepared, *args, **kwargs)

    target_sid = str(snapshot["target"])
    store = authority_persistence(authority)
    cached_agent = getattr(authority.runner, "_cached_agent_for", None)
    resident = cached_agent(live.route) if callable(cached_agent) else None
    msg_count, native_u = _read_session_msg_count_and_usage(store, resident, target_sid)

    if request.preview:
        used = native_u.get("used") if isinstance(native_u, dict) else None
        size = native_u.get("size") if isinstance(native_u, dict) else None
        if isinstance(used, int) and isinstance(size, int) and size > 0:
            ctx_desc = f"native AGY context: {used:,} / {size:,} tokens ({round(used / size * 100)}%)"
        elif isinstance(used, int):
            ctx_desc = f"native AGY context: {used:,} tokens"
        else:
            ctx_desc = "native AGY context usage: unknown"
        lines = [
            "Preview — no changes made.",
            f"Would run native Antigravity /compact on this session ({msg_count} mirror message(s); {ctx_desc}).",
            "Hermes transcript mirror rows are preserved unchanged.",
            "Run /compress without --preview to compact the native AGY session.",
        ]
        return {
            "status": "preview",
            "lines": lines,
            "head_count": msg_count,
            "tail_count": 0,
            "message_count": msg_count,
        }

    _check_compress_idle(authority, store, live, target_sid)

    receipt = snapshot.get("receipt") if isinstance(snapshot.get("receipt"), dict) else {}
    req_id = str(
        _MUTATION_REQUEST_ID_CTX.get()
        or (payload.get("request_id") if isinstance(payload, dict) else "")
        or (prepared.get("request_id") if isinstance(prepared, dict) else "")
        or receipt.get("request_id")
        or ""
    ).strip()
    profile_key = str(getattr(authority, "profile_id", "") or "")
    logical_sid = str(getattr(live, "route", "") or "")
    idem_key = (
        profile_key,
        logical_sid,
        target_sid,
        req_id,
        snapshot.get("target_revision"),
        str(request.focus_topic or ""),
        bool(request.partial),
        int(request.keep_last),
    )
    used_now = native_u.get("used") if isinstance(native_u, dict) else None
    step_now = _current_step_watermark(store, target_sid)

    with _LOCK:
        # Only deduplicate when a real non-empty request_id identifies an exact retry.
        cached = _STATE["compress_cache"].get(idem_key) if req_id else None
        if cached is not None:
            c_msg, c_used, c_step, c_res = cached
            if msg_count == c_msg and (used_now == c_used or used_now is None) and step_now <= c_step:
                return dict(c_res)
        if target_sid in _STATE["compress_inflight"]:
            raise AuthorityRefusal("session_busy")
        _STATE["compress_inflight"].add(target_sid)

    try:
        owner = resident if resident is not None else types.SimpleNamespace(
            _session_db=store,
            session_id=target_sid,
            session_cwd="",
            platform=smc._platform(live.source),
            provider="agy-acp",
            model=model,
            _interrupt_requested=False,
        )

        def _run_compact():
            with policy_scope(policy, authority=authority):
                return compactor(owner, target_sid, request)

        outcome = await asyncio.to_thread(_run_compact)
        status = str((outcome or {}).get("status") or "skipped")
        detail_text = str((outcome or {}).get("text") or "Compacted.").strip()
        msg_count_after, native_u_after = _read_session_msg_count_and_usage(store, resident, target_sid)
        if status == "compacted":
            with contextlib.suppress(Exception):
                from gateway.session_usage import note_compression, snapshot_usage

                ref = types.SimpleNamespace(session_id=target_sid)
                note_compression(authority, ref, live)
                snap = snapshot_usage(authority, ref, resident)
                if isinstance(snap, dict):
                    snap["compressions"] = getattr(live, "compression_count", 0) or 0
                    live.event_stream.publish(target_sid, {"usage": snap}, event_type="session.usage")
        summary_dict = _build_native_compress_summary(status, detail_text, msg_count_after, native_u_after)
        lines = [ln for ln in detail_text.splitlines() if ln.strip()] or [detail_text]
        res_payload = {
            "status": "noop",
            "lines": lines,
            "summary": summary_dict,
            "native_status": status,
            "message_count": msg_count_after,
        }
        if req_id:
            with _LOCK:
                if len(_STATE["compress_cache"]) >= 64 and idem_key not in _STATE["compress_cache"]:
                    _STATE["compress_cache"].pop(next(iter(_STATE["compress_cache"])))
                _STATE["compress_cache"][idem_key] = (
                    msg_count_after,
                    native_u_after.get("used") if isinstance(native_u_after, dict) else None,
                    _current_step_watermark(store, target_sid),
                    dict(res_payload),
                )
        return res_payload
    finally:
        with _LOCK:
            _STATE["compress_inflight"].discard(target_sid)


def _patch_compress(smc: Any) -> None:
    if getattr(smc.prepare_compress, "_agy_shimmed", False):
        return
    orig_prepare = smc.prepare_compress

    @functools.wraps(orig_prepare)
    async def _wrapped_prepare_compress(authority, live, payload, prepared, *args, **kwargs):
        return await _dispatch_async_call("prepare_compress", orig_prepare, authority, live, payload, prepared, *args, **kwargs)

    _wrapped_prepare_compress._agy_shimmed = True  # type: ignore[attr-defined]
    _record_attr_patch("gateway.session_mutation_compress", smc, "prepare_compress", _wrapped_prepare_compress)


async def _impl_write_mutation(
    orig_write_mutation: Callable[..., Any], authority: Any, ref: Any, params: Any, *args: Any, **kwargs: Any
) -> Any:
    req_id = str(params.get("request_id") or "").strip() if isinstance(params, dict) else ""
    tok = _MUTATION_REQUEST_ID_CTX.set(req_id)
    try:
        return await orig_write_mutation(authority, ref, params, *args, **kwargs)
    finally:
        _MUTATION_REQUEST_ID_CTX.reset(tok)


def _patch_session_mutations(sm: Any) -> None:
    orig_write = getattr(sm, "write_mutation", None)
    if not callable(orig_write) or getattr(orig_write, "_agy_shimmed", False):
        return

    @functools.wraps(orig_write)
    async def _wrapped_write_mutation(authority, ref, params, *args, **kwargs):
        return await _dispatch_async_call("write_mutation", orig_write, authority, ref, params, *args, **kwargs)

    _wrapped_write_mutation._agy_shimmed = True  # type: ignore[attr-defined]
    _record_attr_patch("gateway.session_mutations", sm, "write_mutation", _wrapped_write_mutation)


# ── 6b. Session Delete Sync (Ledger Snapshot + Safe AGY Local Cleanup) ───────────────────────


def _read_extra_child_sids_by_parent(conn: Any, target_parent_sid: Optional[str] = None) -> dict[str, list[str]]:
    by_parent: dict[str, list[str]] = {}
    rows: Any = ()
    try:
        if target_parent_sid:
            rows = conn.execute(
                """
                SELECT parent_session_id, model_config
                FROM sessions
                WHERE source = 'subagent'
                  AND model_config LIKE '%agy_child_conversation_id%'
                  AND (parent_session_id = ? OR model_config LIKE ?)
                """,
                (target_parent_sid, f"%{target_parent_sid}%"),
            ).fetchall()
        else:
            rows = conn.execute(
                """
                SELECT parent_session_id, model_config
                FROM sessions
                WHERE source = 'subagent' AND model_config LIKE '%agy_child_conversation_id%'
                """
            ).fetchall()
    except Exception:
        try:
            rows = conn.execute(
                """
                SELECT NULL, model_config
                FROM sessions
                WHERE model_config LIKE '%agy_child_conversation_id%'
                """
            ).fetchall()
        except Exception:
            rows = ()
    for p_sid, raw_sub_cfg in rows:
        if not raw_sub_cfg:
            continue
        try:
            scfg = json.loads(raw_sub_cfg) if isinstance(raw_sub_cfg, (str, bytes, bytearray)) else raw_sub_cfg
        except Exception:
            continue
        if not isinstance(scfg, dict):
            continue
        cid = str(scfg.get("agy_child_conversation_id") or "").strip()
        if not cid or not _AGY_UUID_RE.fullmatch(cid):
            continue
        parent_key = str(p_sid or scfg.get("_delegate_from") or "").strip()
        if not parent_key:
            continue
        if target_parent_sid and parent_key != target_parent_sid:
            continue
        bucket = by_parent.setdefault(parent_key, [])
        if cid not in bucket:
            bucket.append(cid)
    return by_parent


def _read_agy_sessions_map(profile_dir: Path) -> dict[str, dict[str, Any]]:
    """Read ``{hermes_sid: record}`` for all AGY-bound rows currently in ``<profile_dir>/state.db``."""
    db_path = Path(profile_dir) / "state.db"
    if not db_path.is_file():
        return {}
    out: dict[str, dict[str, Any]] = {}
    children_by_parent: dict[str, list[str]] = {}
    try:
        import sqlite3

        conn = sqlite3.connect(f"{db_path.resolve().as_uri()}?mode=ro", uri=True, timeout=2.0)
        try:
            rows = conn.execute(
                """
                SELECT id, model, model_config,
                       COALESCE(api_call_count, 0),
                       COALESCE(input_tokens, 0),
                       COALESCE(cache_read_tokens, 0),
                       COALESCE(cache_write_tokens, 0),
                       COALESCE(output_tokens, 0),
                       started_at, ended_at, last_activity_at
                FROM sessions
                WHERE model_config LIKE '%agy_acp_session%'
                """
            ).fetchall()
            children_by_parent = _read_extra_child_sids_by_parent(conn)
        finally:
            conn.close()
    except Exception:
        return {}

    for row in rows:
        sid, model, raw_cfg, api_calls, s_in, s_cr, s_cw, s_out, started_at, ended_at, last_act = row
        if not sid or not raw_cfg:
            continue
        try:
            cfg = json.loads(raw_cfg) if isinstance(raw_cfg, (str, bytes, bytearray)) else raw_cfg
        except Exception:
            continue
        if not isinstance(cfg, dict):
            continue
        state = cfg.get("agy_acp_session")
        if not isinstance(state, dict) or state.get("provider") != "agy-acp":
            continue
        agy_sid = str(state.get("session_id") or "").strip()
        if not agy_sid:
            continue
        acct = str(state.get("account_id") or "system").strip() or "system"
        out[str(sid)] = {
            "hermes_sid": str(sid),
            "account_id": acct,
            "agy_sid": agy_sid,
            "model": str(model or ""),
            "api_calls": int(api_calls or 0),
            "input_tokens": int(s_in or 0),
            "cache_read_tokens": int(s_cr or 0),
            "cache_write_tokens": int(s_cw or 0),
            "output_tokens": int(s_out or 0),
            "ts_s": last_act or ended_at or started_at,
            "usage_step_offset": max(0, int(state.get("usage_step_offset") or 0)),
            "handoff_child_sids": list(state.get("handoff_child_sids") or ()),
            "extra_child_sids": list(children_by_parent.get(str(sid), ())),
        }
    return out


def _finalize_deleted_agy_sessions(
    profile_dir: Any,
    pre_map: dict[str, dict[str, Any]],
    removed_ids: Any,
) -> None:
    """Persist deleted sessions' usage into the ledger FIRST, then clean unreferenced AGY files."""
    if not profile_dir or not pre_map or not removed_ids:
        return
    matched = [pre_map[str(sid)] for sid in removed_ids if str(sid) in pre_map]
    if not matched:
        return
    try:
        from ..accounts import account_usage

        pdir = Path(profile_dir).resolve()
        # 1. Always snapshot usage into agy-usage-ledger.json BEFORE removing any transcript/DB!
        account_usage.snapshot_sessions_before_delete(pdir, matched, mark_deleted=True)

        # 2. Check surviving Hermes sessions so a shared/branched AGY handle is never deleted early.
        post_map = _read_agy_sessions_map(pdir)
        surviving_refs = {(r["account_id"], r["agy_sid"]) for r in post_map.values()}

        # 3. Clean up local AGY conversation DB + brain dir for each now-unreferenced AGY handle.
        seen_targets: set[tuple[str, str]] = set()
        for rec in matched:
            key = (rec["account_id"], rec["agy_sid"])
            if key in surviving_refs or key in seen_targets:
                continue
            seen_targets.add(key)
            cleaned = account_usage.cleanup_agy_session_files(pdir, rec["account_id"], rec["agy_sid"])
            if cleaned.get("removed_files") or cleaned.get("removed_brain"):
                logger.info(
                    "agy delete sync: cleaned account=%s agy_sid=%s files=%d brain=%s",
                    rec["account_id"],
                    rec["agy_sid"][:12],
                    len(cleaned.get("removed_files") or ()),
                    bool(cleaned.get("removed_brain")),
                )
    except Exception:
        logger.debug("agy delete sync failed (non-fatal)", exc_info=True)


def _profile_dir_of_repo(repo: Any) -> Optional[Path]:
    with contextlib.suppress(Exception):
        store = getattr(repo, "_store", None)
        pdir = getattr(getattr(store, "scope", None), "profile_dir", None)
        if pdir:
            return Path(pdir)
        holder = store.holder() if store is not None and callable(getattr(store, "holder", None)) else None
        db_path = getattr(holder, "db_path", None)
        if db_path:
            return Path(db_path).resolve().parent
    return None


def _impl_tuple_delete(orig_fn: Callable[..., Any], self: Any, *args: Any, **kwargs: Any) -> Any:
    pdir = _profile_dir_of_repo(self)
    pre_map = _read_agy_sessions_map(pdir) if pdir is not None else {}
    removed = orig_fn(self, *args, **kwargs)
    if pre_map and removed:
        _finalize_deleted_agy_sessions(pdir, pre_map, removed)
    return removed


def _impl_delete_many(orig_many: Callable[..., Any], self: Any, *args: Any, **kwargs: Any) -> Any:
    pdir = _profile_dir_of_repo(self)
    pre_map = _read_agy_sessions_map(pdir) if pdir is not None else {}
    outcome = orig_many(self, *args, **kwargs)
    removed = getattr(outcome, "removed_ids", None)
    if pre_map and removed:
        _finalize_deleted_agy_sessions(pdir, pre_map, removed)
    return outcome


def _patch_sqlite_sessions(mod: Any) -> None:
    cls = getattr(mod, "SQLiteSessionRepository", None) or getattr(mod, "SqliteSessionRepository", None)
    if cls is None or getattr(cls, "_agy_delete_shimmed", False):
        return

    def _wrap_tuple_delete(orig, attr_name):
        @functools.wraps(orig)
        def _wrapped(self, *args, **kwargs):
            return _dispatch_call(f"sqlite_sessions.{attr_name}", orig, self, *args, **kwargs)

        _wrapped._agy_shimmed = True  # type: ignore[attr-defined]
        return _wrapped

    for name in ("delete", "delete_if_empty", "delete_empty"):
        fn = getattr(cls, name, None)
        if callable(fn) and not getattr(fn, "_agy_shimmed", False):
            _record_attr_patch("persistence.sqlite.conversation.sessions", cls, name, _wrap_tuple_delete(fn, name))

    orig_many = getattr(cls, "delete_many", None)
    if callable(orig_many) and not getattr(orig_many, "_agy_shimmed", False):
        @functools.wraps(orig_many)
        def _wrapped_delete_many(self, *args, **kwargs):
            return _dispatch_call("sqlite_sessions.delete_many", orig_many, self, *args, **kwargs)

        _wrapped_delete_many._agy_shimmed = True  # type: ignore[attr-defined]
        _record_attr_patch("persistence.sqlite.conversation.sessions", cls, "delete_many", _wrapped_delete_many)

    _record_attr_patch("persistence.sqlite.conversation.sessions", cls, "_agy_delete_shimmed", True)


def _impl_prune_sessions(orig_prune: Callable[..., Any], self: Any, *args: Any, **kwargs: Any) -> Any:
    pdir = _profile_dir_of_repo(self)
    pre_map = _read_agy_sessions_map(pdir) if pdir is not None else {}
    outcome = orig_prune(self, *args, **kwargs)
    removed = getattr(outcome, "deleted_ids", None)
    if pre_map and removed:
        _finalize_deleted_agy_sessions(pdir, pre_map, removed)
    return outcome


def _impl_prune_ghost(orig_ghost: Callable[..., Any], self: Any, *args: Any, **kwargs: Any) -> Any:
    pdir = _profile_dir_of_repo(self)
    pre_map = _read_agy_sessions_map(pdir) if pdir is not None else {}
    removed = orig_ghost(self, *args, **kwargs)
    if pre_map and removed:
        _finalize_deleted_agy_sessions(pdir, pre_map, removed)
    return removed


def _patch_sqlite_maintenance(mod: Any) -> None:
    cls = getattr(mod, "SQLiteSessionMaintenance", None)
    if cls is None or getattr(cls, "_agy_prune_shimmed", False):
        return

    orig_prune = getattr(cls, "prune_sessions", None)
    if callable(orig_prune) and not getattr(orig_prune, "_agy_shimmed", False):
        @functools.wraps(orig_prune)
        def _wrapped_prune_sessions(self, *args, **kwargs):
            return _dispatch_call("sqlite_maintenance.prune_sessions", orig_prune, self, *args, **kwargs)

        _wrapped_prune_sessions._agy_shimmed = True  # type: ignore[attr-defined]
        _record_attr_patch("persistence.sqlite.housekeeping.maintenance", cls, "prune_sessions", _wrapped_prune_sessions)

    orig_ghost = getattr(cls, "prune_empty_ghost_sessions", None)
    if callable(orig_ghost) and not getattr(orig_ghost, "_agy_shimmed", False):
        @functools.wraps(orig_ghost)
        def _wrapped_prune_ghost(self, *args, **kwargs):
            return _dispatch_call("sqlite_maintenance.prune_ghost", orig_ghost, self, *args, **kwargs)

        _wrapped_prune_ghost._agy_shimmed = True  # type: ignore[attr-defined]
        _record_attr_patch("persistence.sqlite.housekeeping.maintenance", cls, "prune_empty_ghost_sessions", _wrapped_prune_ghost)

    _record_attr_patch("persistence.sqlite.housekeeping.maintenance", cls, "_agy_prune_shimmed", True)


def _reset_agy_session_on_rewind_conn(
    conn: Any, session_id: str, *, profile_dir: Optional[Path] = None
) -> Optional[dict[str, Any]]:
    """Pure SQLite reset inside an active write transaction: read full AGY handle + counters,
    increment ``agy_acp_binding_epoch``, strip AGY binding keys, and return a detach record
    without performing any external IO or in-memory cache mutation."""
    if not session_id:
        return None
    row = conn.execute(
        """
        SELECT model, model_config,
               COALESCE(api_call_count, 0),
               COALESCE(input_tokens, 0),
               COALESCE(cache_read_tokens, 0),
               COALESCE(cache_write_tokens, 0),
               COALESCE(output_tokens, 0),
               started_at, ended_at, last_activity_at
        FROM sessions WHERE id = ?
        """,
        (session_id,),
    ).fetchone()
    if row is None:
        return None
    model, raw_mc, api_calls, s_in, s_cr, s_cw, s_out, started_at, ended_at, last_act = row
    if not raw_mc or ("agy_acp_session" not in str(raw_mc) and "agy_acp_context" not in str(raw_mc)):
        return None
    try:
        mc = json.loads(raw_mc) if isinstance(raw_mc, (str, bytes, bytearray)) else dict(raw_mc)
    except Exception:
        return None
    if not isinstance(mc, dict):
        return None
    agy_state = mc.get("agy_acp_session") if isinstance(mc.get("agy_acp_session"), dict) else {}
    old_agy_sid = str(agy_state.get("session_id") or "").strip()
    old_account = str(agy_state.get("account_id") or "system").strip() or "system"
    changed = False
    for key in ("agy_acp_session", "agy_acp_context", _NATIVE_USAGE_CONFIG_KEY, "agy_acp_native_usage"):
        if key in mc:
            mc.pop(key, None)
            changed = True
    if not changed:
        return None
    raw_epoch = mc.get(_BINDING_EPOCH_KEY)
    prev_epoch = raw_epoch if (isinstance(raw_epoch, int) and not isinstance(raw_epoch, bool)) else 0
    mc[_BINDING_EPOCH_KEY] = prev_epoch + 1
    extra_child_sids = _read_extra_child_sids_by_parent(conn, str(session_id)).get(str(session_id), [])
    conn.execute(
        "UPDATE sessions SET model_config = ? WHERE id = ?",
        (json.dumps(mc, ensure_ascii=False), session_id),
    )
    return {
        "hermes_sid": str(session_id),
        "account_id": old_account,
        "agy_sid": old_agy_sid,
        "model": str(model or ""),
        "api_calls": int(api_calls or 0),
        "input_tokens": int(s_in or 0),
        "cache_read_tokens": int(s_cr or 0),
        "cache_write_tokens": int(s_cw or 0),
        "output_tokens": int(s_out or 0),
        "ts_s": last_act or ended_at or started_at,
        "usage_step_offset": max(0, int(agy_state.get("usage_step_offset") or 0)),
        "handoff_child_sids": list(agy_state.get("handoff_child_sids") or ()),
        "extra_child_sids": list(extra_child_sids),
        "profile_dir": str(profile_dir.resolve()) if profile_dir is not None else "",
    }


def _clear_agy_rewind_caches(
    session_id: str,
    old_account: str,
    old_agy_sid: str,
    *,
    profile_dir: Optional[Path] = None,
    record: Optional[dict[str, Any]] = None,
) -> None:
    """Post-commit side effects: clear process & live-agent caches, evict pooled CLI,
    snapshot usage with full handoff offsets into ledger, and clean unreferenced AGY files."""
    with contextlib.suppress(Exception):
        from . import adapter as _adp

        _adp._memory.pop(_adp._memory_key(session_id), None)
    with contextlib.suppress(Exception):
        from . import host_context as _hc

        _hc._memory.pop(_hc._memory_key(session_id), None)
    with contextlib.suppress(Exception):
        from . import native_usage as _nu

        with _nu._lock:
            for mk in [k for k in _nu._memory if isinstance(k, tuple) and len(k) == 2 and k[1] == session_id]:
                _nu._memory.pop(mk, None)
    for agent in _iter_tracked_agents():
        with contextlib.suppress(Exception):
            views = getattr(agent, "_agy_acp_native_usage", None)
            if isinstance(views, dict):
                views.pop(session_id, None)
            live_tps = getattr(agent, "_agy_live_tps", None)
            if isinstance(live_tps, tuple) and len(live_tps) == 2 and live_tps[0] == session_id:
                agent._agy_live_tps = None
            last_tu = getattr(agent, "_agy_last_turn_usage", None)
            if isinstance(last_tu, tuple) and len(last_tu) >= 1 and last_tu[0] == session_id:
                agent._agy_last_turn_usage = None
            partial = getattr(agent, "_agy_partial_interrupted", None)
            if isinstance(partial, tuple) and len(partial) >= 1 and partial[0] == session_id:
                agent._agy_partial_interrupted = None

    if old_agy_sid:
        with contextlib.suppress(Exception):
            from . import acp_client

            acp_client.evict_pooled_session(old_agy_sid, close_bridges=True)
        pdir = profile_dir
        if pdir is None and isinstance(record, dict) and record.get("profile_dir"):
            pdir = Path(record["profile_dir"])
        if pdir is not None:
            pdir_resolved = pdir.resolve()
            snap_rec = dict(record) if isinstance(record, dict) else {"account_id": old_account, "agy_sid": old_agy_sid}
            snap_rec.setdefault("hermes_sid", session_id)
            snap_rec.setdefault("account_id", old_account)
            snap_rec.setdefault("agy_sid", old_agy_sid)
            with contextlib.suppress(Exception):
                from ..accounts import account_usage

                account_usage.snapshot_sessions_before_delete(
                    pdir_resolved,
                    [snap_rec],
                    mark_deleted=False,
                )
                post_map = _read_agy_sessions_map(pdir_resolved)
                surviving_refs = {(r["account_id"], r["agy_sid"]) for r in post_map.values()}
                if (old_account, old_agy_sid) not in surviving_refs:
                    account_usage.cleanup_agy_session_files(pdir_resolved, old_account, old_agy_sid)
        logger.info(
            "agy rewind sync: detached agy_sid=%s from session=%s",
            old_agy_sid[:12],
            session_id[:24],
        )


def _enqueue_pending_detach(rec: dict[str, Any]) -> None:
    sid = str(rec.get("hermes_sid") or "")
    if not sid:
        return
    q = _PENDING_DETACH_QUEUE.get()
    if q is not None:
        # Overwrite same-session slot so SQLITE_BUSY retries never duplicate side effects.
        q[sid] = rec
        return
    with _LOCK:
        _STATE["orphan_detaches"][sid] = rec


def _flush_detach_records(records: dict[str, dict[str, Any]]) -> None:
    for sid, rec in list(records.items()):
        pdir_str = rec.get("profile_dir") or ""
        pdir = Path(pdir_str) if pdir_str else None
        _clear_agy_rewind_caches(
            sid,
            str(rec.get("account_id") or "system"),
            str(rec.get("agy_sid") or ""),
            profile_dir=pdir,
            record=rec,
        )


def _drain_orphan_detaches(session_id: Optional[str] = None) -> None:
    with _LOCK:
        orphans: dict[str, dict[str, Any]] = _STATE["orphan_detaches"]
        if not orphans:
            return
        if session_id is not None:
            rec = orphans.pop(session_id, None)
            picked = {session_id: rec} if rec is not None else {}
        else:
            picked = dict(orphans)
            orphans.clear()
    if picked:
        _flush_detach_records(picked)


def _profile_dir_of_holder(holder: Any) -> Optional[Path]:
    with contextlib.suppress(Exception):
        db_path = getattr(holder, "db_path", None)
        if db_path:
            return Path(db_path).resolve().parent
    return None


def _impl_mutate(orig_mutate: Callable[..., Any], holder: Any, *args: Any, **kwargs: Any) -> Any:
    operation = kwargs.get("operation")
    prepare_only = bool(kwargs.get("prepare_only", False))
    pdir = None
    pre_map: dict[str, dict[str, Any]] = {}
    if operation == "delete" and not prepare_only:
        with contextlib.suppress(Exception):
            db_path = getattr(holder, "db_path", None)
            if db_path:
                pdir = Path(db_path).resolve().parent
                pre_map = _read_agy_sessions_map(pdir)
    outer_q = _PENDING_DETACH_QUEUE.get()
    if outer_q is None:
        local_q: dict[str, dict[str, Any]] = {}
        tok = _PENDING_DETACH_QUEUE.set(local_q)
    else:
        local_q = outer_q
        tok = None
    committed = False
    try:
        out = orig_mutate(holder, *args, **kwargs)
        committed = True
    finally:
        if tok is not None:
            _PENDING_DETACH_QUEUE.reset(tok)
            if committed and local_q:
                _flush_detach_records(local_q)
            else:
                local_q.clear()
    if pre_map and pdir is not None and isinstance(out, tuple) and len(out) >= 3:
        _result, gone, replayed = out[0], out[1], out[2]
        if not replayed and gone is not None and getattr(gone, "reason", None) == "delete":
            removed = getattr(gone, "session_ids", None)
            if removed:
                _finalize_deleted_agy_sessions(pdir, pre_map, removed)
    return out


def _patch_authority_mutation(mod: Any) -> None:
    orig_mutate = getattr(mod, "mutate_runtime_session", None)
    if not callable(orig_mutate) or getattr(orig_mutate, "_agy_shimmed", False):
        return

    @functools.wraps(orig_mutate)
    def _wrapped_mutate(holder, *args, **kwargs):
        return _dispatch_call("mutate_runtime_session", orig_mutate, holder, *args, **kwargs)

    _wrapped_mutate._agy_shimmed = True  # type: ignore[attr-defined]
    _record_attr_patch("persistence.sqlite.authority._mutation", mod, "mutate_runtime_session", _wrapped_mutate)
    # Also update any already-imported caller that bound `from ._mutation import mutate_runtime_session`.
    with contextlib.suppress(Exception):
        for mname in ("persistence.sqlite.authority.runtime", "persistence.sqlite.authority"):
            m = sys.modules.get(mname)
            if m is not None and getattr(m, "mutate_runtime_session", None) is orig_mutate:
                _record_attr_patch("persistence.sqlite.authority._mutation", m, "mutate_runtime_session", _wrapped_mutate)


def _impl_execute_write(orig_exec_write: Callable[..., Any], holder: Any, *args: Any, **kwargs: Any) -> Any:
    outer_q = _PENDING_DETACH_QUEUE.get()
    if outer_q is not None:
        return orig_exec_write(holder, *args, **kwargs)
    local_q: dict[str, dict[str, Any]] = {}
    tok = _PENDING_DETACH_QUEUE.set(local_q)
    committed = False
    try:
        out = orig_exec_write(holder, *args, **kwargs)
        committed = True
        return out
    finally:
        _PENDING_DETACH_QUEUE.reset(tok)
        if committed and local_q:
            _flush_detach_records(local_q)
        else:
            local_q.clear()


def _patch_store_holder(mod: Any) -> None:
    cls = getattr(mod, "StoreHolder", None)
    orig_exec = getattr(cls, "_execute_write", None) if cls is not None else None
    if cls is None or not callable(orig_exec) or getattr(orig_exec, "_agy_shimmed", False):
        return

    @functools.wraps(orig_exec)
    def _wrapped_execute_write(self, *args, **kwargs):
        return _dispatch_call("execute_write", orig_exec, self, *args, **kwargs)

    _wrapped_execute_write._agy_shimmed = True  # type: ignore[attr-defined]
    _record_attr_patch("persistence.sqlite._holder", cls, "_execute_write", _wrapped_execute_write)


def _impl_rewind(
    orig_rewind: Callable[..., Any], holder: Any, conn: Any, session_id: Any, target_message_id: Any, *args: Any, **kwargs: Any
) -> Any:
    out = orig_rewind(holder, conn, session_id, target_message_id, *args, **kwargs)
    with contextlib.suppress(Exception):
        ids = out[1] if isinstance(out, tuple) and len(out) >= 2 else None
        repl_id = out[3] if isinstance(out, tuple) and len(out) >= 4 else None
        if ids or repl_id is not None:
            detached = _reset_agy_session_on_rewind_conn(
                conn, str(session_id or ""), profile_dir=_profile_dir_of_holder(holder)
            )
            if detached is not None:
                _enqueue_pending_detach(detached)
    return out


def _patch_rewind_transcript(mod: Any) -> None:
    orig_rewind = getattr(mod, "rewind_in_transaction", None)
    if not callable(orig_rewind) or getattr(orig_rewind, "_agy_shimmed", False):
        return

    @functools.wraps(orig_rewind)
    def _wrapped_rewind(holder, conn, session_id, target_message_id, *args, **kwargs):
        return _dispatch_call("rewind", orig_rewind, holder, conn, session_id, target_message_id, *args, **kwargs)

    _wrapped_rewind._agy_shimmed = True  # type: ignore[attr-defined]
    _record_attr_patch("persistence.sqlite.conversation._store.mutation_transcript", mod, "rewind_in_transaction", _wrapped_rewind)
    with contextlib.suppress(Exception):
        for mname in (
            "persistence.sqlite.authority._mutation",
            "persistence.sqlite.authority._admission_owner",
            "persistence.sqlite.conversation._store.messages",
            "persistence.sqlite.conversation._store.rewind",
        ):
            m = sys.modules.get(mname)
            if m is not None and getattr(m, "rewind_in_transaction", None) is orig_rewind:
                _record_attr_patch(
                    "persistence.sqlite.conversation._store.mutation_transcript",
                    m,
                    "rewind_in_transaction",
                    _wrapped_rewind,
                )


def _impl_replace(
    orig_replace: Callable[..., Any], holder: Any, conn: Any, session_id: Any, messages: Any, *args: Any, **kwargs: Any
) -> Any:
    out = orig_replace(holder, conn, session_id, messages, *args, **kwargs)
    with contextlib.suppress(Exception):
        detached = _reset_agy_session_on_rewind_conn(
            conn, str(session_id or ""), profile_dir=_profile_dir_of_holder(holder)
        )
        if detached is not None:
            _enqueue_pending_detach(detached)
    return out


def _patch_replace_messages(mod: Any) -> None:
    orig_replace = getattr(mod, "replace_messages_in_transaction", None)
    if not callable(orig_replace) or getattr(orig_replace, "_agy_shimmed", False):
        return

    @functools.wraps(orig_replace)
    def _wrapped_replace(holder, conn, session_id, messages, *args, **kwargs):
        return _dispatch_call("replace", orig_replace, holder, conn, session_id, messages, *args, **kwargs)

    _wrapped_replace._agy_shimmed = True  # type: ignore[attr-defined]
    _record_attr_patch("persistence.sqlite.conversation._store.messages", mod, "replace_messages_in_transaction", _wrapped_replace)
    with contextlib.suppress(Exception):
        for mname in ("persistence.sqlite.authority._admission_owner",):
            m = sys.modules.get(mname)
            if m is not None and getattr(m, "replace_messages_in_transaction", None) is orig_replace:
                _record_attr_patch(
                    "persistence.sqlite.conversation._store.messages",
                    m,
                    "replace_messages_in_transaction",
                    _wrapped_replace,
                )


def install_session_delete_hooks() -> None:
    """Ensure session-delete, prune, and rewind hooks are active even in dashboard-only processes."""
    install()
    for fullname in (
        "persistence.sqlite._holder",
        "persistence.sqlite.conversation.sessions",
        "persistence.sqlite.housekeeping.maintenance",
        "persistence.sqlite.authority._mutation",
        "persistence.sqlite.conversation._store.mutation_transcript",
        "persistence.sqlite.conversation._store.messages",
    ):
        mod = sys.modules.get(fullname)
        if mod is not None:
            _apply_target_hook(fullname, mod)


# ── 7. TUI Gateway Hooks (model.options session_ctx + _get_usage) ────────────────────────────


def _impl_tui_model_options(
    orig_mo: Callable[..., Any], srv: Any, rid: Any, params: dict, *args: Any, **kwargs: Any
) -> Any:
    sid = str((params or {}).get("session_id") or "").strip()
    agent = None
    with contextlib.suppress(Exception):
        sa = getattr(srv, "_session_agent", None)
        if callable(sa):
            agent = sa(params)
    ctx = {"agent": agent, "session_id": sid} if (sid or agent is not None) else None
    tok = _PICKER_SESSION_CTX.set(ctx)
    try:
        return orig_mo(rid, params, *args, **kwargs)
    finally:
        _PICKER_SESSION_CTX.reset(tok)


def _impl_get_usage(orig_get_usage: Callable[..., Any], agent: Any, *args: Any, **kwargs: Any) -> dict:
    _track_agent(agent)
    usage = orig_get_usage(agent, *args, **kwargs)
    if isinstance(usage, dict) and agent is not None and _is_agy_provider(getattr(agent, "provider", None)):
        sid = getattr(agent, "session_id", None)
        _apply_native_usage_to_dict(
            usage,
            _native_usage_view(agent, sid),
            _live_or_persisted_tps(agent, sid),
        )
    return usage


def _patch_tui_gateway(srv: Any) -> None:
    methods = getattr(srv, "_methods", None)
    if isinstance(methods, dict) and "model.options" in methods:
        orig_mo = methods["model.options"]
        if not getattr(orig_mo, "_agy_shimmed", False):
            @functools.wraps(orig_mo)
            def _wrapped_model_options(rid, params: dict, *args, **kwargs):
                return _dispatch_call("tui_model_options", orig_mo, srv, rid, params, *args, **kwargs)

            _wrapped_model_options._agy_shimmed = True  # type: ignore[attr-defined]
            _record_dict_patch("tui_gateway.server", methods, "model.options", _wrapped_model_options)

    orig_get_usage = getattr(srv, "_get_usage", None)
    if callable(orig_get_usage) and not getattr(orig_get_usage, "_agy_shimmed", False):
        @functools.wraps(orig_get_usage)
        def _wrapped_get_usage(agent, *args, **kwargs) -> dict:
            return _dispatch_call("tui_get_usage", orig_get_usage, agent, *args, **kwargs)

        _wrapped_get_usage._agy_shimmed = True  # type: ignore[attr-defined]
        _record_attr_patch("tui_gateway.server", srv, "_get_usage", _wrapped_get_usage)


def _propagate_child_worktree_info(run: Any) -> None:
    info = getattr(run, "worktree_info", None)
    child = getattr(run, "child", None)
    if isinstance(info, dict) and child is not None:
        child._delegate_worktree_info = dict(info)


def _impl_child_seed_workspace(orig_seed: Callable[..., Any], self: Any, *args: Any, **kwargs: Any) -> Any:
    out = orig_seed(self, *args, **kwargs)
    _propagate_child_worktree_info(self)
    return out


def _impl_child_await(orig_await: Callable[..., Any], self: Any, *args: Any, **kwargs: Any) -> Any:
    _propagate_child_worktree_info(self)
    return orig_await(self, *args, **kwargs)


def _patch_delegate_tool_child_run(mod: Any) -> None:
    cls = getattr(mod, "_ChildRun", None)
    if cls is None:
        return
    target_name = getattr(mod, "__name__", None) or "agent.subagents.child_run"
    orig_seed = getattr(cls, "seed_workspace", None)
    if callable(orig_seed) and not getattr(orig_seed, "_agy_shimmed", False):
        @functools.wraps(orig_seed)
        def _wrapped_seed(self, *args, **kwargs):
            return _dispatch_call("child_seed_workspace", orig_seed, self, *args, **kwargs)

        _wrapped_seed._agy_shimmed = True  # type: ignore[attr-defined]
        _record_attr_patch(target_name, cls, "seed_workspace", _wrapped_seed)

    orig_await = getattr(cls, "await_child", None)
    if callable(orig_await) and not getattr(orig_await, "_agy_shimmed", False):
        @functools.wraps(orig_await)
        def _wrapped_await(self, *args, **kwargs):
            return _dispatch_call("child_await", orig_await, self, *args, **kwargs)

        _wrapped_await._agy_shimmed = True  # type: ignore[attr-defined]
        _record_attr_patch(target_name, cls, "await_child", _wrapped_await)


# ── 8. Post-Import Hook Registry (Zero Circular Imports) ─────────────────────────────────────


_TARGET_SPECS: dict[str, tuple[tuple[str, ...], Callable[[Any], None]]] = {
    "agent.transports": (("register_transport", "registered_api_modes"), _patch_transports),
    "hermes_cli.runtime_provider_backends": (("_resolve_external_process_runtime",), _patch_runtime_provider_backends),
    "hermes_cli.runtime_provider": (("_resolve_external_process_runtime",), _patch_runtime_provider),
    "agent.agent_init": (("_build_client",), _patch_agent_init),
    "agent.agent_runtime_helpers": (("switch_model", "_build_switched_client"), _patch_agent_runtime_helpers),
    "hermes_cli.inventory": (
        ("_external_process_signed_in", "build_models_payload", "_apply_usage", "_apply_capabilities"),
        _patch_inventory,
    ),
    "hermes_cli.models_validate": (("validate_requested_model",), _patch_models_validate),
    "agent.conversation_loop": (("_turn_without_loop",), _patch_conversation_loop),
    "agent.turn_finalizer": (("_micro_compact_after_turn",), _patch_turn_finalizer),
    "agent.turn_context_compaction": (("run_turn_start_compaction",), _patch_turn_context_compaction),
    "agent.turn_context": (("build_api_messages",), _patch_turn_context),
    "agent.turn_request_assembly": (("build_api_messages",), _patch_turn_request_assembly),
    "gateway.local_viewer_events": (("wire", "_TURN_ATTRS"), _patch_local_viewer_events),
    "gateway.session_usage": (("usage_stats", "tui_usage", "snapshot_usage"), _patch_session_usage),
    "gateway.session_controls": (("AuthorityConnection",), _patch_session_controls),
    "gateway.session_tui_reads": (("context_breakdown",), _patch_session_tui_reads),
    "gateway.session_tui_ops": (("context_breakdown",), _patch_session_tui_ops),
    "gateway.session_config": (("model_options",), _patch_session_config),
    "gateway.session_mutations": (("write_mutation",), _patch_session_mutations),
    "gateway.session_mutation_model": (("prepare_model",), _patch_session_mutation_model),
    "gateway.session_mutation_compress": (("prepare_compress",), _patch_compress),
    "agent.subagents.child_run": (("_ChildRun",), _patch_delegate_tool_child_run),
    "persistence.sqlite._holder": (("StoreHolder",), _patch_store_holder),
    "persistence.sqlite.conversation.sessions": (("SQLiteSessionRepository",), _patch_sqlite_sessions),
    "persistence.sqlite.housekeeping.maintenance": (("SQLiteSessionMaintenance",), _patch_sqlite_maintenance),
    "persistence.sqlite.authority._mutation": (("mutate_runtime_session",), _patch_authority_mutation),
    "persistence.sqlite.conversation._store.mutation_transcript": (("rewind_in_transaction",), _patch_rewind_transcript),
    "persistence.sqlite.conversation._store.messages": (("replace_messages_in_transaction",), _patch_replace_messages),
    "tui_gateway.server": (("_methods",), _patch_tui_gateway),
}

# Optional pre-v1.0.0 module paths hooked opportunistically when loaded without polluting live
# v1.0.0 contract checks or ``get_shim_health()["pending"]``.
_LEGACY_TARGET_SPECS: dict[str, tuple[tuple[str, ...], Callable[[Any], None]]] = {
    "tools.delegate_tool_child_run": (("_ChildRun",), _patch_delegate_tool_child_run),
}


def _missing_attrs(mod: Any, required_attrs: tuple[str, ...]) -> tuple[str, ...]:
    return tuple(attr for attr in required_attrs if not hasattr(mod, attr))


def _target_ready(mod: Any, required_attrs: tuple[str, ...]) -> bool:
    return not _missing_attrs(mod, required_attrs)


def _apply_target_hook(fullname: str, mod: Any) -> bool:
    spec = _TARGET_SPECS.get(fullname) or _LEGACY_TARGET_SPECS.get(fullname)
    if spec is None:
        return False
    required_attrs, hook = spec
    with _LOCK:
        if _STATE.get("uninstalled"):
            return False
        if fullname in _PATCHED_MODULES:
            return True
        if fullname in _CORE_TURN_GROUP and any(m in _DEGRADED_TARGETS for m in _CORE_TURN_GROUP):
            _DEGRADED_TARGETS[fullname] = {
                "missing_attrs": [],
                "error": "core_turn_group_degraded",
                "group": "core_turn",
            }
            return False
        missing = _missing_attrs(mod, required_attrs)
        if missing:
            warn_key = (fullname, missing)
            if warn_key not in _WARNED_MISSING:
                _WARNED_MISSING.add(warn_key)
                logger.warning(
                    "agy host_shim: %s missing required attributes %s; degrading cleanly",
                    fullname,
                    ", ".join(missing),
                )
            _DEGRADED_TARGETS[fullname] = {
                "missing_attrs": list(missing),
                "error": "missing_required_attributes",
                "group": "core_turn" if fullname in _CORE_TURN_GROUP else "auxiliary",
            }
            if fullname in _CORE_TURN_GROUP:
                _rollback_targets(_CORE_TURN_GROUP)
            return False
        try:
            hook(mod)
            _DEGRADED_TARGETS.pop(fullname, None)
            _PATCHED_MODULES.add(fullname)
            return True
        except Exception as exc:
            _rollback_targets({fullname})
            _DEGRADED_TARGETS[fullname] = {
                "missing_attrs": [],
                "error": str(exc),
                "group": "core_turn" if fullname in _CORE_TURN_GROUP else "auxiliary",
            }
            if fullname in _CORE_TURN_GROUP:
                _rollback_targets(_CORE_TURN_GROUP)
            logger.warning("agy host_shim: %s patch failed: %s", fullname, exc)
            return False


def _module_is_initializing(mod: Any) -> bool:
    spec = getattr(mod, "__spec__", None)
    return bool(getattr(spec, "_initializing", False))


# Optional attributes added in newer shim revisions on modules that an older in-process
# shim may have already added to ``_PATCHED_MODULES``; checked during ``flush()`` so hot-reload
# upgrades install newly introduced wrappers idempotently without re-wrapping existing ones.
_UPGRADEABLE_ATTRS: dict[str, tuple[str, ...]] = {
    "agent.agent_runtime_helpers": ("_rebuild_primary_client",),
    "agent.turn_finalizer": ("_rollback_interrupted_preflight_display",),
}


def flush() -> None:
    """Patch any target module that is already loaded and initialized in ``sys.modules``."""
    _drain_orphan_detaches()
    if _STATE.get("uninstalled"):
        return
    for fullname in (*_TARGET_SPECS, *_LEGACY_TARGET_SPECS):
        mod = sys.modules.get(fullname)
        if mod is None or _module_is_initializing(mod):
            continue
        if fullname in _PATCHED_MODULES:
            extra_attrs = _UPGRADEABLE_ATTRS.get(fullname)
            if not extra_attrs:
                continue
            needs_upgrade = any(
                callable(getattr(mod, attr, None))
                and not getattr(getattr(mod, attr, None), "_agy_shimmed", False)
                for attr in extra_attrs
            )
            if not needs_upgrade:
                continue
            spec = _TARGET_SPECS.get(fullname) or _LEGACY_TARGET_SPECS.get(fullname)
            if spec is not None:
                with _LOCK:
                    if not _STATE.get("uninstalled"):
                        try:
                            spec[1](mod)
                        except Exception as exc:
                            logger.warning("agy host_shim: %s upgrade patch failed: %s", fullname, exc)
            continue
        _apply_target_hook(fullname, mod)


def get_shim_health() -> dict[str, Any]:
    """Return structured health diagnostics for installed host hooks and degraded targets."""
    exec_gate: dict[str, Any] = {"ok": True, "status": "pending"}
    if "agent.tool_executor" in sys.modules:
        try:
            from .host_tools import check_executor_gate_contract

            gate_ok, gate_reason = check_executor_gate_contract()
            exec_gate = {"ok": gate_ok, "reason": gate_reason}
        except Exception as exc:
            exec_gate = {"ok": False, "reason": f"check failed: {type(exc).__name__}"}
    with _LOCK:
        core_degraded = [m for m in _CORE_TURN_MODULES if m in _DEGRADED_TARGETS]
        return {
            "installed": not _STATE.get("uninstalled", False),
            "synthetic_registry": bool(_STATE.get("synthetic_registry", False)),
            "patched": sorted(_PATCHED_MODULES),
            "pending": sorted(
                k for k in _TARGET_SPECS if k not in _PATCHED_MODULES and k not in _DEGRADED_TARGETS
            ),
            "degraded": {k: dict(v) for k, v in _DEGRADED_TARGETS.items()},
            "executor_gate": exec_gate,
            "groups": {
                "core_turn": {
                    "ok": not core_degraded,
                    "patched": [m for m in _CORE_TURN_MODULES if m in _PATCHED_MODULES],
                    "degraded": core_degraded,
                },
            },
            "healthy": (
                not bool(_DEGRADED_TARGETS)
                and not _STATE.get("uninstalled", False)
                and bool(exec_gate.get("ok", True))
            ),
        }


class _PostImportLoader:
    """Thin loader wrapper that applies a target patch right after ``exec_module`` completes."""

    def __init__(self, loader: Any, fullname: str) -> None:
        self._loader = loader
        self._fullname = fullname

    def create_module(self, spec: Any) -> Any:
        if hasattr(self._loader, "create_module"):
            return self._loader.create_module(spec)
        return None

    def exec_module(self, module: Any) -> None:
        self._loader.exec_module(module)
        apply_fn = _STATE["dispatch"].get("apply_target_hook", _apply_target_hook)
        flush_fn = _STATE["dispatch"].get("flush", flush)
        apply_fn(self._fullname, module)
        flush_fn()

    def __getattr__(self, name: str) -> Any:
        return getattr(self._loader, name)


class _AgyPostImportFinder:
    """MetaPathFinder that hooks target Hermes modules right after import without eager imports."""

    _agy_post_import_finder = True

    def __init__(self) -> None:
        self._local = threading.local()

    def find_spec(self, fullname: str, path: Any, target: Any = None) -> Any:
        if _STATE.get("uninstalled"):
            return None
        if (fullname not in _TARGET_SPECS and fullname not in _LEGACY_TARGET_SPECS) or fullname in _PATCHED_MODULES:
            return None
        active: set[str] | None = getattr(self._local, "active", None)
        if active is None:
            active = set()
            self._local.active = active
        if fullname in active:
            return None
        active.add(fullname)
        try:
            for finder in list(sys.meta_path):
                if finder is self or getattr(finder, "_agy_post_import_finder", False):
                    continue
                find_spec = getattr(finder, "find_spec", None)
                if not callable(find_spec):
                    continue
                spec = find_spec(fullname, path, target)
                if spec is not None:
                    if spec.loader is not None and hasattr(spec.loader, "exec_module"):
                        spec.loader = _PostImportLoader(spec.loader, fullname)
                    return spec
            return None
        finally:
            active.discard(fullname)


# ── Dispatch Table Registration (Hot-Reload Safe) ────────────────────────────────────────────


def _refresh_dispatch_table() -> None:
    _STATE["active_module"] = sys.modules.get(__name__)
    _STATE["dispatch"].update({
        "resolve": _impl_resolve,
        "build_client": _impl_build_client,
        "load_tools": _impl_load_tools,
        "build_switched_client": _impl_build_switched_client,
        "switch_model": _impl_switch_model,
        "rebuild_primary_client": _impl_rebuild_primary_client,
        "signed_in": _impl_signed_in,
        "build_models": _impl_build_models,
        "apply_usage": _impl_apply_usage,
        "apply_caps": _impl_apply_caps,
        "validate_model": _impl_validate_model,
        "turn_without_loop": _impl_turn_without_loop,
        "micro_compact": _impl_micro_compact,
        "rollback_preflight": _impl_rollback_preflight,
        "run_turn_start_compaction": _impl_run_turn_start_compaction,
        "build_api_messages": _impl_build_api_messages,
        "wire": _impl_wire,
        "usage_stats": _impl_usage_stats,
        "tui_usage": _impl_tui_usage,
        "snapshot_usage": _impl_snapshot_usage,
        "session_stats": _impl_session_stats,
        "resume": _impl_resume,
        "context_breakdown": _impl_context_breakdown,
        "model_options": _impl_model_options,
        "write_mutation": _impl_write_mutation,
        "prepare_model": _impl_prepare_model,
        "prepare_compress": _impl_prepare_compress,
        "child_seed_workspace": _impl_child_seed_workspace,
        "child_await": _impl_child_await,
        "sqlite_sessions.delete": _impl_tuple_delete,
        "sqlite_sessions.delete_if_empty": _impl_tuple_delete,
        "sqlite_sessions.delete_empty": _impl_tuple_delete,
        "sqlite_sessions.delete_many": _impl_delete_many,
        "sqlite_maintenance.prune_sessions": _impl_prune_sessions,
        "sqlite_maintenance.prune_ghost": _impl_prune_ghost,
        "mutate_runtime_session": _impl_mutate,
        "execute_write": _impl_execute_write,
        "rewind": _impl_rewind,
        "replace": _impl_replace,
        "tui_model_options": _impl_tui_model_options,
        "tui_get_usage": _impl_get_usage,
        "apply_target_hook": _apply_target_hook,
        "flush": flush,
    })


_refresh_dispatch_table()
if _PATCHED_MODULES and not _STATE.get("uninstalled"):
    flush()


# ── Entry Points ─────────────────────────────────────────────────────────────────────────────


def install() -> bool:
    """Install zero-host-patch runtime shims without eagerly importing host modules."""
    with _LOCK:
        _refresh_dispatch_table()
        _STATE["uninstalled"] = False
        shimmed = _ensure_registry_module()
        if not any(getattr(f, "_agy_post_import_finder", False) for f in sys.meta_path):
            finder = _AgyPostImportFinder()
            _STATE["finder"] = finder
            sys.meta_path.insert(0, finder)
        flush()
        logger.debug(
            "agy host_shim installed: patched=%s synthetic_registry=%s",
            sorted(_PATCHED_MODULES),
            shimmed,
        )
        return True


def uninstall() -> bool:
    """Cleanly restore all patched host attributes, remove meta_path finder, and drop synthetic registry."""
    with _LOCK:
        _STATE["uninstalled"] = True
        _rollback_targets(set(_PATCHED_MODULES) | {entry[4] for entry in _STATE["originals"]})
        sys.meta_path[:] = [
            f for f in sys.meta_path if not getattr(f, "_agy_post_import_finder", False)
        ]
        _STATE["finder"] = None
        _PATCHED_MODULES.clear()
        _DEGRADED_TARGETS.clear()
        _WARNED_MISSING.clear()
        _STATE["transports_registered"].clear()
        _STATE["orphan_detaches"].clear()
        _STATE["compress_inflight"].clear()
        _STATE["compress_cache"].clear()
        reg_mod = sys.modules.get("agent.turn_runtime_registry")
        if reg_mod is not None and getattr(reg_mod, "_AGY_SHIM_REGISTRY", False):
            sys.modules.pop("agent.turn_runtime_registry", None)
        _STATE["synthetic_registry"] = False
        return True
