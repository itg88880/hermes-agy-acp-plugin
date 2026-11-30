"""Turn-local ACP → MCP → native Hermes subagent delegation bridge.

Exposes three MCP operations to an eligible top-level AGY session when
``plugins.entries.agy-acp-spike.delegation_bridge`` is enabled:

* ``delegate_run`` — start a Hermes subagent on a configured non-ACP target and block until
  completion (zero-polling single round-trip).
* ``delegate_launch`` — start a Hermes subagent asynchronously for parallel fan-out.
* ``delegate_result`` — wait for and read an opaque handle's result.

Targets come strictly from the operator's ``config.yaml`` (``delegation.backends.model_map`` or
``delegation`` section route) with ACP providers excluded to prevent recursion. Callers select a
named target only (never raw URLs, credentials, or providers). In the default ``full`` mode,
children inherit Hermes leaf toolsets (e.g. file/terminal/web, optionally bounded by
``delegation_bridge_toolsets``); setting ``delegation_bridge_mode: tool_free`` restores strict
0-tool chat-completions-only leaves.
"""

from __future__ import annotations

import atexit
from collections.abc import Mapping
from contextlib import ExitStack, contextmanager, suppress
from contextvars import copy_context
from dataclasses import dataclass
import logging
import os
import re
import secrets
from threading import RLock
from time import monotonic
from urllib.parse import urlsplit

logger = logging.getLogger(__name__)

try:
    from agent.subagent_lifecycle import (
        SubagentHandle,
        SubagentLaunchRequest,
        SubagentLifecycleService,
        get_active_subagent_parent,
    )
except ImportError as _exc:
    SubagentHandle = object  # type: ignore[assignment,misc]
    SubagentLaunchRequest = None  # type: ignore[assignment]
    SubagentLifecycleService = None  # type: ignore[assignment]
    get_active_subagent_parent = None  # type: ignore[assignment]
    _LIFECYCLE_IMPORT_ERROR: ImportError | None = _exc
    logger.warning("agy acp: agent.subagent_lifecycle unavailable (%s); delegation bridge disabled", _exc)
else:
    _LIFECYCLE_IMPORT_ERROR = None

from hermes_constants import get_hermes_home

_MAX_CHILDREN = 6
_MAX_GOAL = 12_000
_MAX_CONTEXT = 24_000
_MAX_SUMMARY = 24_000
_DEFAULT_RUN_WAIT = 180
_DEFAULT_RESULT_WAIT = 120
_MAX_WAIT = 300
_TURN_TTL = 600
_MAX_CHILD_TIMEOUT = 60

_ACP_PROVIDERS = frozenset({"agy-acp", "antigravity-native"})
_JOB_KEY = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9_-]{0,47}")
_HANDLE = re.compile(r"[A-Za-z0-9_-]{43}")
_LOOPBACK = frozenset({"127.0.0.1", "::1", "localhost"})
_BACKENDS = frozenset({"default", "model_map"})
_SECTION_ROUTE_KEYS = ("model", "provider", "base_url", "api_key", "api_mode")
_OPTION_KEYS = frozenset({
    "name", "description", "provider", "model", "api_mode", "reasoning_effort", "service_tier",
    "fallback_providers", "daybreak",
})


def _turn_ttl() -> float:
    try:
        from ..core.acp_client import turn_timeout_seconds
        return max(float(_TURN_TTL), float(turn_timeout_seconds()))
    except Exception:
        return float(_TURN_TTL)


class _Refused(RuntimeError):
    """The active profile cannot give this bridge a safe non-ACP child delegation policy."""


def _object(properties: dict, *, required: list[str] | None = None) -> dict:
    return {
        "type": "object",
        "properties": properties,
        "required": list(properties) if required is None else list(required),
        "additionalProperties": False,
    }


def _describe_targets(routes: dict[str, dict], default_target: str) -> str:
    if not routes:
        return "Default configured route."
    chunks: list[str] = []
    for name, route in routes.items():
        prov = str(route.get("provider") or "default")
        model = str(route.get("model") or "auto")
        desc = " ".join(str(route.get("description") or "").split())
        if len(desc) > 100:
            desc = desc[:97] + "..."
        detail = f"{prov}/{model}" + (f" — {desc}" if desc else "")
        chunks.append(f"{name} ({detail})")
    return f"Available targets: {', '.join(chunks)}. Default: {default_target}."


def _build_tool_schemas(routes: dict[str, dict], default_target: str, mode: str) -> dict[str, tuple[str, dict]]:
    targets_note = _describe_targets(routes, default_target)
    target_names = list(routes) or [default_target]
    scope_desc = (
        "tool-free chat-completions Hermes subagent"
        if mode == "tool_free"
        else "full-capability Hermes subagent (with Hermes file/terminal/web tools)"
    )
    target_prop = {
        "type": "string",
        "enum": target_names,
        "description": f"Named target route. {targets_note}",
    }
    goal_prop = {"type": "string", "minLength": 1, "maxLength": _MAX_GOAL}
    context_prop = {
        "type": "string",
        "maxLength": _MAX_CONTEXT,
        "description": "Optional background context, file paths, constraints, or acceptance criteria.",
    }
    key_prop = {"type": "string", "pattern": "^[A-Za-z0-9][A-Za-z0-9_-]{0,47}$"}
    return {
        "delegate_run": (
            f"Run one {scope_desc} on a configured non-AGY target and wait for completion in a single call "
            f"(no polling). {targets_note}",
            _object(
                {
                    "job_key": key_prop,
                    "goal": goal_prop,
                    "target": target_prop,
                    "context": context_prop,
                    "wait_seconds": {
                        "type": "integer",
                        "minimum": 5,
                        "maximum": _MAX_WAIT,
                        "description": f"Seconds to wait for completion (default {_DEFAULT_RUN_WAIT}).",
                    },
                },
                required=["job_key", "goal"],
            ),
        ),
        "delegate_launch": (
            f"Start one {scope_desc} asynchronously and immediately return an opaque handle for parallel fan-out. "
            f"{targets_note}",
            _object(
                {
                    "job_key": key_prop,
                    "goal": goal_prop,
                    "target": target_prop,
                    "context": context_prop,
                },
                required=["job_key", "goal"],
            ),
        ),
        "delegate_result": (
            "Wait for and read an opaque handle from delegate_launch or delegate_run. "
            "Repeated completed reads return the same snapshot (use result_hash to deduplicate).",
            _object(
                {
                    "handle": {"type": "string", "pattern": "^[A-Za-z0-9_-]{43}$"},
                    "wait_seconds": {
                        "type": "integer",
                        "minimum": 0,
                        "maximum": _MAX_WAIT,
                        "description": f"Seconds to wait before returning if still running (default {_DEFAULT_RESULT_WAIT}).",
                    },
                },
                required=["handle"],
            ),
        ),
    }


_FALLBACK_SCHEMAS = _build_tool_schemas({"default": {"provider": "default", "model": "default"}}, "default", "full")


@dataclass
class _Job:
    goal: str
    key: str
    opaque: str
    native: SubagentHandle
    target: str = "default"
    provider: str = ""
    model: str = ""
    terminal: dict | None = None


class _Scope:
    """One unexported capability table. Never accepts a native handle, parent, profile, or raw route from MCP."""

    def __init__(self, agent, session_id):
        self.agent = agent
        self.session_id = session_id
        self.home = get_hermes_home().resolve()
        self.context = copy_context()
        self.namespace = secrets.token_hex(16)
        if SubagentLifecycleService is None or get_active_subagent_parent is None:
            raise _Refused("ACP delegation bridge is unavailable on this Hermes host.")
        _policy, routes, default_target, mode, configured_toolsets = _require_policy(agent, session_id)
        self.routes = routes
        self.default_target = default_target
        self.mode = mode
        self.configured_toolsets = configured_toolsets
        self.schemas = _build_tool_schemas(routes, default_target, mode)
        self.lifecycle = SubagentLifecycleService(get_active_subagent_parent)
        self.lock = RLock()
        self.closed = False
        self.deadline = monotonic() + _turn_ttl()
        self.jobs: dict[str, _Job] = {}
        self.by_key: dict[str, _Job] = {}

    def call(self, name, arguments):
        return self.context.copy().run(self._call, name, arguments)

    def _active_unlocked(self) -> bool:
        return not (
            self.closed
            or monotonic() >= self.deadline
            or getattr(self.agent, "_interrupt_requested", False)
            or get_active_subagent_parent() is not self.agent
            or self.agent.session_id != self.session_id
            or get_hermes_home().resolve() != self.home
        )

    def _call(self, name, arguments):
        if name not in {"delegate_run", "delegate_launch", "delegate_result"}:
            return {"error": "UNKNOWN_TOOL"}
        if not isinstance(arguments, dict):
            return {"error": "INVALID_ARGUMENTS"}
        try:
            if name == "delegate_run":
                return self._run(arguments)
            if name == "delegate_launch":
                with self.lock:
                    if not self._active_unlocked():
                        return {"error": "SCOPE_CLOSED"}
                    job_or_err = self._launch_locked(arguments, allow_wait_arg=False)
                if isinstance(job_or_err, dict):
                    return job_or_err
                return {
                    "job_key": job_or_err.key,
                    "handle": job_or_err.opaque,
                    "target": job_or_err.target,
                    "provider": job_or_err.provider,
                    "model": job_or_err.model,
                }
            return self._result(arguments)
        except Exception:
            logger.warning("ACP delegation bridge: native %s failed", name, exc_info=True)
            return {"error": "NATIVE_DELEGATION_ERROR"}

    def _resolve_toolsets(self) -> tuple[tuple[str, ...] | None, dict[str, str]]:
        if self.mode == "tool_free":
            return ("delegation",), {}
        parent_enabled = getattr(self.agent, "enabled_toolsets", None)
        if self.configured_toolsets:
            if parent_enabled is not None:
                allowed = tuple(t for t in self.configured_toolsets if t in set(parent_enabled))
            else:
                allowed = tuple(self.configured_toolsets)
            return (allowed or None), {}
        return None, {}

    def _launch_locked(self, args: dict, *, allow_wait_arg: bool) -> _Job | dict:
        allowed_keys = {"job_key", "goal", "target", "context"} | ({"wait_seconds"} if allow_wait_arg else set())
        if not set(args).issubset(allowed_keys):
            return {"error": "INVALID_ARGUMENTS"}
        key, goal = args.get("job_key"), args.get("goal")
        target = args.get("target")
        context = args.get("context")
        if (
            not isinstance(key, str)
            or not _JOB_KEY.fullmatch(key)
            or not isinstance(goal, str)
            or not goal.strip()
            or len(goal) > _MAX_GOAL
        ):
            return {"error": "INVALID_ARGUMENTS"}
        if context is not None and (not isinstance(context, str) or len(context) > _MAX_CONTEXT):
            return {"error": "INVALID_ARGUMENTS"}
        if target is None or target == "":
            target_name = self.default_target
        elif isinstance(target, str) and target in self.routes:
            target_name = target
        else:
            return {"error": "UNKNOWN_TARGET"}

        prior = self.by_key.get(key)
        if prior:
            if prior.goal != goal or prior.target != target_name:
                return {"error": "JOB_KEY_CONFLICT"}
            return prior

        policy, routes, default_target, mode, configured_toolsets = _require_policy(self.agent, self.session_id)
        self.routes = routes
        self.default_target = default_target
        self.mode = mode
        self.configured_toolsets = configured_toolsets
        route = routes.get(target_name)
        if not route:
            return {"error": "UNKNOWN_TARGET"}

        from agent.oneshot_footprint import agent_is_oneshot

        oneshot_cap = policy.get("oneshot_max_children") if agent_is_oneshot(self.agent) else 0
        if type(oneshot_cap) is not int or oneshot_cap < 0:
            return {"error": "NATIVE_DELEGATION_ERROR"}
        if len(self.jobs) >= min(_MAX_CHILDREN, oneshot_cap or _MAX_CHILDREN):
            return {"error": "CHILD_LIMIT"}
        active = sum(
            job.terminal is None and not self.lifecycle.result(job.native).ready
            for job in self.jobs.values()
        )
        if active >= policy["max_concurrent_children"]:
            return {"error": "CONCURRENCY_LIMIT"}

        allowed_toolsets, extra_kwargs = self._resolve_toolsets()
        if self.mode == "tool_free":
            extra_kwargs["tool_free_endpoint"] = route["verified_endpoint"]

        provider_arg = route.get("provider") or None
        model_arg = route.get("model") or None
        native = self.lifecycle.launch(
            SubagentLaunchRequest(
                goal=goal,
                context=context.strip() if isinstance(context, str) and context.strip() else None,
                role="leaf",
                provider=provider_arg,
                model=model_arg,
                allowed_toolsets=allowed_toolsets,
                parent_session_id=self.session_id,
                correlation_id=f"agy-mcp-{self.namespace}-{key}",
            ),
            **extra_kwargs,
        )
        opaque = secrets.token_urlsafe(32)
        job = _Job(
            goal=goal,
            key=key,
            opaque=opaque,
            native=native,
            target=target_name,
            provider=str(route.get("provider") or getattr(native, "provider", "") or ""),
            model=str(route.get("model") or getattr(native, "model", "") or ""),
        )
        self.by_key[key] = self.jobs[opaque] = job
        return job

    def _run(self, args: dict) -> dict:
        wait_raw = args.get("wait_seconds", _DEFAULT_RUN_WAIT)
        if isinstance(wait_raw, bool) or not isinstance(wait_raw, (int, float)) or not (5 <= wait_raw <= _MAX_WAIT):
            return {"error": "INVALID_ARGUMENTS"}
        with self.lock:
            if not self._active_unlocked():
                return {"error": "SCOPE_CLOSED"}
            job_or_err = self._launch_locked(args, allow_wait_arg=True)
        if isinstance(job_or_err, dict):
            return job_or_err
        return self._wait_and_read(job_or_err, float(wait_raw))

    def _result(self, args: dict) -> dict:
        if not set(args).issubset({"handle", "wait_seconds"}):
            return {"error": "INVALID_ARGUMENTS"}
        opaque = args.get("handle")
        if not isinstance(opaque, str) or not _HANDLE.fullmatch(opaque):
            return {"error": "UNKNOWN_HANDLE" if isinstance(opaque, str) else "INVALID_ARGUMENTS"}
        wait_raw = args.get("wait_seconds", _DEFAULT_RESULT_WAIT)
        if isinstance(wait_raw, bool) or not isinstance(wait_raw, (int, float)) or not (0 <= wait_raw <= _MAX_WAIT):
            return {"error": "INVALID_ARGUMENTS"}
        with self.lock:
            if not self._active_unlocked():
                return {"error": "SCOPE_CLOSED"}
            job = self.jobs.get(opaque)
            if not job:
                return {"error": "UNKNOWN_HANDLE"}
            if job.terminal is not None:
                return dict(job.terminal)
        return self._wait_and_read(job, float(wait_raw))

    def _wait_and_read(self, job: _Job, wait_seconds: float) -> dict:
        with self.lock:
            if job.terminal is not None:
                return dict(job.terminal)
            if not self._active_unlocked():
                return {"error": "SCOPE_CLOSED"}
            remaining = max(0.0, self.deadline - monotonic())
            effective_wait = min(wait_seconds, remaining)
            lifecycle = self.lifecycle

        if effective_wait > 0:
            lifecycle.wait(job.native, timeout_seconds=effective_wait)

        with self.lock:
            if self.closed:
                return {"error": "SCOPE_CLOSED"}
            if job.terminal is not None:
                return dict(job.terminal)
            result = self.lifecycle.result(job.native)
            state = result.terminal_state.value
            if state == "UNKNOWN":
                return {"error": "UNKNOWN_HANDLE"}
            reply = {
                "job_key": job.key,
                "handle": job.opaque,
                "target": job.target,
                "provider": job.provider,
                "model": job.model,
                "ready": result.ready,
                "state": state,
            }
            if not result.ready:
                return reply
            reply["result_hash"] = result.result_hash
            if state == "SUCCEEDED":
                from tools.delegation_redaction import redact_child_text
                reply["summary"] = redact_child_text(result.summary or "", force=True)[:_MAX_SUMMARY]
            else:
                reply["error"] = "CHILD_DID_NOT_COMPLETE"
            job.terminal = reply
            return dict(reply)

    def close(self):
        with self.lock:
            self.closed = True
            for job in self.jobs.values():
                with suppress(Exception):
                    self.lifecycle.cancel(job.native, reason="ACP parent turn closed")
            self.jobs.clear()
            self.by_key.clear()


def _bridge_config():
    from hermes_cli.config import load_config_readonly
    cfg = load_config_readonly()
    entries = (cfg.get("plugins") or {}).get("entries") or {}
    entry = entries.get("agy-acp-spike") or {}
    enabled = isinstance(entry, Mapping) and entry.get("delegation_bridge") is True
    raw_mode = str(entry.get("delegation_bridge_mode") or "").strip().lower() if isinstance(entry, Mapping) else ""
    mode = "tool_free" if raw_mode == "tool_free" else "full"
    raw_ts = entry.get("delegation_bridge_toolsets") if isinstance(entry, Mapping) else None
    configured_toolsets: tuple[str, ...] | None = None
    if isinstance(raw_ts, (list, tuple)):
        cleaned = tuple(str(x).strip() for x in raw_ts if isinstance(x, str) and x.strip())
        if cleaned:
            configured_toolsets = cleaned
    return cfg, enabled, mode, configured_toolsets


def _is_acp_route(route: Mapping) -> bool:
    prov = str(route.get("provider") or "").strip().lower()
    api_mode = str(route.get("api_mode") or "").strip().lower()
    return prov in _ACP_PROVIDERS or api_mode == "acp_agent"


def _model_map_routes(policy: Mapping, *, mode: str) -> tuple[dict[str, dict], str]:
    backend_cfg = policy.get("backends")
    map_cfg = backend_cfg.get("model_map") if isinstance(backend_cfg, Mapping) else None
    if not isinstance(map_cfg, Mapping):
        raise _Refused("ACP delegation bridge child route needs delegation.backends.model_map settings.")
    default_name, options = map_cfg.get("default"), map_cfg.get("options")
    if not isinstance(options, list) or not options:
        raise _Refused("ACP delegation bridge child route needs model_map options.")

    routes: dict[str, dict] = {}
    seen_names: set[str] = set()
    for option in options:
        if not isinstance(option, Mapping):
            continue
        name = str(option.get("name") or "").strip()
        if not name:
            raise _Refused("ACP delegation bridge model_map option is missing a name.")
        if name in seen_names:
            raise _Refused(f"ACP delegation bridge duplicate model_map option named {name!r}.")
        seen_names.add(name)

        if _is_acp_route(option):
            continue

        if mode == "tool_free":
            unknown = sorted(set(option) - _OPTION_KEYS)
            if unknown:
                raise _Refused(f"ACP delegation bridge child route cannot replay option keys: {', '.join(unknown)}.")
            if option.get("fallback_providers") not in (None, []) or option.get("service_tier"):
                raise _Refused("ACP delegation bridge cannot replay an option-specific fallback or service tier.")
            if option.get("reasoning_effort") not in (None, policy.get("reasoning_effort")):
                raise _Refused("ACP delegation bridge cannot replay a different reasoning effort.")
            if option.get("api_mode") not in (None, "", "chat_completions"):
                raise _Refused("ACP delegation bridge requires a chat-completions route.")
            if option.get("daybreak"):
                raise _Refused(f"ACP delegation bridge child route cannot replay daybreak on option {name!r}.")

        provider = option.get("provider")
        model = option.get("model")
        if not isinstance(provider, str) or not provider.strip() or not isinstance(model, str) or not model.strip():
            raise _Refused(f"ACP delegation bridge child route needs provider and model on option {name!r}.")
        routes[name] = {
            "provider": provider.strip(),
            "model": model.strip(),
            **({"api_mode": str(option["api_mode"]).strip()} if option.get("api_mode") else {}),
            **({"description": str(option.get("description") or "").strip()} if option.get("description") else {}),
        }

    if not routes:
        raise _Refused("ACP delegation bridge found no non-ACP target in model_map options.")

    if isinstance(default_name, str) and default_name.strip():
        default_key = default_name.strip()
        if default_key not in routes:
            raise _Refused(f"ACP delegation bridge default target {default_key!r} is missing or uses ACP.")
    else:
        default_key = next(iter(routes))
    return routes, default_key


def _bridge_routes(policy: Mapping, *, mode: str) -> tuple[dict[str, dict], str]:
    if policy.get("backend") == "model_map":
        return _model_map_routes(policy, mode=mode)
    route = {key: policy.get(key) for key in _SECTION_ROUTE_KEYS if policy.get(key)}
    if _is_acp_route(route) or not (route.get("provider") or route.get("base_url")):
        raise _Refused("ACP delegation bridge child route must be one explicit non-ACP endpoint.")
    if not str(route.get("model") or "").strip():
        raise _Refused("ACP delegation bridge child route must name a child model.")
    return {"default": route}, "default"


def _verify_route(agent, route: Mapping, *, mode: str = "full") -> dict:
    from tools.delegate_tool_config import _resolve_delegation_credentials
    try:
        creds = _resolve_delegation_credentials(dict(route), agent)
    except ValueError:
        raise _Refused("ACP delegation bridge child route does not resolve.") from None

    endpoint = urlsplit(str(creds.get("base_url") or ""))
    prov = str(creds.get("provider") or "").strip().lower()
    api_mode = str(creds.get("api_mode") or "").strip().lower()
    if (
        creds.get("command")
        or api_mode == "acp_agent"
        or prov in _ACP_PROVIDERS
        or (mode == "tool_free" and api_mode != "chat_completions")
        or not str(creds.get("api_key") or "")
        or not str(creds.get("model") or "")
        or (route.get("model") and creds["model"] != route["model"])
        or endpoint.scheme not in {"http", "https"}
        or not endpoint.hostname
        or endpoint.username is not None
        or (endpoint.scheme == "http" and endpoint.hostname not in _LOOPBACK)
    ):
        raise _Refused("ACP delegation bridge child route must resolve to a valid non-ACP HTTP(S) endpoint.")
    return creds


def _require_policy(agent, session_id):
    """``(policy, resolved_routes, default_target, mode, configured_toolsets)`` or raise ``_Refused``."""
    if SubagentLifecycleService is None or SubagentLaunchRequest is None or get_active_subagent_parent is None:
        logger.warning("agy acp: delegation bridge disabled (agent.subagent_lifecycle unavailable: %s)",
                       _LIFECYCLE_IMPORT_ERROR)
        raise _Refused("ACP delegation bridge is unavailable on this Hermes host.")
    try:
        from gateway.hosted_room_execution_policy import current_room_execution_policy
        from tools.hosted_tool_policy import hosted_tool_refusal
    except ImportError as exc:
        logger.warning("agy acp: delegation bridge policy APIs unavailable (%s); refusing bridge", exc)
        raise _Refused("ACP delegation bridge policy APIs are unavailable on this Hermes host.") from None

    if (
        not session_id
        or session_id != getattr(agent, "session_id", None)
        or get_active_subagent_parent() is not agent
        or getattr(agent, "provider", None) != "agy-acp"
        or getattr(agent, "_interrupt_requested", False)
        or getattr(agent, "_parent_session_id", None)
        or getattr(agent, "_delegate_depth", 0)
        or "delegate_task" not in (getattr(agent, "valid_tool_names", None) or ())
        or (getattr(agent, "enabled_toolsets", None) is not None and "delegation" not in agent.enabled_toolsets)
        or current_room_execution_policy() is not None
        or hosted_tool_refusal("delegate_task") is not None
    ):
        raise _Refused("ACP delegation bridge requires a permitted top-level Hermes session.")

    cfg, enabled, mode, configured_toolsets = _bridge_config()
    policy = cfg.get("delegation") or {}
    timeout = policy.get("child_timeout_seconds")
    if (
        not enabled
        or os.environ.get("HERMES_IGNORE_USER_CONFIG") == "1"
        or policy.get("backend") not in _BACKENDS
        or type(policy.get("max_concurrent_children")) is not int
        or policy["max_concurrent_children"] < 1
    ):
        raise _Refused("ACP delegation bridge requires enabled bridge and valid delegation config.")

    if mode == "tool_free":
        if (
            policy.get("fallback_providers") not in (None, [])
            or policy.get("subagent_auto_approve") not in (None, False)
            or not _timeout_is_bounded(timeout)
            or not _leaf_stays_leaf(policy)
        ):
            raise _Refused("ACP delegation bridge requires a bounded tool-free leaf delegation policy.")

    candidate_routes, default_target = _bridge_routes(policy, mode=mode)
    resolved: dict[str, dict] = {}
    for name, route in candidate_routes.items():
        try:
            creds = _verify_route(agent, route, mode=mode)
        except _Refused:
            if name == default_target or len(candidate_routes) == 1:
                raise
            logger.debug("ACP delegation bridge skipping unresolvable optional target %r", name)
            continue
        resolved[name] = {**route, "verified_endpoint": creds["base_url"]}

    if not resolved or default_target not in resolved:
        raise _Refused("ACP delegation bridge could not verify any child route.")

    return policy, resolved, default_target, mode, configured_toolsets


def _timeout_is_bounded(value):
    return value is None or (isinstance(value, (int, float)) and not isinstance(value, bool)
                             and 0 <= value <= _MAX_CHILD_TIMEOUT)


def _leaf_stays_leaf(policy):
    depth = policy.get("max_spawn_depth", 1)
    if type(depth) is not int:
        return False
    return not policy.get("orchestrator_enabled") or depth == 1


def _relay_key(session_id: str) -> tuple[str, str]:
    return str(get_hermes_home().resolve()), session_id


class _SessionRelay:
    """Session-reusable loopback HTTP MCP listener whose active per-turn `_Scope` is fenced each turn."""

    def __init__(self) -> None:
        from .delegation_transport import open_mcp

        self._lock = RLock()
        self._scope: _Scope | None = None
        self._closed = False
        self._stack = ExitStack()
        self.descriptor = self._stack.enter_context(open_mcp(self._current_schemas, self._call))

    def _current_schemas(self):
        with self._lock:
            scope = self._scope
        return scope.schemas if scope is not None else _FALLBACK_SCHEMAS

    def _call(self, name: str, arguments: dict) -> dict:
        with self._lock:
            scope = self._scope
        if scope is None:
            return {"error": "SCOPE_CLOSED"}
        return scope.call(name, arguments)

    def bind(self, scope: _Scope) -> dict:
        with self._lock:
            if self._closed:
                raise RuntimeError("delegation relay is closed")
            self._scope = scope
            return dict(self.descriptor)

    def unbind(self, scope: _Scope) -> None:
        with self._lock:
            if self._scope is scope:
                self._scope = None

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._scope = None
        with suppress(Exception):
            self._stack.close()


_RELAYS: dict[tuple[str, str], _SessionRelay] = {}
_RELAYS_LOCK = RLock()


def close_session_mcp(session_id: str | None = None) -> None:
    """Shut down the session-reusable loopback MCP listener for *session_id* (or all when ``None``)."""
    with _RELAYS_LOCK:
        if session_id is None:
            relays = list(_RELAYS.values())
            _RELAYS.clear()
        else:
            relay = _RELAYS.pop(_relay_key(str(session_id)), None)
            relays = [relay] if relay is not None else []
    for relay in relays:
        relay.close()


atexit.register(close_session_mcp)


@contextmanager
def delegation_mcp(agent, request):
    """Yield the sole ACP HTTP MCP descriptor for this turn, or None when not enabled."""
    _, enabled, _, _ = _bridge_config()
    if not enabled:
        yield None
        return
    try:
        scope = _Scope(agent, request.session_id)
    except _Refused as exc:
        logger.info("AGY parent delegation unavailable: %s", exc)
        yield None
        return

    key = _relay_key(str(request.session_id))
    try:
        with _RELAYS_LOCK:
            relay = _RELAYS.get(key)
            if relay is None or relay._closed:
                relay = _SessionRelay()
                _RELAYS[key] = relay
            descriptor = relay.bind(scope)
        try:
            yield [descriptor]
        finally:
            relay.unbind(scope)
            scope.close()
    finally:
        if not scope.closed:
            scope.close()
