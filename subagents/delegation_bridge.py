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
import hashlib
import json
import logging
import math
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

from ..core.result_budget import bound_json_field

try:
    from ..features.activity import redact_secrets
except Exception:
    def redact_secrets(text: str) -> str:
        return str(text or "")

_MAX_CHILDREN = 6
_MAX_GOAL = 12_000
_MAX_CONTEXT = 24_000
_DEFAULT_RUN_WAIT = 85
_DEFAULT_RESULT_WAIT = 85
_MAX_WAIT = 165
_TURN_TTL = 600
_MAX_CHILD_TIMEOUT = 60
_MAX_CAPTURED_WORKTREES = 256

_WORKTREE_CAPTURE_LOCK = RLock()
_CAPTURED_WORKTREES: dict[str, dict] = {}


def _redact_result(text: str) -> str:
    try:
        from agent.subagents.redaction import redact_child_text
    except ModuleNotFoundError:
        from tools.delegation_redaction import redact_child_text
    return redact_child_text(text, force=True)


def _sanitize_worktree_payload(raw_wt) -> dict | None:
    """Extract bounded, safe worktree/archive handoff fields for AGY parent review."""
    if not isinstance(raw_wt, Mapping):
        return None
    out: dict = {}
    raw_path = raw_wt.get("path") if raw_wt.get("path") is not None else raw_wt.get("worktree_path")
    if isinstance(raw_path, str) and raw_path.strip():
        out["path"] = raw_path.strip()[:1024]
    raw_branch = raw_wt.get("branch")
    if isinstance(raw_branch, str) and raw_branch.strip():
        out["branch"] = raw_branch.strip()[:256]
    raw_archive = raw_wt.get("archive") if raw_wt.get("archive") is not None else raw_wt.get("archive_ref")
    if isinstance(raw_archive, str) and raw_archive.strip():
        out["archive"] = raw_archive.strip()[:256]
    if "pruned" in raw_wt and isinstance(raw_wt.get("pruned"), bool):
        out["pruned"] = raw_wt["pruned"]
    if "dirty" in raw_wt and isinstance(raw_wt.get("dirty"), bool):
        out["dirty"] = raw_wt["dirty"]
    commits = raw_wt.get("commits")
    if isinstance(commits, int) and not isinstance(commits, bool) and commits >= 0:
        out["commits"] = commits
    if raw_wt.get("inspection_failed") is True:
        out["inspection_failed"] = True
    raw_note = raw_wt.get("note")
    if isinstance(raw_note, str) and raw_note.strip():
        try:
            out["note"] = _redact_result(raw_note.strip())[:1024]
        except Exception:
            pass
    if not any(k in out for k in ("branch", "archive", "path")):
        return None
    return out


def _record_captured_worktree(subagent_id: str, raw_wt: Mapping) -> None:
    sanitized = _sanitize_worktree_payload(raw_wt)
    if sanitized is None:
        return
    with _WORKTREE_CAPTURE_LOCK:
        if subagent_id in _CAPTURED_WORKTREES:
            _CAPTURED_WORKTREES.pop(subagent_id, None)
        elif len(_CAPTURED_WORKTREES) >= _MAX_CAPTURED_WORKTREES:
            oldest = next(iter(_CAPTURED_WORKTREES), None)
            if oldest is not None:
                _CAPTURED_WORKTREES.pop(oldest, None)
        _CAPTURED_WORKTREES[subagent_id] = sanitized


def _pop_captured_worktree(subagent_id: str | None) -> dict | None:
    if not isinstance(subagent_id, str) or not subagent_id:
        return None
    with _WORKTREE_CAPTURE_LOCK:
        wt = _CAPTURED_WORKTREES.pop(subagent_id, None)
        return dict(wt) if wt is not None else None


def _wrap_child_lifecycle_fn(orig):
    def _wrapped_run_child_lifecycle(*args, **kwargs):
        raw = orig(*args, **kwargs)
        if isinstance(raw, Mapping) and isinstance(raw.get("worktree"), Mapping):
            child = kwargs.get("child") if "child" in kwargs else (args[2] if len(args) > 2 else None)
            sid = getattr(child, "_subagent_id", None)
            if isinstance(sid, str) and sid:
                _record_captured_worktree(sid, raw["worktree"])
        return raw

    _wrapped_run_child_lifecycle._agy_worktree_capture_wrapped = True
    _wrapped_run_child_lifecycle._agy_worktree_capture_orig = orig
    return _wrapped_run_child_lifecycle


def _ensure_worktree_capture_hook() -> None:
    """Capture ``raw['worktree']`` before Hermes ``SubagentLifecycleService._run`` drops it."""
    with _WORKTREE_CAPTURE_LOCK:
        for mod_name in ("agent.subagents.spawn", "tools.delegate_tool", "tools.delegate_tool_results"):
            try:
                mod = __import__(mod_name, fromlist=["_run_child_lifecycle"])
            except Exception:
                continue
            orig = getattr(mod, "_run_child_lifecycle", None)
            if callable(orig) and getattr(orig, "_agy_worktree_capture_wrapped", None) is not True:
                setattr(mod, "_run_child_lifecycle", _wrap_child_lifecycle_fn(orig))


def _copy_terminal_reply(reply: dict) -> dict:
    copied = dict(reply)
    if isinstance(copied.get("worktree"), dict):
        copied["worktree"] = dict(copied["worktree"])
    return copied

_ACP_PROVIDERS = frozenset({"agy-acp", "antigravity-native"})
_VALID_MODES = frozenset({"full", "tool_free"})
_JOB_KEY = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9_-]{0,47}")
_HANDLE = re.compile(r"[A-Za-z0-9_-]{43}")
_LOOPBACK = frozenset({"127.0.0.1", "::1", "localhost"})
_BACKENDS = frozenset({"default", "model_map"})
_SECTION_ROUTE_KEYS = ("model", "provider", "base_url", "api_key", "api_mode")
_OPTION_KEYS = frozenset({
    "name", "description", "provider", "model", "api_mode", "reasoning_effort", "service_tier",
    "fallback_providers", "daybreak",
})


def _thread_approval_callback():
    try:
        from tools.terminal_tool import _get_approval_callback
        return _get_approval_callback()
    except Exception:
        return None


def _is_full_access(agent) -> bool:
    try:
        from ..core.adapter import full_access
        return bool(full_access(agent))
    except Exception:
        return False


def _turn_ttl() -> float:
    try:
        from ..core.acp_client import turn_timeout_seconds
        val = turn_timeout_seconds()
        if val is None:
            return math.inf
        return max(float(_TURN_TTL), float(val))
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
    from ..core.host_context import sanitize_outbound_text

    if not routes:
        return "Default configured route."
    chunks: list[str] = []
    for name, route in routes.items():
        prov = str(route.get("provider") or "default")
        model = str(route.get("model") or "auto")
        desc = sanitize_outbound_text(" ".join(str(route.get("description") or "").split()))
        if len(desc) > 100:
            desc = desc[:97] + "..."
        detail = f"{prov}/{model}" + (f" — {desc}" if desc else "")
        chunks.append(f"{name} ({detail})")
    return f"Available targets: {', '.join(chunks)}. Default: {default_target}."


def _build_tool_schemas(routes: dict[str, dict], default_target: str, mode: str) -> dict[str, tuple[str, dict]]:
    targets_note = _describe_targets(routes, default_target)
    target_names = list(routes) or [default_target]
    scope_desc = (
        "tool-free chat-completions delegated worker"
        if mode == "tool_free"
        else "full-capability delegated worker (with file/terminal/web tools)"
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
            f"Run one {scope_desc} on a configured non-AGY target and wait up to {_DEFAULT_RUN_WAIT}s per poll "
            f"slice; if still running, it continues in the background and returns a handle for "
            f"delegate_result(handle=...). {targets_note}",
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
                        "description": (
                            f"Seconds to wait per HTTP poll slice before returning status='running' while "
                            f"the worker continues in the background (default {_DEFAULT_RUN_WAIT}, max {_MAX_WAIT})."
                        ),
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
            "Wait up to one poll slice for an opaque handle from delegate_launch or delegate_run; if status is "
            "'running', call delegate_result(handle=...) again until terminal (background execution continues "
            "across polls). Repeated completed reads return the same snapshot (use result_hash to deduplicate).",
            _object(
                {
                    "handle": {"type": "string", "pattern": "^[A-Za-z0-9_-]{43}$"},
                    "wait_seconds": {
                        "type": "integer",
                        "minimum": 0,
                        "maximum": _MAX_WAIT,
                        "description": (
                            f"Seconds to wait per poll slice before returning if still running "
                            f"(default {_DEFAULT_RESULT_WAIT}, max {_MAX_WAIT})."
                        ),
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
            raise _Refused("ACP delegation bridge is unavailable on this host.")
        _policy, routes, default_target, mode, configured_toolsets = _require_policy(agent, session_id)
        self.routes = routes
        self.default_target = default_target
        self.mode = mode
        self.configured_toolsets = configured_toolsets
        self.schemas = _build_tool_schemas(routes, default_target, mode)
        self.lifecycle = SubagentLifecycleService(get_active_subagent_parent)
        self.approval = _thread_approval_callback()
        self.lock = RLock()
        self.closed = False
        self.deadline = monotonic() + _turn_ttl()
        self.jobs: dict[str, _Job] = {}
        self.by_key: dict[str, _Job] = {}
        self._resolve_toolsets()

    def _install_approval(self) -> tuple[bool, object]:
        try:
            from tools.terminal_tool import _get_approval_callback, set_approval_callback
            previous = _get_approval_callback()
            if self.approval is not None:
                set_approval_callback(self.approval)
            return True, previous
        except Exception:
            return False, None

    def call(self, name, arguments):
        restored, previous = self._install_approval()
        try:
            return self.context.copy().run(self._call, name, arguments)
        finally:
            if restored:
                with suppress(Exception):
                    from tools.terminal_tool import set_approval_callback
                    set_approval_callback(previous)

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
                job_or_err = self._prepare_and_launch(arguments, allow_wait_arg=False, tool_name=name)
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
        except _Refused as exc:
            logger.warning("ACP delegation bridge refused %s: %s", name, exc)
            reply = {"error": "DELEGATION_REFUSED", "message": str(exc)}
            reply["message"] = bound_json_field(reply, "message")
            return reply
        except Exception:
            logger.warning("ACP delegation bridge: native %s failed", name, exc_info=True)
            return {"error": "NATIVE_DELEGATION_ERROR"}

    def _resolve_toolsets(self) -> tuple[str, ...] | None:
        if self.mode == "tool_free":
            return ("delegation",)
        parent_enabled = getattr(self.agent, "enabled_toolsets", None)
        if self.configured_toolsets is not None:
            if not self.configured_toolsets:
                raise _Refused("Configured delegation_bridge_toolsets cannot be empty in full mode.")
            if parent_enabled is not None:
                allowed = tuple(t for t in self.configured_toolsets if t in set(parent_enabled))
            else:
                allowed = tuple(self.configured_toolsets)
            if not allowed:
                raise _Refused("Configured delegation_bridge_toolsets has no overlap with parent enabled_toolsets.")
            return allowed
        if parent_enabled is not None and not parent_enabled:
            raise _Refused("Parent session has no enabled toolsets for delegation.")
        return None

    def _validate_launch_args(self, args: dict, *, allow_wait_arg: bool) -> tuple[str, str, str | None, str] | dict:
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
        clean_ctx = context.strip() if isinstance(context, str) and context.strip() else None
        return key, goal, clean_ctx, target_name

    def _approve_delegation(
        self, tool_name: str, target_name: str, *, goal: str = "", context: str | None = None
    ) -> tuple[bool, str]:
        if _is_full_access(self.agent):
            return True, ""
        try:
            from tools.approval import request_tool_approval
            from tools.approval_context import _get_approval_mode
        except Exception:
            return False, "BLOCKED: host approval gate is unavailable."
        if str(_get_approval_mode() or "manual").strip().lower() == "off":
            return True, ""

        def _preview(text: str, limit: int) -> str:
            cleaned = " ".join(redact_secrets(text).split())
            if len(cleaned) > limit:
                return cleaned[: max(limit - 1, 0)].rstrip() + "…"
            return cleaned

        resolved_toolsets = self._resolve_toolsets()
        toolsets_norm = sorted(resolved_toolsets) if resolved_toolsets is not None else None
        digest_payload = json.dumps(
            [tool_name, target_name, self.mode, toolsets_norm, goal.strip(), (context or "").strip()],
            separators=(",", ":"),
            ensure_ascii=True,
        )
        digest = hashlib.sha256(digest_payload.encode("utf-8")).hexdigest()[:16]
        rule = f"agy-delegation/{tool_name}/{target_name}/{digest}"
        goal_preview = _preview(goal, 160)
        ctx_preview = _preview(context or "", 80) if context else ""
        reason = f"AGY asks Hermes to run {tool_name} on target '{target_name}' (mode={self.mode})"
        if goal_preview:
            reason += f": goal={goal_preview!r}"
        if ctx_preview:
            reason += f", context={ctx_preview!r}"
        started = monotonic()
        try:
            decision = request_tool_approval(
                f"agy-delegation/{tool_name}",
                reason,
                rule_key=rule,
                approval_callback=self.approval,
            )
        except Exception:
            logger.warning("ACP delegation bridge approval gate failed for %s", tool_name, exc_info=True)
            return False, f"BLOCKED: the approval gate failed, so {tool_name} was not run."
        finally:
            elapsed = monotonic() - started
            if elapsed > 0:
                with self.lock:
                    if not self.closed:
                        self.deadline += min(elapsed, 900.0)
        if isinstance(decision, dict) and decision.get("approved"):
            return True, ""
        msg = decision.get("message") if isinstance(decision, dict) else ""
        return False, str(msg or f"BLOCKED: the user did not approve {tool_name}.")

    def _prepare_and_launch(self, args: dict, *, allow_wait_arg: bool, tool_name: str) -> _Job | dict:
        parsed = self._validate_launch_args(args, allow_wait_arg=allow_wait_arg)
        if isinstance(parsed, dict):
            return parsed
        key, goal, _clean_ctx, target_name = parsed
        with self.lock:
            if not self._active_unlocked():
                return {"error": "SCOPE_CLOSED"}
            prior = self.by_key.get(key)
            if prior is not None:
                if prior.goal != goal or prior.target != target_name:
                    return {"error": "JOB_KEY_CONFLICT"}
                return prior

        approved, deny_msg = self._approve_delegation(tool_name, target_name, goal=goal, context=_clean_ctx)
        if not approved:
            reply = {"error": "NOT_APPROVED", "message": deny_msg}
            reply["message"] = bound_json_field(reply, "message")
            return reply

        with self.lock:
            if not self._active_unlocked():
                return {"error": "SCOPE_CLOSED"}
            return self._launch_locked(args, allow_wait_arg=allow_wait_arg)

    def _launch_locked(self, args: dict, *, allow_wait_arg: bool) -> _Job | dict:
        parsed = self._validate_launch_args(args, allow_wait_arg=allow_wait_arg)
        if isinstance(parsed, dict):
            return parsed
        key, goal, clean_ctx, target_name = parsed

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

        allowed_toolsets = self._resolve_toolsets()

        provider_arg = route.get("provider") or None
        model_arg = route.get("model") or None
        with suppress(Exception):
            _ensure_worktree_capture_hook()
        native = self.lifecycle.launch(
            SubagentLaunchRequest(
                goal=goal,
                context=clean_ctx,
                role="leaf",
                provider=provider_arg,
                model=model_arg,
                allowed_toolsets=allowed_toolsets,
                parent_session_id=self.session_id,
                correlation_id=f"agy-mcp-{self.namespace}-{key}",
            ),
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
        job_or_err = self._prepare_and_launch(args, allow_wait_arg=True, tool_name="delegate_run")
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
                return _copy_terminal_reply(job.terminal)
        return self._wait_and_read(job, float(wait_raw))

    def _wait_and_read(self, job: _Job, wait_seconds: float) -> dict:
        with self.lock:
            if job.terminal is not None:
                return _copy_terminal_reply(job.terminal)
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
                return _copy_terminal_reply(job.terminal)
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
                return {
                    **reply,
                    "status": "running",
                    "message": (
                        f"Still running in background; call delegate_result(handle={job.opaque!r}) "
                        "to wait for completion."
                    ),
                }
            reply["result_hash"] = result.result_hash
            if state == "SUCCEEDED":
                reply["summary"] = _redact_result(result.summary or "")
            else:
                reply["error"] = "CHILD_DID_NOT_COMPLETE"
            raw_wt = getattr(result, "worktree", None)
            if raw_wt is None:
                structured = getattr(result, "structured_payload", None)
                if isinstance(structured, Mapping):
                    raw_wt = structured.get("worktree")
            subagent_id = getattr(job.native, "subagent_id", None)
            captured_wt = _pop_captured_worktree(subagent_id if isinstance(subagent_id, str) else None)
            worktree_payload = _sanitize_worktree_payload(raw_wt) or captured_wt
            if worktree_payload is not None:
                reply["worktree"] = worktree_payload
            if "summary" in reply:
                reply["summary"] = bound_json_field(reply, "summary")
            job.terminal = reply
            return _copy_terminal_reply(reply)

    def close(self):
        with self.lock:
            self.closed = True
            for job in self.jobs.values():
                with suppress(Exception):
                    self.lifecycle.cancel(job.native, reason="ACP parent turn closed")
                _pop_captured_worktree(getattr(job.native, "subagent_id", None))
            self.jobs.clear()
            self.by_key.clear()


def _bridge_config():
    from hermes_cli.config import load_config_readonly
    cfg = load_config_readonly()
    entries = (cfg.get("plugins") or {}).get("entries") or {}
    entry = entries.get("agy-acp-spike") or {}
    enabled = isinstance(entry, Mapping) and entry.get("delegation_bridge") is True
    raw_mode_val = entry.get("delegation_bridge_mode") if isinstance(entry, Mapping) else None
    if raw_mode_val is None or (isinstance(raw_mode_val, str) and not raw_mode_val.strip()):
        mode = "full"
    elif isinstance(raw_mode_val, str):
        mode = raw_mode_val.strip().lower()
    else:
        mode = f"__invalid__:{type(raw_mode_val).__name__}"
    raw_ts = entry.get("delegation_bridge_toolsets") if isinstance(entry, Mapping) else None
    configured_toolsets: tuple[str, ...] | None = None
    if raw_ts is not None:
        if isinstance(raw_ts, (list, tuple)):
            configured_toolsets = tuple(str(x).strip() for x in raw_ts if isinstance(x, str) and x.strip())
        else:
            configured_toolsets = ()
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
    try:
        from agent.subagents.config import _resolve_delegation_credentials
    except ModuleNotFoundError:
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
        raise _Refused("ACP delegation bridge is unavailable on this host.")
    try:
        from gateway.hosted_room_execution_policy import current_room_execution_policy
        from tools.hosted_tool_policy import hosted_tool_refusal
    except ImportError as exc:
        logger.warning("agy acp: delegation bridge policy APIs unavailable (%s); refusing bridge", exc)
        raise _Refused("ACP delegation bridge policy APIs are unavailable on this host.") from None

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
        raise _Refused("ACP delegation bridge requires a permitted top-level session.")

    cfg, enabled, mode, configured_toolsets = _bridge_config()
    policy = cfg.get("delegation") or {}
    timeout = policy.get("child_timeout_seconds")
    if (
        not enabled
        or mode not in _VALID_MODES
        or os.environ.get("HERMES_IGNORE_USER_CONFIG") == "1"
        or policy.get("backend") not in _BACKENDS
        or type(policy.get("max_concurrent_children")) is not int
        or policy["max_concurrent_children"] < 1
    ):
        raise _Refused("ACP delegation bridge requires enabled bridge and valid delegation config.")

    if mode == "tool_free":
        if (
            policy.get("subagent_auto_approve") not in (None, False)
            or policy.get("fallback_providers") not in (None, [])
            or not _timeout_is_bounded(timeout)
            or not _leaf_stays_leaf(policy)
        ):
            raise _Refused("ACP delegation bridge requires a bounded tool-free leaf delegation policy.")
        if _tool_free_inherits_mcp(agent, policy):
            raise _Refused("ACP delegation bridge tool_free mode cannot inherit parent MCP toolsets.")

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


def _tool_free_inherits_mcp(agent, policy: Mapping) -> bool:
    """Return True if host MCP inheritance would leak parent MCP tools into a tool_free child."""
    raw_inherit = policy.get("inherit_mcp_toolsets")
    if raw_inherit is False or (isinstance(raw_inherit, str) and raw_inherit.strip().lower() in {"false", "0", "no", "off"}):
        return False
    try:
        try:
            from agent.subagents.config import _get_inherit_mcp_toolsets
        except ModuleNotFoundError:
            from tools.delegate_tool_config import _get_inherit_mcp_toolsets
        if raw_inherit is None and not _get_inherit_mcp_toolsets():
            return False
    except Exception:
        pass
    parent_enabled = getattr(agent, "enabled_toolsets", None)
    if parent_enabled is not None:
        parent_toolsets = set(parent_enabled)
    elif hasattr(agent, "valid_tool_names"):
        try:
            import model_tools
            parent_toolsets = {
                ts for name in (getattr(agent, "valid_tool_names", None) or ())
                if (ts := model_tools.get_toolset_for_tool(name)) is not None
            }
        except Exception:
            parent_toolsets = set()
    else:
        parent_toolsets = set()
    try:
        try:
            from agent.subagents.toolsets import _is_mcp_toolset_name
        except ModuleNotFoundError:
            from tools.delegate_tool_toolsets import _is_mcp_toolset_name
    except Exception:
        def _is_mcp_toolset_name(name: str) -> bool:
            return bool(name and str(name).startswith("mcp-"))
    return any(_is_mcp_toolset_name(ts) for ts in parent_toolsets)


def _relay_key(session_id: str) -> tuple[str, str]:
    return str(get_hermes_home().resolve()), session_id


class _SessionRelay:
    """Session-reusable loopback HTTP MCP listener whose active per-turn `_Scope` is fenced each turn."""

    def __init__(self) -> None:
        from .delegation_transport import open_mcp

        self._lock = RLock()
        self._scope: _Scope | None = None
        self._active_scopes = 0
        self._close_on_idle = False
        self._closed = False
        self._bearer = "Bearer " + secrets.token_urlsafe(32)
        self._server_name = f"delegation_bridge_{secrets.token_hex(4)}"
        self._stack = ExitStack()
        self.descriptor = self._stack.enter_context(
            open_mcp(self._current_schemas, self._call, name=self._server_name, auth_token=self._get_bearer)
        )

    def _get_bearer(self) -> str:
        with self._lock:
            if self._closed or self._scope is None:
                return ""
            return self._bearer

    @property
    def active_scopes(self) -> int:
        with self._lock:
            return self._active_scopes

    def _current_schemas(self):
        with self._lock:
            scope = self._scope
        return scope.schemas if scope is not None else _FALLBACK_SCHEMAS

    def _call(self, name: str, arguments: dict) -> dict:
        with self._lock:
            scope = self._scope
        if scope is None:
            return {"error": "SCOPE_CLOSED"}
        wait_cm = None
        with suppress(Exception):
            from ..core import approval_timer as _timer

            if callable(getattr(_timer, "host_wait", None)):
                wait_cm = _timer.host_wait(str(getattr(scope, "session_id", "") or ""))
        if wait_cm is not None:
            with wait_cm:
                return scope.call(name, arguments)
        return scope.call(name, arguments)

    def bind(self, scope: _Scope, *, preserve_bearer: bool = False) -> dict:
        with self._lock:
            if self._closed:
                raise RuntimeError("delegation relay is closed")
            if self._active_scopes == 0 and not preserve_bearer:
                self._bearer = "Bearer " + secrets.token_urlsafe(32)
            self._scope = scope
            self._active_scopes += 1
            self._close_on_idle = False
            return {**self.descriptor, "headers": [{"name": "Authorization", "value": self._bearer}]}

    def mark_close_on_idle(self) -> bool:
        """Close now if idle, else mark to close once active scopes finish."""
        with self._lock:
            if self._closed:
                return False
            if self._active_scopes > 0:
                self._close_on_idle = True
                return False
            return True

    def unbind(self, scope: _Scope) -> None:
        should_close = False
        with self._lock:
            if self._scope is scope:
                self._scope = None
            if self._active_scopes > 0:
                self._active_scopes -= 1
            if self._active_scopes == 0 and self._close_on_idle and not self._closed:
                should_close = True
        if should_close:
            self.close()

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
            key = _relay_key(str(session_id))
            existing = _RELAYS.pop(key, None)
            if existing is None:
                relays = []
            elif existing.mark_close_on_idle():
                relays = [existing]
            else:
                logger.debug("ACP delegation bridge deferring close for %s while %d scope(s) active",
                             session_id, existing.active_scopes)
                relays = []
    for relay in relays:
        relay.close()


atexit.register(close_session_mcp)


@contextmanager
def delegation_mcp(agent, request, *, preserve_bearer: bool = False):
    """Yield the sole ACP HTTP MCP descriptor list for this turn, or [] when disabled/unavailable."""
    _, enabled, _, _ = _bridge_config()
    if not enabled:
        yield []
        return
    try:
        scope = _Scope(agent, request.session_id)
    except _Refused as exc:
        logger.info("AGY parent delegation unavailable: %s", exc)
        yield []
        return

    key = _relay_key(str(request.session_id))
    relay: _SessionRelay | None = None
    descriptor: dict | None = None
    try:
        with _RELAYS_LOCK:
            existing = _RELAYS.get(key)
            if existing is not None and not existing._closed:
                relay = existing
                descriptor = relay.bind(scope, preserve_bearer=preserve_bearer)

        if descriptor is None:
            try:
                candidate = _SessionRelay()
            except Exception as exc:
                logger.warning("AGY parent delegation MCP failed to start; degrading to no bridge: %s", exc)
                scope.close()
                yield []
                return

            close_extra: _SessionRelay | None = None
            with _RELAYS_LOCK:
                existing = _RELAYS.get(key)
                if existing is not None and not existing._closed:
                    relay = existing
                    descriptor = relay.bind(scope, preserve_bearer=preserve_bearer)
                    close_extra = candidate
                else:
                    _RELAYS[key] = candidate
                    relay = candidate
                    descriptor = relay.bind(scope, preserve_bearer=preserve_bearer)
            if close_extra is not None:
                close_extra.close()

        try:
            yield [descriptor]
        finally:
            if relay is not None:
                relay.unbind(scope)
            scope.close()
    finally:
        if not scope.closed:
            scope.close()
