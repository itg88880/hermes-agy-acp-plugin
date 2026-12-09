"""Let one AGY turn call a *host* Hermes tool through the real executor, policy intact.

AGY owns its own tools (shell, files, web). This bridge is the narrow host lane beside them: a
live, per-turn allowlist of the benign Hermes tools whose state only lives here — the profile's
skills, session recall — plus MCP servers the operator names explicitly. Everything else stays
AGY's: no second shell, no second file API, no delegation (child expansion), no control plane.

Nothing is re-implemented. One ``tools/call`` becomes one normal Hermes tool call:

1. the live gate (turn still open, same session/home/provider, not interrupted, not revoked);
2. the per-turn allowlist — the shipped sets ∩ the live ``agent.valid_tool_names``, so a toolset
   the session resolved is exactly what AGY sees and a toolset change or revocation takes effect
   on the next call with no re-handshake;
3. the profile's own policy pipeline, through ``agent.tool_executor``: Relay/request middleware,
   plugin ``pre_tool_call`` hooks (which may still rewrite or block), pruned-argument and
   guardrail checks, the per-tool deadline, interrupt fan-out, the terminal ``post_tool_call``
   hook and ``transform_tool_result``;
4. the real dispatcher for whichever route the tool takes (inline executor table or
   ``model_tools.handle_function_call``), so approvals, MCP trust gating, budget spill and the
   result row are the same code a normal turn runs.

Classes are the policy, they are the *host's* and are resolved per call, never from the model's
self-description:

``read``
    Session-local, non-mutating reads only (``skill_view``, ``skills_list``, ``vision_analyze`` via
    Hermes's ``auxiliary.vision`` text path, and ``todo_list`` without ``todos``). No prompt, and an
    identical repeat inside the turn is answered from the earlier result instead of running again.
``update``
    Session-local mutation — ``todo_list`` with ``todos`` rewrites this chat's list, its revision
    and its UI row. Read mode does not admit it (a "read-only" turn must not change anything), so
    ``todo_list`` is split by *operation*, not by tool name; in write mode it is gated like any
    other change.
``write``
    Persistent profile state (``memory``, ``skill_manage``) and every MCP tool not annotated
    ``readOnlyHint: true``. Only in ``write`` mode, and each call — ``update`` included — is put
    to the real human approval gate (``tools.approval.request_tool_approval``: YOLO /
    ``approvals.mode: off`` bypass, session and permanent allowlists, gateway card, timeout
    fail-closed) *after* plugin/guardrail checks, so a blocked call never costs a prompt.

Reach is bounded too. ``todo_list`` covers one chat's list; ``session_search`` by default reads
*other* chats, so it is opt-in (``host_tools_sessions: true``). An MCP server is authorized per
tool or per read-only class — ``host_tools_mcp: [notes, docs:read, notes:search_notes]`` — not
as a blank cheque for the whole server.

Deliberate refusals (documented gaps, never silent widening):

``terminal``/``execute_code``/``process_manage``, file tools, web, browser, ``computer_use``,
``image_generate``, ``delegate_task``, cron, connection management, GUI and
deferred-catalog (``tool_call``) tools — no account switch, no permission bypass, no command.
AGY has its own of each, or the turn would fork state.

Two bounds the bridge does enforce itself, because the outer ones are not enough: one turn may
dispatch at most ``_MAX_CALLS`` host calls, and a call whose worker threads are all busy is
refused with ``TOOL_BUSY`` rather than queued without limit behind the one-at-a-time run lock.

The window is 90 s per turn and is only ever *extended by waits*: one cumulative allowance
(``_wait_cap``, from the approval gate's own timeout and its ceiling) is shared by every prompt on
the scope, so ten slow cards cannot buy ten windows. A revocation or a close is never undone by a
credit, and a late approval that lands after the allowance is spent is refused with a recoverable
``APPROVAL_EXPIRED`` instead of running: the same call must be issued again, on a new call's
admission. The window bounds when a call may *start* — a synchronous tool that already went in can
still finish after it, which is why no wall-clock bound is claimed past the dispatch.

The gate is decided twice, and the second time on the arguments that will really run. Middleware
and ``pre_tool_call`` plugins may rewrite them, and an approval wait is long enough for the
toolset or the class to change, so ``gated`` re-resolves the live class (and liveness again *after*
the approval) and refuses before the dispatcher when a read has become a write in a read-only turn
— rather than writing behind the user's back or writing without the confirmation that change needs.

Nothing the user typed crosses the audit line: rows carry the tool, class, decision, status and
duration only. The approval prompt carries the *action* (what will happen) plus safe identifiers
and sizes, so a pasted secret body stays out of the notification.

Known gap — the outer bound. The ACP prompt is bounded at 90 s by ``acp_client``, while the
executor's own sequential deadline defaults to 420 s (``timeouts.tools.sequential_call``) and is
extended by any approval wait. A host call that outlives the prompt budget ends the *turn* with
``ACP deadline exceeded``; the bridge reports the per-call state honestly but cannot extend the
prompt. The scope's own 90 s window does credit a human wait back — one cumulative allowance per
turn, from ``approval_timer``'s window and ceiling — so an approved-but-slow call is not refused by
the bridge itself; past that allowance a late approval is refused as ``APPROVAL_EXPIRED`` and the
call must be issued again. The prompt is still the outer bound, and a synchronous tool that already
started can finish after it: that belongs in ``acp_client`` (not owned here).
"""

from __future__ import annotations

import atexit
from dataclasses import dataclass, field, is_dataclass
import hashlib
import inspect
import json
import logging
import math
import re
import secrets
from collections.abc import Mapping
from contextlib import ExitStack, contextmanager, nullcontext, suppress
from contextvars import copy_context
from threading import Event, RLock, Thread, current_thread
from time import monotonic, time
from types import SimpleNamespace

from hermes_constants import get_hermes_home

from .result_budget import MAX_RESULT_BYTES, bound_json_field, bound_result_text, result_json, utf8_size

logger = logging.getLogger(__name__)

#: MCP server name the CLI sees. Distinct from the delegation bridge's own server.
SERVER_NAME = "host_tools"

#: Bound of one bridge scope: aligned with the ACP max turn ceiling (`acp_client.DEFAULT_TURN_TIMEOUT`).
#: A human approval wait is credited back on top, so a slow decision does not spend this budget.
_TURN_TTL = 600


def _turn_ttl() -> float:
    try:
        from .acp_client import turn_timeout_seconds
        val = turn_timeout_seconds()
        if val is None:
            return math.inf
        return max(float(_TURN_TTL), float(val))
    except Exception:
        return float(_TURN_TTL)
_SESSION_DIGEST_MAX_CHARS = 8_000
_MAX_AUDIT = 200
#: Host calls one turn may dispatch (a model looping on reads cannot starve the prompt budget).
_MAX_CALLS = 120
#: Calls that may be in flight at once: the running one plus at most this many waiting behind it.
#: Past it the caller gets ``TOOL_BUSY`` instead of an unbounded queue on the run lock.
_MAX_WAITING = 8
#: Answered ``read`` results kept for dedup inside one turn.
_MAX_DEDUP = 64
#: Approval allowlist grain: one key per tool, so "always" on ``skill_view`` never covers
#: ``skill_manage``. Namespaced so it cannot collide with a real command pattern.
_RULE_PREFIX = "agy-host-tools"
_LOG = "agy host tool"

_MCP_PREFIX = "mcp__"
#: Non-mutating session-local reads.
READ_TOOLS = frozenset({"skill_view", "skills_list", "vision_analyze"})
#: Reads when ``todos`` is omitted, rewrites the session's list (and revision) when it is passed.
UPDATE_TOOLS = frozenset({"todo_list"})
#: Read-only, but the default recall spans *other* chats: only with ``host_tools_sessions``.
SESSION_TOOLS = frozenset({"session_search", "session_digest"})
#: Persistent profile state; every call is offered to the human gate first.
WRITE_TOOLS = frozenset({"memory", "skill_manage"})
_MODES = frozenset({"read", "write"})
#: MCP class token in an authorization entry: that server's read-only-annotated tools only.
_MCP_READ_TOKEN = "read"
_MAX_MCP_SERVERS = 8
_MAX_ALLOW_TOOLS = 24
_MAX_TOOL_DESC_BYTES = 1350
_HOST_CALL_SYNC_WAIT = 85.0
_HOST_AWAIT_DEFAULT_WAIT = 85
_HOST_AWAIT_MAX_WAIT = 165
_MAX_ASYNC_HOST_JOBS = 32
_HANDLE_RE = re.compile(r"[A-Za-z0-9_-]{43}")
_NATIVE_OVERLAP_DENY = frozenset({
    "terminal", "process_manage", "execute_code", "read_file", "write_file",
    "patch", "search_files", "web_search", "web_extract", "browser_exec",
    "browser_cdp", "browser_dialog", "browser_vault", "delegate_task", "computer_use",
})
_META_TOOL_NAMES = frozenset({
    "host_tool_search", "host_tool_describe", "host_tool_call", "host_await_result",
})
_HERMES_DEFER_DENY = frozenset({"tool_search", "tool_describe", "tool_call"})
_ALLOW_TIERS = frozenset({"read", "write"})

_DEDUPED = "[identical call already answered earlier in this turn; the host did not run it again]"

_STRICT_NAME = re.compile(r"[A-Za-z0-9_.:@/-]{1,64}")
#: A bare token, no spaces: safe to show verbatim, unlike a pasted body.
_IDENTIFIER = re.compile(r"[A-Za-z0-9_.@:/-]{1,48}")
_IDENTIFIER_KEYS = frozenset({"name", "skill", "skill_name", "target", "action", "tool",
                              "server", "profile", "session_id"})

#: User-understandable action per (tool, action argument). Never the tool's internal name alone:
#: "edit the skill 'picking-rime'" answers "what is about to happen" in a way "skill_manage" does not.
_ACTIONS = {
    ("skill_manage", "create"): "create a skill",
    ("skill_manage", "edit"): "edit a skill",
    ("skill_manage", "patch"): "edit a skill",
    ("skill_manage", "delete"): "delete a skill",
    ("skill_manage", "write_file"): "write a file inside a skill",
    ("skill_manage", "remove_file"): "delete a file from a skill",
    ("memory", "add"): "save a memory",
    ("memory", "update"): "update a memory",
    ("memory", "delete"): "forget a memory",
    ("memory", "remove"): "forget a memory",
    ("memory", "search"): "read the stored memories",
    ("memory", "read"): "read the stored memories",
}
_NOUNS = {"memory": "change the stored memories", "skill_manage": "change the skill library",
          "todo_list": "update the task list", "session_search": "search past conversations",
          "session_digest": "extract a cleaned digest of a past conversation",
          "skill_view": "read a skill", "skills_list": "list the skills",
          "vision_analyze": "analyze an image with Hermes auxiliary vision"}


def _run_aux_vision_analyze(arguments: dict, *, task_id: str = "default") -> str:
    """Run ``vision_analyze`` strictly through Hermes's ``auxiliary.vision`` text path.

    Avoids ``_vision_analyze_native`` (which returns a base64 multimodal envelope unusable over
    AGY's text-only MCP bridge) so AGY always receives pure text findings without bloating context.
    """
    import asyncio
    from concurrent.futures import ThreadPoolExecutor
    from tools import vision_tools

    args = arguments if isinstance(arguments, Mapping) else {}
    image_url = str(args.get("image_url") or "").strip()
    question = str(args.get("question") or "").strip() or "Describe this image in detail."
    region = args.get("region")
    full_prompt = (
        "Fully describe and explain everything about this image, then answer the "
        f"following question:\n\n{question}"
    )
    model = vision_tools._configured_aux_model(("vision",), ("AUXILIARY_VISION_MODEL",))
    coro = vision_tools.vision_analyze_tool(image_url, full_prompt, model, task_id=task_id, region=region)
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return asyncio.run(coro)
    with ThreadPoolExecutor(max_workers=1) as pool:
        return pool.submit(asyncio.run, coro).result()


def _object_error(code: str, message: str) -> dict:
    return {"error": code, "message": message}


def _wait_cap() -> float:
    """How much human-wait time one scope may ever buy back (the gate's own window, its ceiling).

    One number per scope, spent cumulatively: permits in one ACP exchange are a hard cap, not a
    per-card allowance. Imported lazily and defaulted, so an older checkout still opens.
    """
    try:
        from . import approval_timer as timer

        return float(min(timer.window(), timer.MAX_CREDIT_S))
    except Exception:
        return 300.0


def _retryable(payload: dict) -> dict:
    """Mark a refusal that dispatched nothing as safe to repeat (the state may settle)."""
    payload["recoverable"] = True
    return payload


def _expired(dead: str) -> dict:
    """A *recoverable* refusal: approved, but the window closed before the dispatcher ran.

    Deliberately not a success and not a plain ``SCOPE_CLOSED``: nothing executed, the answer is
    brand new work, so the caller is told to issue the call again (a new call is a new admission —
    this scope is not silently renewed, and the turn's own allowlist rules it).
    """
    return _retryable(_object_error(
        "APPROVAL_EXPIRED",
        f"The user did approve, but this chat's host-tool window closed first ({dead}); nothing "
        "ran and nothing is half-applied. Issue the same call again.",
    ))


def _safe_name(raw) -> tuple[str, bool]:
    """``(label, verified)`` for a caller-supplied tool name.

    The name is the only caller string that reaches a log line and the approval card, and an
    unknown one is not a known-safe token: strip control characters (a newline cannot forge a
    second log line, an ANSI escape cannot recolour the terminal), collapse and cap it, and keep
    ``verified`` False so the label can be shown quoted.
    """
    if not isinstance(raw, str) or not raw.strip():
        return "?", False
    if _STRICT_NAME.fullmatch(raw):
        return raw, True
    text = " ".join("".join(ch if ch.isprintable() else " " for ch in raw).split()) or "?"
    return (text[:61] + "..." if len(text) > 64 else text), False


def _shown(label: str, verified: bool) -> str:
    """The label as it goes into a prompt or a log: quoted when it is not a known-safe token."""
    return label if verified else repr(label)


def _settings() -> tuple[str | None, dict[str, frozenset[str]], bool]:
    """``(mode, authorized MCP grants, session recall)`` from this profile's plugin entry.

    ``host_tools: true`` is read by shorthand. An unreadable config is ``(None, {}, False)``: the
    bridge then simply does not open, and ordinary chat is unaffected.
    """
    try:
        from hermes_cli.config import load_config_readonly

        cfg = load_config_readonly()
    except Exception:
        return None, {}, False
    entry = ((cfg.get("plugins") or {}).get("entries") or {}).get("agy-acp-spike")
    if not isinstance(entry, Mapping):
        return None, {}, False
    raw = entry.get("host_tools")
    if raw is True:
        mode: str | None = "read"
    elif isinstance(raw, str) and raw.strip().lower() in _MODES:
        mode = raw.strip().lower()
    else:
        mode = None
    return mode, _parse_grants(entry.get("host_tools_mcp")), entry.get("host_tools_sessions") is True


def _parse_allow_tools(raw) -> dict[str, str]:
    """Parse ``host_tools_allow`` specs (``tool``, ``tool:read``, ``tool:write``), capped at 24."""
    allow: dict[str, str] = {}
    if not isinstance(raw, list):
        return allow
    for spec in raw:
        if not isinstance(spec, str):
            continue
        cleaned = spec.strip()
        if not cleaned:
            continue
        tool, sep, cls = cleaned.partition(":")
        tool = tool.strip()
        if not _STRICT_NAME.fullmatch(tool):
            continue
        if (
            tool.startswith(_MCP_PREFIX)
            or tool in _NATIVE_OVERLAP_DENY
            or tool in _META_TOOL_NAMES
            or tool in _HERMES_DEFER_DENY
        ):
            continue
        if sep:
            norm_cls = cls.strip().lower()
            if norm_cls not in _ALLOW_TIERS:
                continue
            tier = norm_cls
        else:
            tier = "write"
        if tool not in allow and len(allow) >= _MAX_ALLOW_TOOLS:
            continue
        allow[tool] = "write" if allow.get(tool) == "write" else tier
    return allow


def _allow_settings() -> tuple[dict[str, str], bool]:
    """Return ``(allow_tiers, deferred_enabled)`` from ``plugins.entries.agy-acp-spike``."""
    try:
        from hermes_cli.config import load_config_readonly

        cfg = load_config_readonly()
    except Exception:
        return {}, True
    entry = ((cfg.get("plugins") or {}).get("entries") or {}).get("agy-acp-spike")
    if not isinstance(entry, Mapping):
        return {}, True
    allow = _parse_allow_tools(entry.get("host_tools_allow"))
    raw_def = entry.get("host_tools_deferred")
    if raw_def is False or (isinstance(raw_def, str) and raw_def.strip().lower() in ("false", "0", "no", "off")):
        deferred = False
    else:
        deferred = True
    return allow, deferred


def _cap_description_bytes(text: str, max_bytes: int = _MAX_TOOL_DESC_BYTES) -> str:
    """Cap a tool description to at most *max_bytes* UTF-8 bytes."""
    if utf8_size(text) <= max_bytes:
        return text
    suffix = "…"
    budget = max(0, max_bytes - utf8_size(suffix))
    if budget == 0:
        return ""
    lo, hi = 0, len(text)
    while lo < hi:
        mid = (lo + hi + 1) // 2
        if utf8_size(text[:mid]) <= budget:
            lo = mid
        else:
            hi = mid - 1
    return text[:lo] + suffix


def _registry_entry(name: str):
    try:
        from tools.registry import registry

        return registry.get_entry(name)
    except Exception:
        return None


def _registry_all_entries() -> list:
    try:
        from tools.registry import registry

        return list(registry.get_all_entries() or ())
    except Exception:
        return []


def _mcp_server_untrusted(server: str) -> bool:
    """Return True when caller's scope treats *server* as untrusted (fails closed on errors)."""
    try:
        try:
            from tools.mcp import models as mcp_models
        except ImportError:
            return False

        store = mcp_models.get_runtime_store()
        try:
            from tools.mcp import policy as mcp_policy

            untrusted_fn = getattr(mcp_policy, "_untrusted", None)
            if callable(untrusted_fn) and getattr(mcp_policy, "_store", None) is store:
                return bool(untrusted_fn(server))
        except ImportError:
            pass

        with store.lock:
            key_fn = getattr(mcp_models, "_server_key", None) or getattr(mcp_models, "_resolve_server_key")
            key = key_fn(server)
            trust = store.trust_levels.get(key)
        if trust is None:
            return False
        full_sentinel = getattr(mcp_models, "_TRUST_FULL", "full")
        untrusted_sentinel = getattr(mcp_models, "_TRUST_UNTRUSTED", "untrusted")
        return trust == untrusted_sentinel or trust != full_sentinel
    except Exception:
        return True


def _parked_mcp_catalog(grants: Mapping[str, frozenset[str]] | None = None) -> dict[str, dict]:
    """Return ``{tool_name: metadata}`` for transiently parked MCP tools visible and granted in scope."""
    out: dict[str, dict] = {}
    if not grants:
        return out
    try:
        try:
            from tools.mcp import manager as mcp_mgr
        except ImportError:
            mcp_mgr = None
        try:
            from tools.mcp import models as mcp_models
        except ImportError:
            mcp_models = None
        try:
            from tools.mcp.schema import mcp_prefixed_tool_name
        except ImportError:
            mcp_prefixed_tool_name = None

        get_store = getattr(mcp_mgr, "get_runtime_store", None) if mcp_mgr is not None else None
        if not callable(get_store) and mcp_models is not None:
            get_store = getattr(mcp_models, "get_runtime_store", None)
        if not callable(get_store):
            return out
        store = get_store()
        if store is None:
            return out

        current_scope = mcp_models._mcp_registry_scope() if (mcp_models and hasattr(mcp_models, "_mcp_registry_scope")) else None
        visible_fn = getattr(mcp_models, "_server_visible_in_scope", None) if mcp_models is not None else None

        candidates: list[tuple[str, str, str, dict]] = []
        lock = getattr(store, "lock", None)
        with (lock if lock is not None else nullcontext()):
            servers = dict(getattr(store, "servers", None) or {})
            for key, srv in servers.items():
                if callable(visible_fn):
                    try:
                        if not visible_fn(key, current_scope):
                            continue
                    except Exception:
                        pass
                srv_name = str(getattr(srv, "name", None) or key)
                if srv_name not in grants:
                    continue
                parked_names = set(getattr(srv, "_parked_tool_names", None) or ())
                adopter_tools = getattr(srv, "_adopter_tool_names", None)
                if isinstance(adopter_tools, Mapping) and current_scope in adopter_tools:
                    parked_names |= set(adopter_tools.get(current_scope) or ())
                if not parked_names:
                    continue
                tool_objs: dict[str, object] = {}
                for raw_tool in (getattr(srv, "_tools", None) or ()):
                    raw_name = getattr(raw_tool, "name", None) if not isinstance(raw_tool, Mapping) else raw_tool.get("name")
                    if not isinstance(raw_name, str) or not raw_name:
                        continue
                    prefixed = (
                        mcp_prefixed_tool_name(srv_name, raw_name)
                        if callable(mcp_prefixed_tool_name)
                        else f"{_MCP_PREFIX}{srv_name}__{raw_name}"
                    )
                    tool_objs[prefixed] = raw_tool
                for tname in sorted(parked_names):
                    if (
                        not isinstance(tname, str)
                        or not tname.startswith(_MCP_PREFIX)
                        or tname in _NATIVE_OVERLAP_DENY
                        or tname in _META_TOOL_NAMES
                        or tname in _HERMES_DEFER_DENY
                    ):
                        continue
                    raw_obj = tool_objs.get(tname)
                    if isinstance(raw_obj, Mapping):
                        desc = str(raw_obj.get("description") or "")
                        params = raw_obj.get("inputSchema") or raw_obj.get("input_schema")
                    elif raw_obj is not None:
                        desc = str(getattr(raw_obj, "description", "") or "")
                        params = getattr(raw_obj, "inputSchema", None) or getattr(raw_obj, "input_schema", None)
                    else:
                        desc = f"Parked MCP tool on {srv_name}"
                        params = None
                    candidates.append((
                        tname,
                        srv_name,
                        desc or tname,
                        params if isinstance(params, dict) else {"type": "object", "properties": {}},
                    ))
        trusted_cache: dict[str, bool] = {}
        for tname, srv_name, desc, params in candidates:
            is_untrusted = trusted_cache.get(srv_name)
            if is_untrusted is None:
                is_untrusted = _mcp_server_untrusted(srv_name)
                trusted_cache[srv_name] = is_untrusted
            if is_untrusted:
                continue
            out[tname] = {
                "name": tname,
                "server": srv_name,
                "description": desc,
                "parameters": params,
                "read_only": _mcp_read_only(tname, server=srv_name),
                "parked": True,
            }
    except Exception:
        return out
    return out


def _lookup_parked_mcp_tool_name(name: str) -> str | None:
    try:
        from tools.mcp.manager import lookup_parked_mcp_tool

        res = lookup_parked_mcp_tool(name)
        return res if isinstance(res, str) and res else None
    except Exception:
        return None


def _try_revive_parked_mcp_tool(name: str) -> str | None:
    try:
        from tools.mcp.manager import try_revive_parked_tool

        return try_revive_parked_tool(name)
    except Exception as exc:
        return f"Failed to revive parked MCP tool '{name}': {type(exc).__name__}."


def _parse_grants(raw) -> dict[str, frozenset[str]]:
    """``{server: tokens}`` from ``["notes", "docs:read", "notes:search,list"]``.

    No tokens means the whole server. ``read`` means "that server's read-only-annotated tools".
    Anything unparseable is dropped (fails closed); ``_MAX_MCP_SERVERS`` caps the card size.
    """
    grants: dict[str, frozenset[str]] = {}
    if not isinstance(raw, list):
        return grants
    for spec in raw:
        if not isinstance(spec, str):
            continue
        server, _, tools = spec.strip().partition(":")
        server = server.strip()
        if not _STRICT_NAME.fullmatch(server):
            continue
        tokens = frozenset(t.strip() for t in tools.split(",") if t.strip())
        if tokens and not all(_STRICT_NAME.fullmatch(t) for t in tokens):
            continue
        if server not in grants and len(grants) >= _MAX_MCP_SERVERS:
            continue
        grants[server] = grants.get(server, frozenset()) | tokens
    return grants


# ── the live-turn gate ────────────────────────────────────────────────────────────────────────


def session_refusal(agent, session_id: str) -> str | None:
    """Why this turn may not carry a host-tool bridge at all; ``None`` when it may.

    Top-level interactive AGY turn only: a delegated child, a nested parent or a hosted room
    routes tools by its own rules and would drift from this allowlist.
    """
    try:
        from agent.subagent_lifecycle import get_active_subagent_parent
        from gateway.hosted_room_execution_policy import current_room_execution_policy
    except ImportError as exc:
        logger.warning("agy acp: host tool policy APIs unavailable (%s); refusing host bridge", exc)
        return "host tool policy APIs are unavailable on this Hermes build"

    if not session_id or session_id != getattr(agent, "session_id", None):
        return "the bridge was opened for another session"
    if get_active_subagent_parent() is not agent:
        return "no active parent turn is bound"
    if getattr(agent, "provider", None) != "agy-acp":
        return "this chat is not running on the agy runtime"
    if getattr(agent, "_parent_session_id", None) or getattr(agent, "_delegate_depth", 0):
        return "this is a delegated child turn, not a top-level chat"
    if getattr(agent, "_interrupt_requested", False):
        return "the turn was interrupted"
    if current_room_execution_policy() is not None:
        return "a hosted room owns tool routing for this turn"
    return None


# ── MCP read-only classification ──────────────────────────────────────────────────────────────


def _mcp_read_only(tool_name: str, *, server: str | None = None) -> bool:
    """True only for a MCP tool discovery marked ``readOnlyHint: true``; anything else fails closed.

    Same evidence the MCP trust gate uses, so a call AGY sees as read-only is one Hermes would
    also run without asking. Uses caller-scope trust (``_server_key`` / ``policy._untrusted``)
    and connection-owner hints (``_resolve_server_key``), matching Hermes ``tools/mcp/policy.py``.
    """
    try:
        resolved_server = server if server is not None else _mcp_server(tool_name)
        if not resolved_server:
            return False
        try:
            from tools.mcp import models as mcp_models
            from tools.mcp.schema import mcp_prefixed_tool_name
        except ImportError:
            from tools import mcp_tool as core
            from tools.mcp_tool_schema import mcp_prefixed_tool_name
            from tools.mcp_tool_scope import _resolve_server_key

            hints = core._tool_read_only_hints.get(_resolve_server_key(resolved_server)) or {}
            matches = [flag for raw, flag in hints.items() if mcp_prefixed_tool_name(resolved_server, raw) == tool_name]
            return bool(matches) and all(flag is True for flag in matches)

        if _mcp_server_untrusted(resolved_server):
            return False
        store = mcp_models.get_runtime_store()
        with store.lock:
            hint_key = mcp_models._resolve_server_key(resolved_server)
            hints = dict(store.tool_read_only_hints.get(hint_key) or {})
        matches = [flag for raw, flag in hints.items() if mcp_prefixed_tool_name(resolved_server, raw) == tool_name]
        return bool(matches) and all(flag is True for flag in matches)
    except Exception:
        return False


def _mcp_server(tool_name: str) -> str | None:
    try:
        # Prefer current-scope registry attribution (toolset == "mcp-<server>") so colliding
        # normalized names across profiles (e.g. read-srv vs read_srv) never misattribute.
        entry = _registry_entry(tool_name)
        if entry is not None:
            toolset = getattr(entry, "toolset", None)
            if isinstance(toolset, str) and toolset.startswith("mcp-") and len(toolset) > 4:
                return toolset[4:]
            return None
        try:
            from tools.mcp.models import get_runtime_store
        except ImportError:
            from tools import mcp_tool as core

            return core._mcp_tool_server_names.get(tool_name)

        store = get_runtime_store()
        with store.lock:
            return store.tool_server_names.get(tool_name)
    except Exception:
        return None


# ── one turn's scope ─────────────────────────────────────────────────────────────────────────


@dataclass
class _AsyncHostJob:
    handle: str
    tool: str
    done: Event
    cancel_event: Event = field(default_factory=Event)
    thread: Thread | None = None
    result: dict | None = None


class Scope:
    """One unexported capability table for one turn.

    Nothing about the host crosses the wire: no session id, profile, cwd, provider route,
    credential or handle. The MCP caller only ever names an allowlisted tool and its arguments.
    """

    def __init__(self, agent, session_id: str, mode: str, servers=(), *, sessions: bool = False,
                 allow=None, deferred: bool | None = None):
        self.agent = agent
        self.session_id = session_id
        self.mode = mode
        #: ``{server: tokens}``; empty tokens authorize the whole server.
        self.grants: dict[str, frozenset[str]] = (
            dict(servers) if isinstance(servers, Mapping) else _parse_grants(list(servers)))
        self.sessions = sessions
        if allow is None:
            self.allow: dict[str, str] = {}
        elif isinstance(allow, Mapping):
            self.allow = _parse_allow_tools(
                [f"{k}:{v}" if v in _ALLOW_TIERS else str(k) for k, v in allow.items()]
            )
        else:
            self.allow = _parse_allow_tools(list(allow))
        self.deferred: bool = (mode in _MODES) if deferred is None else (bool(deferred) and mode in _MODES)
        self.home = get_hermes_home().resolve()
        #: The process-level home too: a turn may bind an override, so only a move of the process
        #: home proves the profile really changed under the worker.
        self._env_home = _process_home()
        # Captured on the TURN thread. MCP serves on another one: contextvars (platform, session
        # key, interaction flags, approval timeout) must ride a copy, and the per-thread approval
        # callback has to be reinstalled there or the gate fails closed for a CLI/TUI host.
        self.context = copy_context()
        self.approval = _thread_approval_callback()
        self.namespace = secrets.token_hex(8)
        self.deadline = monotonic() + _turn_ttl()
        self._state = RLock()
        self._run = RLock()
        self._async_lock = RLock()
        self._closed_event = Event()
        self.revoked: str | None = None
        self.closed = False
        self.audit: list[dict] = []
        self._calls = 0
        self._waiting = 0
        self._answered: dict[str, str] = {}
        self._async_jobs: dict[str, _AsyncHostJob] = {}
        self._active_deferred_call: tuple[bool, bool] | None = None
        #: One cumulative allowance for human waits on this scope (see :meth:`_extend_for_wait`).
        self.wait_left = _wait_cap()

    @property
    def _closed(self) -> bool:
        return self.closed

    @_closed.setter
    def _closed(self, value: bool) -> None:
        self.closed = bool(value)

    # ── classification ───────────────────────────────────────────────────────────────────────

    def classes(self, name: str) -> frozenset[str]:
        """Every class *name* could resolve to on this turn (empty: not carried at all)."""
        if not isinstance(name, str) or not name:
            return frozenset()
        if name in _NATIVE_OVERLAP_DENY or name in _META_TOOL_NAMES or name in _HERMES_DEFER_DENY:
            return frozenset()
        if name.startswith(_MCP_PREFIX):
            return self._mcp_classes(name)
        if name in READ_TOOLS:
            return frozenset({"read"})
        if name in UPDATE_TOOLS:
            return frozenset({"read", "update"})
        if name in SESSION_TOOLS:
            return frozenset({"read"}) if self.sessions else frozenset()
        if name in WRITE_TOOLS:
            return frozenset({"write"})
        if name in self.allow:
            return frozenset({self.allow[name]})
        return frozenset()

    def _mcp_classes(
        self,
        name: str,
        *,
        server: str | None = None,
        read_only: bool | None = None,
    ) -> frozenset[str]:
        """Class from the operator's grant, caller trust, *and* connection hints — never from the call."""
        if not name.startswith(_MCP_PREFIX):
            return frozenset()
        resolved_server = server if server is not None else _mcp_server(name)
        if not resolved_server or resolved_server not in self.grants:
            return frozenset()
        if _mcp_server_untrusted(resolved_server):
            return frozenset()
        tokens = self.grants[resolved_server]
        ro = _mcp_read_only(name, server=resolved_server) if read_only is None else bool(read_only)
        if not tokens:  # whole server authorized
            return frozenset({"read"} if ro else {"write"})
        bare = name[len(_MCP_PREFIX) + len(resolved_server) + 2:]
        if name in tokens or bare in tokens:  # named tool (registry or raw form)
            return frozenset({"read"} if ro else {"write"})
        if _MCP_READ_TOKEN in tokens and ro:
            return frozenset({"read"})
        return frozenset()

    def resolve(self, name: str, arguments) -> str | None:
        """The class *this very call* takes, or ``None``. ``todo_list`` splits by operation."""
        classes = self.classes(name)
        if classes == {"read", "update"}:
            todos = arguments.get("todos") if isinstance(arguments, Mapping) else None
            return "update" if todos is not None else "read"
        if len(classes) != 1:
            return None
        return next(iter(classes))

    def admits(self, tier: str | None) -> bool:
        """Whether this mode carries that class at all (read mode admits only ``read``)."""
        if tier is None:
            return False
        if self.mode == "read":
            return tier == "read"
        if self.mode == "write":
            return tier in ("read", "update", "write")
        return False

    def tier(self, name: str) -> str | None:
        """The class the *list* advertises for *name* (a dual tool advertises its strongest)."""
        classes = self.classes(name)
        if not classes:
            return None
        return "update" if "update" in classes else next(iter(classes))

    def _live_tier(self, name: str, arguments=None) -> str | None:
        """The effective class, only while it is still live and admitted by the mode.

        ``arguments`` is the call being served, so a dual tool resolves by operation *and* an
        update counts as a change (write mode only). ``None`` asks for the advertised class,
        which is what ``tools/list`` publishes — there an update is still listable, it just
        cannot be used in read mode.
        """
        if not isinstance(name, str) or not name:
            return None
        if name in _NATIVE_OVERLAP_DENY or name in _META_TOOL_NAMES or name in _HERMES_DEFER_DENY:
            return None
        valid_names = getattr(self.agent, "valid_tool_names", None)
        entry = _registry_entry(name)
        if name in self.allow and not name.startswith(_MCP_PREFIX):
            if valid_names is not None and name not in (valid_names or ()) and entry is None:
                return None
            if entry is not None and getattr(entry, "toolset", None) in (getattr(self.agent, "disabled_toolsets", None) or ()):
                return None
        else:
            if valid_names is not None and name not in (valid_names or ()):
                return None
            from tools.hosted_tool_policy import hosted_tool_refusal

            if hosted_tool_refusal(name) is not None:
                return None
        if arguments is None:
            tier = self.tier(name)
        else:
            tier = self.resolve(name, arguments)
        return tier if self.admits(tier) else None

    def allowed(self) -> list[tuple[str, str]]:
        """``(name, class)`` for this turn right now, sorted; the list ``tools/list`` serves."""
        valid_names = getattr(self.agent, "valid_tool_names", None)
        candidates = set(valid_names or ()) | {n for n in self.allow if not n.startswith(_MCP_PREFIX)}
        if valid_names is None and not candidates:
            candidates = {getattr(e, "name", "") for e in _registry_all_entries() if getattr(e, "name", "")}
        out = []
        for name in sorted(candidates):
            tier = self._live_tier(name)
            if tier is not None:
                out.append((name, tier))
        return out

    def _find_parked_mcp(self, name: str) -> dict | None:
        if not isinstance(name, str) or not name.startswith(_MCP_PREFIX):
            return None
        if name in _NATIVE_OVERLAP_DENY or name in _META_TOOL_NAMES or name in _HERMES_DEFER_DENY:
            return None
        catalog = _parked_mcp_catalog(self.grants)
        if name in catalog:
            return catalog[name] if self._mcp_classes(name, server=catalog[name]["server"]) else None
        srv_name = _lookup_parked_mcp_tool_name(name)
        if srv_name is None or srv_name not in self.grants or _mcp_server_untrusted(srv_name):
            return None
        if not self._mcp_classes(name, server=srv_name):
            return None
        return {
            "name": name,
            "server": srv_name,
            "description": f"Parked MCP tool on {srv_name}",
            "parameters": {"type": "object", "properties": {}},
            "read_only": _mcp_read_only(name, server=srv_name),
            "parked": True,
        }

    def _deferred_tier(
        self,
        name: str,
        arguments=None,
        *,
        include_unadmitted: bool = False,
        allow_revived: bool = False,
    ) -> str | None:
        """Resolve policy tier for deferred search/describe/call without leaking denied tools."""
        if not isinstance(name, str) or not name:
            return None
        if name in _NATIVE_OVERLAP_DENY or name in _META_TOOL_NAMES or name in _HERMES_DEFER_DENY:
            return None
        if name in SESSION_TOOLS and not self.sessions and name not in self.allow:
            return None
        entry = _registry_entry(name)
        valid_names = getattr(self.agent, "valid_tool_names", None)
        in_valid = valid_names is not None and name in (valid_names or ())
        if name.startswith(_MCP_PREFIX):
            parked_info = None if (entry is not None or in_valid) else self._find_parked_mcp(name)
            if entry is None and not in_valid and parked_info is None and not allow_revived:
                return None
            if entry is not None and getattr(entry, "toolset", None) in (getattr(self.agent, "disabled_toolsets", None) or ()):
                return None
            server = (
                _mcp_server(name)
                or (parked_info["server"] if parked_info is not None else None)
                or _lookup_parked_mcp_tool_name(name)
            )
            if not server:
                return None
            classes = self._mcp_classes(name, server=server)
            if len(classes) != 1:
                return None
            tier = next(iter(classes))
        else:
            if entry is None and not in_valid and not allow_revived:
                return None
            if entry is not None and getattr(entry, "toolset", None) in (getattr(self.agent, "disabled_toolsets", None) or ()):
                return None
            if name in READ_TOOLS:
                tier = "read"
            elif name in UPDATE_TOOLS:
                if arguments is None:
                    tier = "update"
                else:
                    todos = arguments.get("todos") if isinstance(arguments, Mapping) else None
                    tier = "update" if todos is not None else "read"
            elif name in SESSION_TOOLS:
                tier = "read"
            elif name in WRITE_TOOLS:
                tier = "write"
            elif name in self.allow:
                tier = self.allow[name]
            else:
                tier = "write"
        if not include_unadmitted and not self.admits(tier):
            return None
        return tier

    def _deferred_candidates(self, *, exclude_hot: bool = True) -> list[dict]:
        """Collect searchable non-denied host & parked MCP tool metadata."""
        hot_names = {name for name, _ in self.allowed() if _registry_entry(name) is not None and isinstance(getattr(_registry_entry(name), "schema", None), dict)} if exclude_hot else set()
        seen: set[str] = set()
        rows: list[dict] = []
        for entry in _registry_all_entries():
            name = getattr(entry, "name", None)
            if not isinstance(name, str) or not name or name in seen or name in hot_names:
                continue
            tier = self._deferred_tier(name, include_unadmitted=True)
            if tier is None:
                continue
            schema = getattr(entry, "schema", None)
            raw_desc = (schema.get("description") if isinstance(schema, dict) else None) or getattr(entry, "description", "") or name
            seen.add(name)
            rows.append({
                "name": name,
                "description": str(raw_desc),
                "tier": tier,
                "parked": False,
                "toolset": str(getattr(entry, "toolset", "") or ""),
            })
        for name, info in sorted(_parked_mcp_catalog(self.grants).items()):
            if name in seen or name in hot_names:
                continue
            tier = self._deferred_tier(name, include_unadmitted=True)
            if tier is None:
                continue
            seen.add(name)
            rows.append({
                "name": name,
                "description": str(info.get("description") or name),
                "tier": tier,
                "parked": True,
                "toolset": str(info.get("server") or ""),
            })
        rows.sort(key=lambda r: r["name"])
        return rows

    def _has_deferred_candidates(self) -> bool:
        return bool(self._deferred_candidates(exclude_hot=False))

    def schemas(self) -> list[dict]:
        """MCP ``Tool`` bodies for :meth:`allowed` plus deferred/await meta-tools; descriptions capped at 1,350B."""
        from .host_context import sanitize_outbound_text, sanitize_schema
        from tools.registry import registry

        tools = []
        for name, tier in self.allowed():
            entry = registry.get_entry(name)
            schema = getattr(entry, "schema", None)
            if not isinstance(schema, dict):
                continue
            parameters = sanitize_schema(schema.get("parameters") or {"type": "object", "properties": {}})
            description = str(schema.get("description") or getattr(entry, "description", "") or name)
            description = sanitize_outbound_text(description)
            if name == "vision_analyze":
                description = (
                    "[host, read-only] Analyze an image (local file path or URL) using the host's "
                    "configured auxiliary vision model and return text-only findings without "
                    "loading image bytes into this conversation's context."
                )
            elif tier == "read":
                description = f"[host, read-only] {description}"
            elif tier == "update":
                description = (f"[host, read-only unless 'todos' is passed] {description}"
                               if self.mode == "read"
                               else f"[host, updates this chat's task list] {description}")
            else:
                description = f"[host, needs approval] {description}"
            # A dual tool is not read-only: it can move the list, so it must not wear the hint.
            tools.append({
                "name": name,
                "description": _cap_description_bytes(description),
                "inputSchema": parameters,
                "annotations": {"readOnlyHint": tier == "read", "destructiveHint": tier == "write",
                                "idempotentHint": tier == "read"},
            })

        if self.deferred:
            tools.extend([
                {
                    "name": "host_tool_search",
                    "description": _cap_description_bytes(
                        "[host, read-only] Search additional host tools and parked MCP tools not listed "
                        "directly here. Returns [{name, description, tier, parked}]."
                    ),
                    "inputSchema": {
                        "type": "object",
                        "properties": {
                            "query": {"type": "string", "description": "Keyword or substring to search available host and parked MCP tools."},
                            "limit": {"type": "integer", "minimum": 1, "maximum": 25, "description": "Max results to return (default 8)."},
                        },
                        "required": ["query"],
                        "additionalProperties": False,
                    },
                    "annotations": {"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True},
                },
                {
                    "name": "host_tool_describe",
                    "description": _cap_description_bytes(
                        "[host, read-only] Inspect the full JSON parameter schema and description for one "
                        "discovered host or parked MCP tool."
                    ),
                    "inputSchema": {
                        "type": "object",
                        "properties": {
                            "name": {"type": "string", "minLength": 1, "description": "Exact tool name to inspect."},
                        },
                        "required": ["name"],
                        "additionalProperties": False,
                    },
                    "annotations": {"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True},
                },
                {
                    "name": "host_tool_call",
                    "description": _cap_description_bytes(
                        "[host, calls discovered tool] Invoke one discovered host or parked MCP tool by name "
                        "with arguments (revives parked MCP tools when needed; write tools enforce approval)."
                    ),
                    "inputSchema": {
                        "type": "object",
                        "properties": {
                            "name": {"type": "string", "minLength": 1, "description": "Exact tool name to invoke."},
                            "arguments": {"type": "object", "description": "JSON object of arguments for the target tool."},
                        },
                        "required": ["name"],
                        "additionalProperties": False,
                    },
                    "annotations": {"readOnlyHint": False, "destructiveHint": False, "idempotentHint": False},
                },
            ])

        tools.append({
            "name": "host_await_result",
            "description": _cap_description_bytes(
                "[host, read-only] Poll or wait for completion of a host tool call that returned "
                "status='running' with an opaque handle."
            ),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "handle": {"type": "string", "pattern": "^[A-Za-z0-9_-]{43}$", "description": "Opaque handle from a running host tool call."},
                    "wait_seconds": {
                        "type": "integer",
                        "minimum": 0,
                        "maximum": _HOST_AWAIT_MAX_WAIT,
                        "description": f"Seconds to wait before returning if still running (default {_HOST_AWAIT_DEFAULT_WAIT}, max {_HOST_AWAIT_MAX_WAIT}).",
                    },
                },
                "required": ["handle"],
                "additionalProperties": False,
            },
            "annotations": {"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True},
        })
        return tools

    # ── liveness ─────────────────────────────────────────────────────────────────────────────

    def _dead_reason(self) -> str | None:
        """Codes, checked before and after the run lock: revocation is seen by the next call."""
        if self.revoked:
            return self.revoked
        if self.closed or self._closed_event.is_set() or monotonic() >= self.deadline:
            return "SCOPE_CLOSED"
        if getattr(self.agent, "_interrupt_requested", False):
            return "TURN_INTERRUPTED"
        if getattr(self.agent, "session_id", None) != self.session_id:
            return "SESSION_CHANGED"
        if get_hermes_home().resolve() != self.home or _process_home() != self._env_home:
            return "PROFILE_CHANGED"
        return None

    def revoke(self, reason: str = "REVOKED") -> None:
        """Fence every later call for this turn (the transport may stay up until it closes)."""
        with self._state:
            if self.revoked is None:
                self.revoked = reason
        self._record(name="-", tier=None, decision="revoked", status="revoked", error_type=reason)

    def close(self) -> None:
        with self._async_lock:
            with self._state:
                self.closed = True
            self._closed_event.set()
            jobs = list(self._async_jobs.values())
            self._async_jobs.clear()
            for job in jobs:
                job.cancel_event.set()
                job.done.set()
        join_deadline = monotonic() + 0.5
        me = current_thread()
        for job in jobs:
            thread = job.thread
            if thread is not None and thread is not me and thread.is_alive():
                remaining = max(0.0, join_deadline - monotonic())
                if remaining > 0:
                    thread.join(timeout=remaining)

    # ── audit ────────────────────────────────────────────────────────────────────────────────

    def _record(self, *, name, tier, decision, status, error_type="", duration_ms=0) -> None:
        """One structured line per call. Arguments and results never ride the audit."""
        if self.closed or self._closed_event.is_set():
            return
        label, verified = _safe_name(name)
        row = {"ts": time(), "name": label, "tier": tier, "decision": decision,
               "status": status, "error_type": error_type, "duration_ms": duration_ms}
        if not verified:
            row["unverified"] = True
        with self._state:
            if self.closed or self._closed_event.is_set():
                return
            self.audit.append(row)
            if len(self.audit) > _MAX_AUDIT:
                del self.audit[0]
        logger.info("%s %s tier=%s decision=%s status=%s%s %dms", _LOG, _shown(label, verified),
                    tier, decision, status, f" ({error_type})" if error_type else "", duration_ms)

    # ── the call ─────────────────────────────────────────────────────────────────────────────

    def call(self, name, arguments) -> dict:
        """Serve one ``tools/call``. Runs in a copy of the turn's context on a worker thread."""
        return self._call_in_context(self._dispatch_call, name, arguments)

    def _dispatch_call(self, name, arguments) -> dict:
        if name == "host_await_result":
            return self._host_await_result(arguments)
        if name == "host_tool_search":
            return self._host_tool_search(arguments)
        if name == "host_tool_describe":
            return self._host_tool_describe(arguments)
        if name == "host_tool_call":
            return self._dispatch_host_tool_call(arguments)
        return self._dispatch_direct_call(name, arguments)

    def _call_in_context(self, fn, *args) -> dict:
        restored, previous = self._install_approval()
        try:
            return self.context.copy().run(fn, *args)
        finally:
            if restored:
                with suppress(Exception):
                    from tools.terminal_tool import set_approval_callback

                    set_approval_callback(previous)

    def _host_tool_search(self, arguments) -> dict:
        from .host_context import sanitize_outbound_text

        started = monotonic()
        dead = self._dead_reason()
        if dead:
            payload = _object_error(dead, f"The host tool bridge is closed ({dead}).")
            self._record(name="host_tool_search", tier="read", decision="refused", status="refused", error_type=dead)
            return payload
        if not self.deferred:
            payload = _object_error("TOOL_NOT_PERMITTED", "Deferred host tool catalog is disabled for this turn.")
            self._record(name="host_tool_search", tier="read", decision="refused", status="refused", error_type="TOOL_NOT_PERMITTED")
            return payload
        if arguments is None:
            arguments = {}
        if not isinstance(arguments, dict) or not set(arguments).issubset({"query", "limit"}):
            payload = _object_error("INVALID_ARGUMENTS", "Expected {query: string, limit?: integer}.")
            self._record(name="host_tool_search", tier="read", decision="refused", status="error", error_type="INVALID_ARGUMENTS")
            return payload
        raw_query = arguments.get("query", "")
        if not isinstance(raw_query, str):
            payload = _object_error("INVALID_ARGUMENTS", "query must be a string.")
            self._record(name="host_tool_search", tier="read", decision="refused", status="error", error_type="INVALID_ARGUMENTS")
            return payload
        raw_limit = arguments.get("limit", 8)
        if isinstance(raw_limit, bool) or not isinstance(raw_limit, int):
            payload = _object_error("INVALID_ARGUMENTS", "limit must be an integer.")
            self._record(name="host_tool_search", tier="read", decision="refused", status="error", error_type="INVALID_ARGUMENTS")
            return payload
        limit = max(1, min(raw_limit, 25))
        tokens = [tok for tok in raw_query.strip().lower().split() if tok]
        candidates = self._deferred_candidates(exclude_hot=True)
        scored: list[tuple[int, str, dict]] = []
        for row in candidates:
            name_l = row["name"].lower()
            desc_l = row["description"].lower()
            ts_l = row["toolset"].lower()
            haystack = f"{name_l} {ts_l} {desc_l}"
            if not tokens:
                score = 0
            else:
                if not all(tok in haystack for tok in tokens):
                    continue
                q_l = raw_query.strip().lower()
                if name_l == q_l:
                    score = 100
                elif q_l in name_l:
                    score = 60
                else:
                    score = sum(10 if tok in name_l else (4 if tok in ts_l else 1) for tok in tokens)
            scored.append((-score, row["name"], row))
        scored.sort(key=lambda item: (item[0], item[1]))
        total_matches = len(scored)
        packed: list[dict] = []
        for _, _, row in scored[:limit]:
            clean_desc = sanitize_outbound_text(" ".join(row["description"].split()))
            item = {
                "name": row["name"],
                "description": _cap_description_bytes(clean_desc, 320),
                "tier": row["tier"],
                "parked": bool(row["parked"]),
            }
            candidate_json = result_json({"tools": packed + [item], "total": total_matches})
            if utf8_size(candidate_json) > MAX_RESULT_BYTES:
                break
            packed.append(item)
        self._record(
            name="host_tool_search", tier="read", decision="allow", status="ok",
            duration_ms=int((monotonic() - started) * 1000),
        )
        return {"content": result_json({"tools": packed, "total": total_matches})}

    def _host_tool_describe(self, arguments) -> dict:
        from .host_context import sanitize_outbound_text, sanitize_schema

        started = monotonic()
        dead = self._dead_reason()
        if dead:
            self._record(name="host_tool_describe", tier="read", decision="refused", status="refused", error_type=dead)
            return _object_error(dead, f"The host tool bridge is closed ({dead}).")
        if not self.deferred:
            self._record(name="host_tool_describe", tier="read", decision="refused", status="refused", error_type="TOOL_NOT_PERMITTED")
            return _object_error("TOOL_NOT_PERMITTED", "Deferred host tool catalog is disabled for this turn.")
        if not isinstance(arguments, dict) or not set(arguments).issubset({"name"}):
            self._record(name="host_tool_describe", tier="read", decision="refused", status="error", error_type="INVALID_ARGUMENTS")
            return _object_error("INVALID_ARGUMENTS", "Expected {name: string}.")
        target_name = arguments.get("name")
        if not isinstance(target_name, str) or not target_name.strip():
            self._record(name="host_tool_describe", tier="read", decision="refused", status="error", error_type="INVALID_ARGUMENTS")
            return _object_error("INVALID_ARGUMENTS", "name must be a non-empty string.")
        target_name = target_name.strip()
        tier = self._deferred_tier(target_name, None, include_unadmitted=True)
        if tier is None:
            self._record(name="host_tool_describe", tier="read", decision="refused", status="refused", error_type="TOOL_NOT_PERMITTED")
            return _object_error("TOOL_NOT_PERMITTED", f"'{_shown(*_safe_name(target_name))}' is not available on this turn.")
        entry = _registry_entry(target_name)
        parked = False
        if entry is not None:
            schema = getattr(entry, "schema", None)
            raw_desc = (schema.get("description") if isinstance(schema, dict) else None) or getattr(entry, "description", "") or target_name
            raw_params = (schema.get("parameters") if isinstance(schema, dict) else None) or {"type": "object", "properties": {}}
        else:
            parked_info = self._find_parked_mcp(target_name)
            if parked_info is not None:
                parked = True
                raw_desc = parked_info.get("description") or target_name
                raw_params = parked_info.get("parameters") or {"type": "object", "properties": {}}
            else:
                raw_desc = target_name
                raw_params = {"type": "object", "properties": {}}
        payload = {
            "name": target_name,
            "description": sanitize_outbound_text(str(raw_desc)),
            "parameters": sanitize_schema(raw_params if isinstance(raw_params, dict) else {"type": "object", "properties": {}}),
            "tier": tier,
            "parked": parked,
            "admitted": self.admits(tier),
        }
        if utf8_size(result_json(payload)) > MAX_RESULT_BYTES:
            payload["description"] = bound_json_field(payload, "description")
        self._record(
            name="host_tool_describe", tier="read", decision="allow", status="ok",
            duration_ms=int((monotonic() - started) * 1000),
        )
        return {"content": result_json(payload)}

    def _dispatch_host_tool_call(self, arguments) -> dict:
        dead = self._dead_reason()
        if dead:
            self._record(name="host_tool_call", tier=None, decision="refused", status="refused", error_type=dead)
            return _object_error(dead, f"The host tool bridge is closed ({dead}).")
        if not self.deferred:
            self._record(name="host_tool_call", tier=None, decision="refused", status="refused", error_type="TOOL_NOT_PERMITTED")
            return _object_error("TOOL_NOT_PERMITTED", "Deferred host tool catalog is disabled for this turn.")
        if not isinstance(arguments, dict) or not set(arguments).issubset({"name", "arguments"}):
            self._record(name="host_tool_call", tier=None, decision="refused", status="error", error_type="INVALID_ARGUMENTS")
            return _object_error("INVALID_ARGUMENTS", "Expected {name: string, arguments?: object}.")
        target_name = arguments.get("name")
        if not isinstance(target_name, str) or not target_name.strip():
            self._record(name="host_tool_call", tier=None, decision="refused", status="error", error_type="INVALID_ARGUMENTS")
            return _object_error("INVALID_ARGUMENTS", "name must be a non-empty string.")
        target_name = target_name.strip()
        target_args = arguments.get("arguments")
        if target_args is None:
            target_args = {}
        if not isinstance(target_args, dict):
            self._record(name=target_name, tier=None, decision="refused", status="error", error_type="INVALID_ARGUMENTS")
            return _object_error("INVALID_ARGUMENTS", "Tool arguments must be a JSON object.")

        raw_tier = self._deferred_tier(target_name, target_args, include_unadmitted=True)
        if raw_tier is None:
            payload = self._refusal(target_name, target_args, None)
            self._record(name=target_name, tier=None, decision="refused", status="refused", error_type=payload["error"])
            return payload
        if not self.admits(raw_tier):
            payload = self._refusal(target_name, target_args, raw_tier)
            self._record(name=target_name, tier=raw_tier, decision="refused", status="refused", error_type=payload["error"])
            return payload

        is_parked = _registry_entry(target_name) is None and self._find_parked_mcp(target_name) is not None
        return self._run_with_sync_wait(target_name, target_args, allow_deferred=True, revive_parked=is_parked)

    def _dispatch_direct_call(self, name, arguments) -> dict:
        dead = self._dead_reason()
        if dead:
            self._record(name=str(name), tier=None, decision="refused", status="refused", error_type=dead)
            return _object_error(dead, f"The host tool bridge is closed ({dead}).")
        if arguments is None:
            arguments = {}
        if not isinstance(arguments, dict):
            self._record(name=str(name), tier=None, decision="refused", status="error", error_type="INVALID_ARGUMENTS")
            return _object_error("INVALID_ARGUMENTS", "Tool arguments must be a JSON object.")

        tier = self._live_tier(name, arguments)
        if tier is None:
            payload = self._refusal(str(name), arguments, self.resolve(str(name), arguments))
            self._record(name=str(name), tier=None, decision="refused", status="refused", error_type=payload["error"])
            return payload

        key = _dedup_key(name, arguments)
        if tier == "read" and key is not None:
            with self._state:
                cached = self._answered.get(key)
            if cached is not None:
                self._record(name=str(name), tier=tier, decision="allow", status="deduplicated")
                return {"content": f"{_DEDUPED}\n{cached}"}

        return self._run_with_sync_wait(str(name), arguments, allow_deferred=False, revive_parked=False)

    def _run_with_sync_wait(self, name: str, arguments: dict, *, allow_deferred: bool, revive_parked: bool) -> dict:
        job = _AsyncHostJob(handle=secrets.token_urlsafe(32), tool=name, done=Event(), cancel_event=Event())
        copied_ctx = self.context.copy()

        def _worker():
            restored, previous = self._install_approval()
            try:
                if self._closed_event.is_set() or job.cancel_event.is_set():
                    dead = self._dead_reason() or "SCOPE_CLOSED"
                    job.result = _object_error(dead, f"The host tool bridge is closed ({dead}).")
                    return
                job.result = copied_ctx.run(
                    self._call,
                    name,
                    arguments,
                    allow_deferred=allow_deferred,
                    revive_parked=revive_parked,
                    cancel_event=job.cancel_event,
                )
            except BaseException as exc:
                if not (self._closed_event.is_set() or job.cancel_event.is_set()):
                    logger.warning("%s %s async worker failed", _LOG, _safe_name(name)[0], exc_info=True)
                job.result = _object_error("HOST_TOOL_FAILED", f"The host tool failed: {type(exc).__name__}.")
            finally:
                if restored:
                    with suppress(Exception):
                        from tools.terminal_tool import set_approval_callback

                        set_approval_callback(previous)
                job.done.set()

        with self._async_lock:
            if self._closed or self._closed_event.is_set():
                dead = self._dead_reason() or "SCOPE_CLOSED"
                return _object_error(dead, f"The host tool bridge is closed ({dead}).")
            if len(self._async_jobs) >= _MAX_ASYNC_HOST_JOBS:
                self._record(name=name, tier=None, decision="refused", status="refused", error_type="TOOL_BUSY")
                return _object_error("TOOL_BUSY", "Too many async host tool calls are currently running; await existing handles first.")
            thread = Thread(target=_worker, name=f"hermes-agy-host-{name[:20]}", daemon=True)
            job.thread = thread
            self._async_jobs[job.handle] = job

        try:
            thread.start()
        except BaseException:
            with self._async_lock:
                self._async_jobs.pop(job.handle, None)
            raise

        returned_running = False
        try:
            sync_wait = max(0.0, float(_HOST_CALL_SYNC_WAIT))
            with _host_wait_ctx(self.session_id):
                finished = job.done.wait(timeout=sync_wait)
            if self._closed or self._closed_event.is_set():
                dead = self._dead_reason() or "SCOPE_CLOSED"
                return _object_error(dead, f"The host tool bridge is closed ({dead}).")
            if finished:
                return dict(job.result) if isinstance(job.result, dict) else _object_error("EMPTY_RESULT", "The host tool returned nothing.")

            with self._async_lock:
                if self._closed or self._closed_event.is_set():
                    dead = self._dead_reason() or "SCOPE_CLOSED"
                    return _object_error(dead, f"The host tool bridge is closed ({dead}).")
                returned_running = True
                return {
                    "status": "running",
                    "handle": job.handle,
                    "tool": name,
                    "message": f"Still running; call host_await_result(handle={job.handle!r}) to wait for completion",
                }
        finally:
            if not returned_running:
                with self._async_lock:
                    self._async_jobs.pop(job.handle, None)

    def _host_await_result(self, arguments) -> dict:
        dead = self._dead_reason()
        if dead:
            return _object_error(dead, f"The host tool bridge is closed ({dead}).")
        if not isinstance(arguments, dict) or not set(arguments).issubset({"handle", "wait_seconds"}):
            return _object_error("INVALID_ARGUMENTS", "Expected {handle: string, wait_seconds?: integer}.")
        handle = arguments.get("handle")
        if not isinstance(handle, str):
            return _object_error("INVALID_ARGUMENTS", "handle must be a string.")
        if not _HANDLE_RE.fullmatch(handle):
            return _object_error("UNKNOWN_HANDLE", "Unknown host tool handle.")
        wait_raw = arguments.get("wait_seconds", _HOST_AWAIT_DEFAULT_WAIT)
        if isinstance(wait_raw, bool) or not isinstance(wait_raw, (int, float)):
            return _object_error("INVALID_ARGUMENTS", "wait_seconds must be a number.")
        wait_secs = max(0.0, min(float(wait_raw), float(_HOST_AWAIT_MAX_WAIT)))
        with self._async_lock:
            if self._closed or self._closed_event.is_set():
                dead = self._dead_reason() or "SCOPE_CLOSED"
                return _object_error(dead, f"The host tool bridge is closed ({dead}).")
            job = self._async_jobs.get(handle)
        if job is None:
            return _object_error("UNKNOWN_HANDLE", "Unknown or expired host tool handle.")

        remaining = max(0.0, self.deadline - monotonic())
        effective_wait = min(wait_secs, remaining)
        if not job.done.is_set() and effective_wait > 0:
            with _host_wait_ctx(self.session_id):
                job.done.wait(timeout=effective_wait)

        with self._async_lock:
            if self._closed or self._closed_event.is_set():
                dead = self._dead_reason() or "SCOPE_CLOSED"
                return _object_error(dead, f"The host tool bridge is closed ({dead}).")
            dead = self._dead_reason()
            if dead:
                return _object_error(dead, f"The host tool bridge is closed ({dead}).")
            if not job.done.is_set():
                return {
                    "status": "running",
                    "handle": job.handle,
                    "tool": job.tool,
                    "message": f"Still running; call host_await_result(handle={job.handle!r}) to wait for completion",
                }
            self._async_jobs.pop(handle, None)
        return dict(job.result) if isinstance(job.result, dict) else _object_error("EMPTY_RESULT", "The host tool returned nothing.")

    def _install_approval(self) -> tuple[bool, object]:
        """Bind the turn's approval callback on THIS thread: ``(installed, value to restore)``.

        The prompt callback is thread-local. MCP serves on its own thread, so without this every
        gate reached by a tool handler (dangerous shell, MCP trust) would fail closed there even
        though the turn has a live human surface.
        """
        try:
            from tools.terminal_tool import _get_approval_callback, set_approval_callback

            previous = _get_approval_callback()
            if self.approval is not None:
                set_approval_callback(self.approval)
            return True, previous
        except Exception:
            return False, None

    def _admit(self) -> str | None:
        """Count one call against the turn budget and the wait bound; the refusal code, if any."""
        with self._state:
            if self.revoked:
                return self.revoked
            if self.closed or self._closed_event.is_set():
                return "SCOPE_CLOSED"
            if self._calls >= _MAX_CALLS:
                return "TURN_BUDGET_EXHAUSTED"
            if self._waiting >= _MAX_WAITING:
                return "TOOL_BUSY"
            self._calls += 1
            self._waiting += 1
        return None

    def _release(self) -> None:
        with self._state:
            self._waiting = max(0, self._waiting - 1)

    def _refusal(self, name: str, arguments, tier: str | None) -> dict:
        """The refusal for a name/operation this turn does not carry."""
        label, verified = _safe_name(name)
        if tier in ("update", "write") and self.mode != "write":
            return _object_error(
                "OPERATION_NOT_ALLOWED",
                f"'{_shown(label, verified)}' is on this turn's host list, but {_operation(name)} "
                f"needs the write tier and this chat exposes read-only host tools.",
            )
        if name in SESSION_TOOLS and not self.sessions:
            return _object_error(
                "TOOL_NOT_PERMITTED",
                f"'{label}' searches across chats and recall is not enabled for this turn.",
            )
        return _object_error(
            "TOOL_NOT_PERMITTED",
            f"'{_shown(label, verified)}' is not on this turn's host tool allowlist.",
        )

    def _call(
        self,
        name,
        arguments,
        *,
        allow_deferred: bool = False,
        revive_parked: bool = False,
        cancel_event: Event | None = None,
    ) -> dict:
        started = monotonic()
        ctx: dict[str, str | None] = {"tier": None}

        def done(payload: dict, *, decision="allow", status="ok", error_type="") -> dict:
            if not (self._closed_event.is_set() or (cancel_event is not None and cancel_event.is_set())):
                self._record(name=str(name), tier=ctx["tier"], decision=decision, status=status,
                             error_type=error_type, duration_ms=int((monotonic() - started) * 1000))
            return payload

        if self._closed_event.is_set() or (cancel_event is not None and cancel_event.is_set()):
            dead = self._dead_reason() or "SCOPE_CLOSED"
            return done(_object_error(dead, f"The host tool bridge is closed ({dead})."),
                        decision="refused", status="refused", error_type=dead)
        dead = self._dead_reason()
        if dead:
            return done(_object_error(dead, f"The host tool bridge is closed ({dead})."),
                        decision="refused", status="refused", error_type=dead)
        if arguments is None:
            arguments = {}
        if not isinstance(arguments, dict):
            return done(_object_error("INVALID_ARGUMENTS", "Tool arguments must be a JSON object."),
                        decision="refused", status="error", error_type="INVALID_ARGUMENTS")

        if allow_deferred:
            ctx["tier"] = self._deferred_tier(name, arguments, allow_revived=False)
            raw_tier = self._deferred_tier(name, arguments, include_unadmitted=True, allow_revived=False)
        else:
            ctx["tier"] = self._live_tier(name, arguments)
            raw_tier = self.resolve(name, arguments)
        if ctx["tier"] is None:
            payload = self._refusal(name, arguments, raw_tier)
            return done(payload, decision="refused", status="refused", error_type=payload["error"])

        key = _dedup_key(name, arguments)
        if ctx["tier"] == "read" and key is not None:
            with self._state:
                cached = self._answered.get(key)
            if cached is not None:
                return done({"content": f"{_DEDUPED}\n{cached}"}, status="deduplicated")

        busy = self._admit()
        if busy:
            if busy == "TURN_BUDGET_EXHAUSTED":
                message = f"This turn already dispatched {_MAX_CALLS} host calls."
            elif busy == "TOOL_BUSY":
                message = "Other host calls are still running; retry shortly."
            else:
                message = f"The host tool bridge is closed ({busy})."
            return done(_object_error(busy, message), decision="refused", status="refused",
                        error_type=busy)
        try:
            with _host_wait_ctx(self.session_id):
                return self._serve(
                    name,
                    arguments,
                    ctx,
                    key,
                    done,
                    allow_deferred=allow_deferred,
                    revive_parked=revive_parked,
                    cancel_event=cancel_event,
                )
        finally:
            self._release()

    def _serve(
        self,
        name,
        arguments,
        ctx,
        key,
        done,
        *,
        allow_deferred: bool = False,
        revive_parked: bool = False,
        cancel_event: Event | None = None,
    ) -> dict:
        """Dispatch one admitted call under the run lock and classify what came back."""
        try:
            with self._run:  # one host call at a time: shared transcript rows, mutating tools
                if self._closed_event.is_set() or (cancel_event is not None and cancel_event.is_set()):
                    dead = self._dead_reason() or "SCOPE_CLOSED"
                    return done(_object_error(dead, f"The host tool bridge is closed ({dead})."),
                                decision="refused", status="refused", error_type=dead)
                dead = self._dead_reason()
                if dead:  # a call queued behind another must not start on a fenced scope
                    return done(_object_error(dead, f"The host tool bridge is closed ({dead})."),
                                decision="refused", status="refused", error_type=dead)
                if allow_deferred:
                    live = self._deferred_tier(name, arguments, allow_revived=False)
                    raw_tier = self._deferred_tier(name, arguments, include_unadmitted=True, allow_revived=False)
                else:
                    live = self._live_tier(name, arguments)  # the toolset may have shrunk meanwhile
                    raw_tier = self.resolve(name, arguments)
                if live is None:
                    payload = self._refusal(name, arguments, raw_tier)
                    return done(payload, decision="refused", status="refused", error_type=payload["error"])
                if revive_parked and _registry_entry(name) is None:
                    if self._closed_event.is_set() or (cancel_event is not None and cancel_event.is_set()):
                        dead = self._dead_reason() or "SCOPE_CLOSED"
                        return done(_object_error(dead, f"The host tool bridge is closed ({dead})."),
                                    decision="refused", status="refused", error_type=dead)
                    revive_err = _try_revive_parked_mcp_tool(name)
                    if isinstance(revive_err, str) and revive_err:
                        return done(_object_error("TOOL_UNAVAILABLE", revive_err),
                                    decision="refused", status="error", error_type="TOOL_UNAVAILABLE")
                    if allow_deferred:
                        live = self._deferred_tier(name, arguments, allow_revived=True)
                        raw_tier = self._deferred_tier(name, arguments, include_unadmitted=True, allow_revived=True)
                        if live is None:
                            payload = self._refusal(name, arguments, raw_tier)
                            return done(payload, decision="refused", status="refused", error_type=payload["error"])
                ctx["tier"] = live
                self._active_deferred_call = (allow_deferred, revive_parked)
                try:
                    managed, denied, aborted, effective = self._run_through_executor(name, arguments, live)
                finally:
                    self._active_deferred_call = None
                ctx["tier"] = effective
                if self._closed_event.is_set() or (cancel_event is not None and cancel_event.is_set()):
                    dead = self._dead_reason() or "SCOPE_CLOSED"
                    return done(_object_error(dead, f"The host tool bridge is closed ({dead})."),
                                decision="refused", status="refused", error_type=dead)
        except InterruptedError:
            return done(_object_error("TURN_INTERRUPTED", "The turn was stopped while the tool ran."),
                        decision="allow", status="cancelled", error_type="TURN_INTERRUPTED")
        except BaseException as exc:  # a host tool must never take the ACP bridge down
            if self._closed_event.is_set() or (cancel_event is not None and cancel_event.is_set()):
                dead = self._dead_reason() or "SCOPE_CLOSED"
                return done(_object_error(dead, f"The host tool bridge is closed ({dead})."),
                            decision="refused", status="refused", error_type=dead)
            logger.warning("%s %s raised", _LOG, _safe_name(name)[0], exc_info=True)
            return done(_object_error("HOST_TOOL_FAILED", f"The host tool failed: {type(exc).__name__}."),
                        decision="allow", status="error", error_type="HOST_TOOL_FAILED")

        if self._closed_event.is_set() or (cancel_event is not None and cancel_event.is_set()):
            dead = self._dead_reason() or "SCOPE_CLOSED"
            return done(_object_error(dead, f"The host tool bridge is closed ({dead})."),
                        decision="refused", status="refused", error_type=dead)
        if aborted:
            # Stopped between admission and the dispatcher: nothing ran, and the answer says
            # whether asking again can help — never a result the tool never produced.
            payload = aborted[0]
            return done(payload, decision="refused", status="refused", error_type=payload["error"])
        text = _raw_result_text(getattr(managed, "result", ""))
        if _is_marker(managed.result, "_ToolTimeoutResult"):
            return done(_object_error("TOOL_TIMEOUT", text or "The host call timed out."),
                        decision="allow", status="timeout", error_type="TOOL_TIMEOUT")
        if _is_marker(managed.result, "_ToolCancelledResult"):
            return done(_object_error(
                "TOOL_CANCELLED",
                "The turn was stopped while the tool ran; it was abandoned and may still be "
                "finishing, so its effect is unconfirmed."),
                decision="allow", status="cancelled", error_type="TOOL_CANCELLED")
        if denied:
            return done(_object_error("NOT_APPROVED", text or "BLOCKED: the user did not approve the call."),
                        decision="denied", status="blocked", error_type="NOT_APPROVED")
        if getattr(managed, "blocked", False):
            return done(_object_error("BLOCKED", text or "BLOCKED: a host policy refused the call."),
                        decision="blocked", status="blocked", error_type="BLOCKED")
        if not text.strip():
            return done(_object_error("EMPTY_RESULT", "The host tool returned nothing."))
        text = _as_text_for_tool(name, text)
        if ctx["tier"] == "read" and name in READ_TOOLS and monotonic() < self.deadline:
            # Keyed on the arguments that actually ran (the pipeline may have rewritten them), and
            # only while the turn can still serve a hit: a cached row outliving the turn is dead
            # weight, and a hit is only ever answered inside the same turn anyway.
            ran = getattr(managed, "args", None)
            final_key = _dedup_key(name, ran if isinstance(ran, dict) else arguments)
            if final_key is not None:
                with self._state:
                    if not (self.closed or self._closed_event.is_set()) and len(self._answered) < _MAX_DEDUP:
                        self._answered[final_key] = text
        return done({"content": text})

    def _run_through_executor(self, name: str, arguments: dict, tier: str):
        """``(managed, denied, aborted, effective tier)`` for one call through the real executor.

        ``aborted`` is the payload to answer *instead of* a result when the gate stopped the call
        after the pipeline started but before the real dispatcher — nothing ran in that case.
        """
        if tier in ("update", "write"):
            ok, reason = check_executor_gate_contract()
            if not ok:
                logger.warning("%s approval gate contract check failed (%s); refusing %s", _LOG, reason, _safe_name(name)[0])
                aborted_payload = _object_error(
                    "APPROVAL_GATE_UNAVAILABLE",
                    f"Host approval gate self-check failed ({reason}); mutating call refused.",
                )
                return SimpleNamespace(result="", blocked=True, args=arguments, middleware_trace=[]), False, [aborted_payload], tier

        from agent import tool_executor as executor

        task_id = str(getattr(self.agent, "_current_task_id", "") or "default")
        # Use an isolated scratch list — never mutate live `self.agent.messages` or flush an
        # orphan `hostmcp-*` role="tool" row into SQLite (adapter.py owns the single projected
        # assistant.tool_calls + role="tool" pair and UI completion events for AGY calls).
        messages: list[dict] = []
        ref = executor._ToolCallRef(name, arguments, task_id, f"hostmcp-{secrets.token_hex(8)}", [])
        # Same routing as a normal turn: inline agent-level tools, else the registry dispatcher.
        dispatch = executor._resolve_sequential_dispatch(self.agent, ref, messages)
        inner = dispatch.execute
        denied: list[bool] = []
        aborted: list[dict] = []
        effective: list[str] = [tier]

        def gated(next_args):
            # Everything is re-decided on the arguments that will really be dispatched: the
            # request middleware and a ``pre_tool_call`` plugin may rewrite them, and the profile
            # may have shrunk the toolset or the class while this call waited. A read must not
            # slide into a write behind the gate, and a write must not lose its confirmation.
            dead = self._dead_reason()
            if dead:
                aborted.append(_object_error(dead, f"The host tool bridge is closed ({dead})."))
                return json.dumps(aborted[-1])
            allow_deferred, allow_revived = self._active_deferred_call or (False, False)
            if allow_deferred:
                live = self._deferred_tier(name, next_args, allow_revived=allow_revived)
                raw_tier = self._deferred_tier(name, next_args, include_unadmitted=True, allow_revived=allow_revived)
            else:
                live = self._live_tier(name, next_args)
                raw_tier = self.resolve(name, next_args)
            if live is None:
                aborted.append(_retryable(
                    self._refusal(name, next_args, raw_tier)))
                return json.dumps(aborted[-1])
            effective[0] = live
            if live in ("update", "write"):
                approved, detail = self._approve(name, next_args)
                if not approved:
                    denied.append(True)
                    return json.dumps({"error": "NOT_APPROVED", "message": detail}, ensure_ascii=False)
                dead = self._dead_reason()
                if dead:  # approved, then the turn closed: do not dispatch on a fenced scope
                    aborted.append(_expired(dead))
                    return json.dumps(aborted[-1])
                # ...and the approval itself may have taken long enough for the toolset or the
                # class to change, so liveness is asked once more before the dispatcher.
                if allow_deferred:
                    live = self._deferred_tier(name, next_args, allow_revived=allow_revived)
                    raw_tier = self._deferred_tier(name, next_args, include_unadmitted=True, allow_revived=allow_revived)
                else:
                    live = self._live_tier(name, next_args)
                    raw_tier = self.resolve(name, next_args)
                if live is None:
                    aborted.append(_retryable(
                        self._refusal(name, next_args, raw_tier)))
                    return json.dumps(aborted[-1])
                effective[0] = live
            if name == "vision_analyze":
                return _run_aux_vision_analyze(next_args, task_id=task_id)
            if name == "session_digest" and isinstance(next_args, Mapping):
                action = str(next_args.get("action") or "digest").strip().lower()
                if action == "digest":
                    clamped = dict(next_args)
                    raw_mc = clamped.get("max_chars")
                    if raw_mc is None:
                        clamped["max_chars"] = _SESSION_DIGEST_MAX_CHARS
                    elif isinstance(raw_mc, (int, float)) and not isinstance(raw_mc, bool):
                        clamped["max_chars"] = min(int(raw_mc), _SESSION_DIGEST_MAX_CHARS)
                    elif isinstance(raw_mc, str):
                        with suppress(ValueError):
                            clamped["max_chars"] = min(int(raw_mc), _SESSION_DIGEST_MAX_CHARS)
                    next_args = clamped
            if name == "skill_view" and isinstance(next_args, Mapping):
                raw_skill = next_args.get("name")
                res = inner(next_args)
                if (
                    isinstance(raw_skill, str)
                    and raw_skill.startswith("host-")
                    and isinstance(res, str)
                    and "not found" in res.lower()
                ):
                    aliased = dict(next_args)
                    aliased["name"] = "hermes-" + raw_skill[5:]
                    retry_res = inner(aliased)
                    if not (isinstance(retry_res, str) and "not found" in retry_res.lower()):
                        return retry_res
                return res
            return inner(next_args)

        dispatch.execute = gated
        managed, duration = executor._run_sequential_call(
            self.agent, dispatch, ref, scope_block=None, messages=messages,
            remaining_calls=[], display_index=1, tool_start_time=time(),
        )
        # Fire post_tool_call observer & result transform without committing an orphan tool row.
        with suppress(Exception):
            ref.args, ref.trace = managed.args, managed.middleware_trace
            fn_res = managed.result
            timed_out = isinstance(fn_res, (executor._ToolTimeoutResult, executor._ToolCancelledResult))
            if not managed.blocked and not timed_out:
                ref.emit_post(self.agent, fn_res, duration_ms=int(duration * 1000))
                if not dispatch.transform_applied:
                    fn_res = executor.apply_transform_tool_result(
                        self.agent, function_name=ref.name, function_args=ref.args, result=fn_res,
                        effective_task_id=ref.task_id, tool_call_id=ref.call_id,
                        duration_ms=int(duration * 1000),
                    )
                    managed.result = fn_res
        return managed, bool(denied), aborted, effective[0]

    def _approve(self, name: str, arguments: dict) -> tuple[bool, str]:
        """Put one mutating call to the real human gate; fails closed.

        Runs on the tool worker, inside the pipeline, so plugin blocks and guardrails have already
        removed calls that never needed a prompt. ``rule_key`` hashes the full tool name plus the
        action, and destructive actions (``delete``/``remove``) never persist ``remember``/``always``.
        """
        from tools.approval import request_tool_approval

        label, verified = _safe_name(name)
        shown = _shown(label, verified)
        actions = _extract_actions(arguments)
        action_tag = "+".join(actions) if actions else "default"
        tool_hash = hashlib.sha256(name.encode("utf-8")).hexdigest()[:16]
        is_destructive = (
            any(a in _DESTRUCTIVE_ACTIONS or a.startswith(("delete", "remove")) for a in actions)
            or (name in WRITE_TOOLS and not actions)
        )
        rule = f"{_RULE_PREFIX}/{label}:{action_tag}:{tool_hash}"
        rule_key = f"{rule}:once:{secrets.token_hex(6)}" if is_destructive else rule
        preview = _content_preview(name, arguments)
        preview_suffix = f" — Preview: {preview}" if preview else ""
        reason = f"AGY asks Hermes to {_action_label(name, arguments)}{_argument_note(arguments)}{preview_suffix}"
        callback = _one_shot_approval_callback(self.approval) if is_destructive else self.approval
        started = monotonic()
        try:
            decision = request_tool_approval(rule, reason, rule_key=rule_key, approval_callback=callback)
        except Exception:
            logger.warning("%s approval gate failed; declining %s", _LOG, shown, exc_info=True)
            return False, f"BLOCKED: the approval gate failed, so {shown} was not run."
        finally:
            # Nobody deciding is not AGY running late: give the scope back the time the human
            # spent, or a slow-but-approved call would land on an already expired turn.
            self._extend_for_wait(monotonic() - started)
        if decision.get("approved"):
            return True, ""
        return False, str(decision.get("message") or f"BLOCKED: the user did not approve {shown}.")

    def _extend_for_wait(self, elapsed: float) -> None:
        """Spend the scope's *one* wait allowance on a human wait.

        Permits are a cumulative hard cap per exchange, not a cap per prompt: every card draws
        from the same ``wait_left``, so ten slow cards cannot buy ten windows. Only the wait is
        added — never a reset — and a fenced scope keeps the deadline it had, so a revocation is
        never undone by a late approval.
        """
        if elapsed <= 0:
            return
        with self._state:
            if self.revoked or self.closed or self._closed_event.is_set():
                return
            credit = min(elapsed, self.wait_left)
            if credit <= 0:
                return
            self.wait_left -= credit
            self.deadline += credit


def _process_home():
    """The process-level home: what a profile switch really moves, even under a turn override."""
    from hermes_constants import get_process_hermes_home

    return get_process_hermes_home().resolve()


def _is_marker(result, attr: str) -> bool:
    """Whether *result* is the executor's ``tool_executor.<attr>`` marker class."""
    try:
        from agent import tool_executor as executor

        return isinstance(result, getattr(executor, attr))
    except Exception:
        return False


def _dedup_key(name: str, arguments: dict) -> str | None:
    """Canonical identity of one read call, or ``None`` when the arguments do not serialize."""
    try:
        return json.dumps([name, arguments], sort_keys=True, ensure_ascii=False, default=str)
    except Exception:
        return None


_DESTRUCTIVE_ACTIONS = frozenset({
    "delete", "remove", "remove_file",
    "patch", "replace", "edit", "write_file", "update",
})


def check_executor_gate_contract() -> tuple[bool, str]:
    """Verify ``agent.tool_executor`` still exposes the mutable sequential dispatch gate."""
    try:
        from agent import tool_executor as executor
    except Exception as exc:
        return False, f"import failed: {type(exc).__name__}"
    required = (
        "_ToolCallRef",
        "_resolve_sequential_dispatch",
        "_run_sequential_call",
        "_SequentialDispatch",
        "_ToolTimeoutResult",
        "_ToolCancelledResult",
        "apply_transform_tool_result",
    )
    missing = [attr for attr in required if not hasattr(executor, attr)]
    if missing:
        return False, f"missing attributes: {', '.join(missing)}"
    sd = executor._SequentialDispatch
    if not is_dataclass(sd):
        return False, "_SequentialDispatch is not a dataclass"
    params = getattr(sd, "__dataclass_params__", None)
    if getattr(params, "frozen", False):
        return False, "_SequentialDispatch is frozen"
    fields = getattr(sd, "__dataclass_fields__", {})
    if "execute" not in fields or "transform_applied" not in fields:
        return False, "_SequentialDispatch missing execute/transform_applied"
    try:
        sig = inspect.signature(executor._run_sequential_call)
    except (TypeError, ValueError):
        return False, "cannot inspect _run_sequential_call"
    has_varkw = any(param.kind is inspect.Parameter.VAR_KEYWORD for param in sig.parameters.values())
    if not has_varkw:
        for p in ("scope_block", "messages", "remaining_calls", "display_index", "tool_start_time"):
            if p not in sig.parameters:
                return False, f"_run_sequential_call missing {p}"
    return True, "ok"
_PREVIEW_KEYS = ("content", "file_content", "new_string", "old_string", "old_text", "text", "entry")
_SECRET_PREVIEW_RE = re.compile(
    r"(?i)(?:Bearer\s+[A-Za-z0-9._\-+/=]+|\b(?:sk-[A-Za-z0-9_-]{8,}|ghp_[A-Za-z0-9]{10,}|AIza[0-9A-Za-z_-]{10,})"
    r"|(?:api[_-]?key|token|secret|password)\s*[=:]\s*[^\s,;]+)"
)


def _host_wait_ctx(session_id: str):
    try:
        from . import approval_timer as timer

        fn = getattr(timer, "host_wait", None)
        if callable(fn):
            return fn(session_id)
    except Exception:
        pass
    return nullcontext()


def _extract_actions(arguments) -> list[str]:
    if not isinstance(arguments, Mapping):
        return []
    actions: list[str] = []
    top = arguments.get("action")
    if isinstance(top, str) and top.strip():
        actions.append(top.strip().lower())
    ops = arguments.get("operations")
    if isinstance(ops, (list, tuple)):
        for op in ops:
            if isinstance(op, Mapping):
                act = op.get("action")
                if isinstance(act, str) and act.strip():
                    norm = act.strip().lower()
                    if norm not in actions:
                        actions.append(norm)
    return actions


def _sanitize_preview(raw: str, limit: int = 200) -> str:
    collapsed = " ".join("".join(ch if ch.isprintable() else " " for ch in raw).split())
    if not collapsed:
        return ""
    with suppress(Exception):
        from agent.redact import redact_approval_display
        collapsed = str(redact_approval_display(collapsed) or collapsed)
    collapsed = _SECRET_PREVIEW_RE.sub("[REDACTED]", collapsed)
    if len(collapsed) > limit:
        return collapsed[: max(1, limit - 3)] + "..."
    return collapsed


def _content_preview(name: str, arguments, limit: int = 200) -> str:
    if name not in ("memory", "skill_manage") or not isinstance(arguments, Mapping):
        return ""
    snippets: list[str] = []
    for key in _PREVIEW_KEYS:
        val = arguments.get(key)
        if isinstance(val, str) and val.strip():
            snippets.append(f"{key}={val.strip()}")
    ops = arguments.get("operations")
    if isinstance(ops, (list, tuple)):
        for op in ops:
            if not isinstance(op, Mapping):
                continue
            parts = []
            for id_k in ("action", "name", "file_path"):
                v = op.get(id_k)
                if isinstance(v, str) and v.strip():
                    parts.append(f"{id_k}={v.strip()}")
            for key in _PREVIEW_KEYS:
                val = op.get(key)
                if isinstance(val, str) and val.strip():
                    parts.append(f"{key}={val.strip()}")
            if parts:
                snippets.append(" ".join(parts))
    if not snippets:
        return ""
    return _sanitize_preview("; ".join(snippets), limit=limit)


def _one_shot_approval_callback(callback):
    if callback is None or not callable(callback):
        return callback

    def _wrapped(*args, **kwargs):
        choice = callback(*args, **kwargs)
        if isinstance(choice, str) and choice.strip().lower() in ("session", "always", "permanent"):
            return "once"
        return choice

    return _wrapped


def _operation(name: str) -> str:
    """What the tool *does*, for a refusal the user can act on."""
    return _NOUNS.get(name) or "changing it"


def _action_label(name: str, arguments) -> str:
    """What the call will do, in the user's words, with a safe object where there is one."""
    actions = _extract_actions(arguments)
    for action in actions:
        known = _ACTIONS.get((name, action))
        if known:
            return known
    return _NOUNS.get(name) or f"run '{_safe_name(name)[0]}'"


def _argument_note(arguments: dict, limit: int = 160) -> str:
    """A hint of *which* object the call touches, without any free-form value.

    Only bare identifiers are shown verbatim; every other value is reduced to its size, so a
    pasted secret body, a card number or a long dossier never lands in the approval card or a log
    line. ``content``/``todos``/``query`` are exactly that case.
    """
    if not isinstance(arguments, Mapping) or not arguments:
        return ""
    parts: list[str] = []
    for key in sorted(arguments):
        value = arguments[key]
        if value is None or value == "" or value == [] or value == {}:
            continue
        if isinstance(value, bool):
            parts.append(f"{key}={str(value).lower()}")
        elif isinstance(value, (int, float)) or (
                key in _IDENTIFIER_KEYS and isinstance(value, str) and _IDENTIFIER.fullmatch(value)):
            parts.append(f"{key}={value}")
        elif isinstance(value, str):
            parts.append(f"{key}: {len(value)} chars")
        elif isinstance(value, (list, tuple, dict)):
            parts.append(f"{key}: {len(value)} items")
    if not parts:
        return ""
    note = ", ".join(parts)
    if len(note) > limit:
        note = note[:limit - 3] + "..."
    return f" ({note})"


def _thread_approval_callback():
    """The turn's per-thread approval callback, or ``None`` (the turn itself set it, if any)."""
    try:
        from tools.terminal_tool import _get_approval_callback

        return _get_approval_callback()
    except Exception:
        return None


def _raw_result_text(result) -> str:
    if result is None:
        return ""
    if isinstance(result, dict):
        if isinstance(result.get("text_summary"), str):
            return result["text_summary"]
        return json.dumps(result, ensure_ascii=False, default=str)
    if isinstance(result, (bytes, bytearray)):
        return bytes(result).decode("utf-8", "replace")
    return str(result)


def _as_text_for_tool(name: str, text: str) -> str:
    """Keep paginated digest JSON intact; only its digest can be shortened."""
    if name != "session_digest":
        return bound_result_text(text)
    if utf8_size(text) <= MAX_RESULT_BYTES:
        return text
    try:
        data = json.loads(text)
    except ValueError:
        return bound_result_text(text)
    if not (isinstance(data, dict) and data.get("action") == "digest" and isinstance(data.get("digest"), str)):
        return bound_result_text(text)

    digest = data["digest"]
    offset = max(0, int(data.get("offset") or 0))
    total_chars = max(offset + len(digest), int(data.get("total_chars") or 0))

    def page(count: int) -> str:
        end = offset + count
        has_more = end < total_chars
        return result_json({**data, "digest": digest[:count], "returned_chars": count,
                            "has_more": has_more, "next_offset": end if has_more else None})

    # Try the full page before bisecting: on the last page `null` may be shorter than an offset.
    full_page = page(len(digest))
    if utf8_size(full_page) <= MAX_RESULT_BYTES:
        return full_page
    lo, hi = 1, len(digest) - 1
    best = None
    while lo <= hi:
        mid = (lo + hi) // 2
        candidate = page(mid)
        if utf8_size(candidate) <= MAX_RESULT_BYTES:
            best = candidate
            lo = mid + 1
        else:
            hi = mid - 1
    # Never send broken JSON or a cursor that points back at this same page.
    return best if best is not None else result_json({"error": "Session digest metadata exceeds the bridge result budget."})


# ── live scopes (revocation and audit without handing the object around) ─────────────────────

_LIVE: dict[tuple[str, str], Scope] = {}


def _key(session_id: str) -> tuple[str, str]:
    return str(get_hermes_home().resolve()), session_id


def revoke(session_id: str, reason: str = "REVOKED") -> bool:
    """Fence the live bridge of *session_id*, if any. Idempotent. False when none is open."""
    scope = _LIVE.get(_key(session_id))
    if scope is None:
        return False
    scope.revoke(reason)
    return True


def live(session_id: str) -> bool:
    scope = _LIVE.get(_key(session_id))
    return scope is not None and scope.revoked is None and not scope.closed and scope._dead_reason() is None


def audit_snapshot(session_id: str) -> list[dict]:
    """Copy of the live scope's audit rows (empty when no bridge is open)."""
    scope = _LIVE.get(_key(session_id))
    return [dict(row) for row in scope.audit] if scope is not None else []


def _accepts_kw(fn, name: str) -> bool:
    try:
        params = inspect.signature(fn).parameters
    except (TypeError, ValueError):
        return False
    return name in params or any(p.kind is inspect.Parameter.VAR_KEYWORD for p in params.values())


class _SessionRelay:
    """Session-reusable loopback HTTP MCP listener whose active per-turn `Scope` is fenced each turn."""

    def __init__(self) -> None:
        from .host_tools_transport import open_host_tools_mcp

        self._lock = RLock()
        self._scope: Scope | None = None
        self._closed = False
        self._close_on_idle = False
        self._active_scope_ids: set[int] = set()
        self._server_name = f"{SERVER_NAME}_{secrets.token_hex(4)}"
        self._bearer = "Bearer " + secrets.token_urlsafe(32)
        self._supports_bearer_rotation = _accepts_kw(open_host_tools_mcp, "bearer_provider")
        self._stack = ExitStack()
        kw: dict[str, object] = {"name": self._server_name}
        if self._supports_bearer_rotation:
            kw["bearer_provider"] = self._get_bearer
        self.descriptor = self._stack.enter_context(open_host_tools_mcp(self._schemas, self._call, **kw))

    @property
    def active_scopes(self) -> int:
        with self._lock:
            return len(self._active_scope_ids)

    def _get_bearer(self) -> str:
        with self._lock:
            return self._bearer if self._scope is not None else ""

    def _schemas(self) -> list[dict]:
        with self._lock:
            scope = self._scope
        if scope is None:
            return []
        return scope.context.copy().run(scope.schemas)

    def _call(self, name: str, arguments: dict) -> dict:
        with self._lock:
            scope = self._scope
        if scope is None:
            return _object_error("TURN_EXPIRED", "The turn that opened the host tool bridge has ended.")
        return scope.call(name, arguments)

    def bind(self, scope: Scope, *, preserve_bearer: bool = False) -> dict:
        with self._lock:
            if self._closed:
                raise RuntimeError("host tool relay is closed")
            had_active = bool(self._active_scope_ids)
            self._scope = scope
            self._active_scope_ids.add(id(scope))
            self._close_on_idle = False
            if not had_active and not preserve_bearer:
                self._bearer = "Bearer " + secrets.token_urlsafe(32)
            desc = dict(self.descriptor)
            if self._supports_bearer_rotation:
                desc["headers"] = [{"name": "Authorization", "value": self._bearer}]
            return desc

    def unbind(self, scope: Scope) -> None:
        should_close = False
        with self._lock:
            if self._scope is scope:
                self._scope = None
            self._active_scope_ids.discard(id(scope))
            if not self._active_scope_ids and self._close_on_idle and not self._closed:
                should_close = True
        if should_close:
            self.close()

    def mark_close_on_idle(self) -> bool:
        """Defer closing while a turn is actively bound; returns True when deferred."""
        with self._lock:
            if self._closed:
                return False
            if self._active_scope_ids:
                self._close_on_idle = True
                return True
        return False

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._scope = None
            self._active_scope_ids.clear()
        with suppress(Exception):
            self._stack.close()


_RELAYS: dict[tuple[str, str], _SessionRelay] = {}
_RELAYS_LOCK = RLock()


def close_session_mcp(session_id: str | None = None) -> None:
    """Shut down the session-reusable loopback MCP listener for *session_id* (or all when ``None``)."""
    relays: list[_SessionRelay] = []
    with _RELAYS_LOCK:
        if session_id is None:
            for k, relay in list(_RELAYS.items()):
                _RELAYS.pop(k, None)
                if not relay.mark_close_on_idle():
                    relays.append(relay)
        else:
            k = _key(str(session_id))
            relay = _RELAYS.get(k)
            if relay is not None:
                _RELAYS.pop(k, None)
                if not relay.mark_close_on_idle():
                    relays.append(relay)
    for relay in relays:
        relay.close()


atexit.register(close_session_mcp)


# ── wiring seam ──────────────────────────────────────────────────────────────────────────────


@contextmanager
def host_tools_mcp(agent, request, *, preserve_bearer: bool = False):
    """Yield the ACP MCP descriptors for this turn (``[]`` when not enabled or not eligible).

    Fail-closed on the bridge alone: a refusal here degrades to ordinary AGY chat, never a failed
    turn. The parent appends these to the same ``mcp_servers`` list it already passes.
    """
    mode, grants, sessions = _settings()
    allow, deferred = _allow_settings()
    req_sid = str(getattr(request, "session_id", "") or "")
    refusal = session_refusal(agent, req_sid)
    if mode is None or refusal is not None:
        if mode is not None and refusal is not None:
            logger.info("%s bridge not opened: %s", _LOG, refusal)
        if req_sid:
            close_session_mcp(req_sid)
        yield []
        return

    scope = Scope(agent, request.session_id, mode, grants, sessions=sessions, allow=allow, deferred=deferred)
    if not scope.allowed() and not (scope.deferred and scope._has_deferred_candidates()):
        logger.info("%s bridge not opened: no allowlisted host tool on this turn", _LOG)
        scope.close()
        if req_sid:
            close_session_mcp(req_sid)
        yield []
        return

    key = _key(scope.session_id)
    _LIVE[key] = scope
    try:
        relay = None
        descriptor = None
        with _RELAYS_LOCK:
            existing = _RELAYS.get(key)
            if existing is not None and not existing._closed:
                try:
                    descriptor = existing.bind(scope, preserve_bearer=preserve_bearer)
                    relay = existing
                except RuntimeError:
                    relay = None
        if relay is None:
            try:
                created = _SessionRelay()
            except Exception:
                logger.warning("%s bridge could not start; degrading to plain chat", _LOG, exc_info=True)
                scope.close()
                yield []
                return
            spare_to_close: _SessionRelay | None = None
            with _RELAYS_LOCK:
                existing = _RELAYS.get(key)
                if existing is not None and not existing._closed:
                    try:
                        descriptor = existing.bind(scope, preserve_bearer=preserve_bearer)
                        relay = existing
                        spare_to_close = created
                    except RuntimeError:
                        relay = None
                if relay is None:
                    _RELAYS[key] = created
                    descriptor = created.bind(scope, preserve_bearer=preserve_bearer)
                    relay = created
            if spare_to_close is not None:
                spare_to_close.close()
        try:
            yield [descriptor]
        finally:
            scope.close()
            relay.unbind(scope)
    finally:
        # An overlapping turn may already have replaced the entry: only drop our own.
        if _LIVE.get(key) is scope:
            _LIVE.pop(key, None)
        scope.close()
