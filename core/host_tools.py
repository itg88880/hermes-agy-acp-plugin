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
from dataclasses import is_dataclass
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
from threading import RLock
from time import monotonic, time
from types import SimpleNamespace

from hermes_constants import get_hermes_home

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
#: One result larger than this is trimmed for the ACP frame, with a marker (the full text stays in
#: the host's own tool-result spill file when the dispatcher spilled it).
_MAX_RESULT_CHARS = 12_000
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

_TRUNCATED = "\n\n[trimmed by the host tool bridge: the result exceeded its size bound]"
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


def _mcp_read_only(tool_name: str) -> bool:
    """True only for a MCP tool discovery marked ``readOnlyHint: true``; anything else fails closed.

    Same evidence the MCP trust gate uses, so a call AGY sees as read-only is one Hermes would
    also run without asking. The registry name is regenerated from the raw name because discovery
    may have clamped it, and unsanitized names cannot be parsed back out of it. The hint must be
    the boolean ``True``: a server that sends ``"false"`` or ``1`` is not read-only by accident.
    """
    try:
        from tools import mcp_tool as core
        from tools.mcp_tool_schema import mcp_prefixed_tool_name
        from tools.mcp_tool_scope import _resolve_server_key

        server = core._mcp_tool_server_names.get(tool_name)
        if not server:
            return False
        hints = core._tool_read_only_hints.get(_resolve_server_key(server)) or {}
        matches = [flag for raw, flag in hints.items() if mcp_prefixed_tool_name(server, raw) == tool_name]
        return bool(matches) and all(flag is True for flag in matches)
    except Exception:
        return False


def _mcp_server(tool_name: str) -> str | None:
    try:
        from tools import mcp_tool as core

        return core._mcp_tool_server_names.get(tool_name)
    except Exception:
        return None


# ── one turn's scope ─────────────────────────────────────────────────────────────────────────


class Scope:
    """One unexported capability table for one turn.

    Nothing about the host crosses the wire: no session id, profile, cwd, provider route,
    credential or handle. The MCP caller only ever names an allowlisted tool and its arguments.
    """

    def __init__(self, agent, session_id: str, mode: str, servers=(), *, sessions: bool = False):
        self.agent = agent
        self.session_id = session_id
        self.mode = mode
        #: ``{server: tokens}``; empty tokens authorize the whole server.
        self.grants: dict[str, frozenset[str]] = (
            dict(servers) if isinstance(servers, Mapping) else _parse_grants(list(servers)))
        self.sessions = sessions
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
        self.revoked: str | None = None
        self.closed = False
        self.audit: list[dict] = []
        self._calls = 0
        self._waiting = 0
        self._answered: dict[str, str] = {}
        #: One cumulative allowance for human waits on this scope (see :meth:`_extend_for_wait`).
        self.wait_left = _wait_cap()

    # ── classification ───────────────────────────────────────────────────────────────────────

    def classes(self, name: str) -> frozenset[str]:
        """Every class *name* could resolve to on this turn (empty: not carried at all)."""
        if not isinstance(name, str) or not name:
            return frozenset()
        if name in READ_TOOLS:
            return frozenset({"read"})
        if name in UPDATE_TOOLS:
            return frozenset({"read", "update"})
        if name in SESSION_TOOLS:
            return frozenset({"read"}) if self.sessions else frozenset()
        if name in WRITE_TOOLS:
            return frozenset({"write"})
        return self._mcp_classes(name)

    def _mcp_classes(self, name: str) -> frozenset[str]:
        """Class from the operator's grant *and* the server's own hint — never from the call."""
        if not name.startswith(_MCP_PREFIX):
            return frozenset()
        server = _mcp_server(name)
        if server is None or server not in self.grants:
            return frozenset()
        tokens = self.grants[server]
        read_only = _mcp_read_only(name)
        if not tokens:  # whole server authorized
            return frozenset({"read"} if read_only else {"write"})
        bare = name[len(_MCP_PREFIX) + len(server) + 2:]
        if name in tokens or bare in tokens:  # named tool (registry or raw form)
            return frozenset({"read"} if read_only else {"write"})
        if _MCP_READ_TOKEN in tokens and read_only:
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
        if getattr(self.agent, "valid_tool_names", None) is not None \
                and name not in (self.agent.valid_tool_names or ()):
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
        out = []
        for name in sorted(getattr(self.agent, "valid_tool_names", None) or ()):
            tier = self._live_tier(name)
            if tier is not None:
                out.append((name, tier))
        return out

    def schemas(self) -> list[dict]:
        """MCP ``Tool`` bodies for :meth:`allowed`; tools without a registry schema are skipped."""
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
                "description": description,
                "inputSchema": parameters,
                "annotations": {"readOnlyHint": tier == "read", "destructiveHint": tier == "write",
                                "idempotentHint": tier == "read"},
            })
        return tools

    # ── liveness ─────────────────────────────────────────────────────────────────────────────

    def _dead_reason(self) -> str | None:
        """Codes, checked before and after the run lock: revocation is seen by the next call."""
        if self.revoked:
            return self.revoked
        if self.closed or monotonic() >= self.deadline:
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
        with self._state:
            self.closed = True

    # ── audit ────────────────────────────────────────────────────────────────────────────────

    def _record(self, *, name, tier, decision, status, error_type="", duration_ms=0) -> None:
        """One structured line per call. Arguments and results never ride the audit."""
        label, verified = _safe_name(name)
        row = {"ts": time(), "name": label, "tier": tier, "decision": decision,
               "status": status, "error_type": error_type, "duration_ms": duration_ms}
        if not verified:
            row["unverified"] = True
        with self._state:
            self.audit.append(row)
            if len(self.audit) > _MAX_AUDIT:
                del self.audit[0]
        logger.info("%s %s tier=%s decision=%s status=%s%s %dms", _LOG, _shown(label, verified),
                    tier, decision, status, f" ({error_type})" if error_type else "", duration_ms)

    # ── the call ─────────────────────────────────────────────────────────────────────────────

    def call(self, name, arguments) -> dict:
        """Serve one ``tools/call``. Runs in a copy of the turn's context on a worker thread."""
        restored, previous = self._install_approval()
        try:
            return self.context.copy().run(self._call, name, arguments)
        finally:
            if restored:
                with suppress(Exception):
                    from tools.terminal_tool import set_approval_callback

                    set_approval_callback(previous)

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

    def _call(self, name, arguments) -> dict:
        started = monotonic()
        ctx: dict[str, str | None] = {"tier": None}

        def done(payload: dict, *, decision="allow", status="ok", error_type="") -> dict:
            self._record(name=str(name), tier=ctx["tier"], decision=decision, status=status,
                         error_type=error_type, duration_ms=int((monotonic() - started) * 1000))
            return payload

        dead = self._dead_reason()
        if dead:
            return done(_object_error(dead, f"The host tool bridge is closed ({dead})."),
                        decision="refused", status="refused", error_type=dead)
        if arguments is None:
            arguments = {}
        if not isinstance(arguments, dict):
            return done(_object_error("INVALID_ARGUMENTS", "Tool arguments must be a JSON object."),
                        decision="refused", status="error", error_type="INVALID_ARGUMENTS")

        ctx["tier"] = self._live_tier(name, arguments)
        if ctx["tier"] is None:
            payload = self._refusal(name, arguments, self.resolve(name, arguments))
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
                return self._serve(name, arguments, ctx, key, done)
        finally:
            self._release()

    def _serve(self, name, arguments, ctx, key, done) -> dict:
        """Dispatch one admitted call under the run lock and classify what came back."""
        try:
            with self._run:  # one host call at a time: shared transcript rows, mutating tools
                dead = self._dead_reason()
                if dead:  # a call queued behind another must not start on a fenced scope
                    return done(_object_error(dead, f"The host tool bridge is closed ({dead})."),
                                decision="refused", status="refused", error_type=dead)
                live = self._live_tier(name, arguments)  # the toolset may have shrunk meanwhile
                if live is None:
                    payload = self._refusal(name, arguments, self.resolve(name, arguments))
                    return done(payload, decision="refused", status="refused", error_type=payload["error"])
                ctx["tier"] = live
                managed, denied, aborted, effective = self._run_through_executor(name, arguments, live)
                ctx["tier"] = effective
        except InterruptedError:
            return done(_object_error("TURN_INTERRUPTED", "The turn was stopped while the tool ran."),
                        decision="allow", status="cancelled", error_type="TURN_INTERRUPTED")
        except BaseException as exc:  # a host tool must never take the ACP bridge down
            logger.warning("%s %s raised", _LOG, _safe_name(name)[0], exc_info=True)
            return done(_object_error("HOST_TOOL_FAILED", f"The host tool failed: {type(exc).__name__}."),
                        decision="allow", status="error", error_type="HOST_TOOL_FAILED")

        text = _as_text_for_tool(name, getattr(managed, "result", ""))
        if aborted:
            # Stopped between admission and the dispatcher: nothing ran, and the answer says
            # whether asking again can help — never a result the tool never produced.
            payload = aborted[0]
            return done(payload, decision="refused", status="refused", error_type=payload["error"])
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
        if ctx["tier"] == "read" and name in READ_TOOLS and monotonic() < self.deadline:
            # Keyed on the arguments that actually ran (the pipeline may have rewritten them), and
            # only while the turn can still serve a hit: a cached row outliving the turn is dead
            # weight, and a hit is only ever answered inside the same turn anyway.
            ran = getattr(managed, "args", None)
            final_key = _dedup_key(name, ran if isinstance(ran, dict) else arguments)
            if final_key is not None:
                with self._state:
                    if len(self._answered) < _MAX_DEDUP:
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
            live = self._live_tier(name, next_args)
            if live is None:
                aborted.append(_retryable(
                    self._refusal(name, next_args, self.resolve(name, next_args))))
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
                live = self._live_tier(name, next_args)
                if live is None:
                    aborted.append(_retryable(
                        self._refusal(name, next_args, self.resolve(name, next_args))))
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
            if self.revoked or self.closed:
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


def _as_text(result) -> str:
    """ACP text for one host result: content is already the dispatcher's model-facing string."""
    text = _raw_result_text(result)
    if len(text) > _MAX_RESULT_CHARS:
        text = text[:_MAX_RESULT_CHARS] + _TRUNCATED
    return text


def _as_text_for_tool(name: str, result) -> str:
    """Bound *result* for ACP, keeping paginated ``session_digest`` JSON cursors exact."""
    text = _raw_result_text(result)
    if len(text) <= _MAX_RESULT_CHARS:
        return text
    if name == "session_digest":
        try:
            data = json.loads(text)
        except (TypeError, ValueError):
            data = None
        if isinstance(data, dict) and data.get("action") == "digest" and isinstance(data.get("digest"), str):
            full_digest = data["digest"]
            offset = max(0, int(data.get("offset") or 0))
            total_chars = max(offset + len(full_digest), int(data.get("total_chars") or 0))
            lo, hi = 0, len(full_digest)
            best_json: str | None = None
            while lo <= hi:
                mid = (lo + hi) // 2
                cand = dict(data)
                cand["digest"] = full_digest[:mid]
                cand["returned_chars"] = mid
                new_next = offset + mid
                has_more = new_next < total_chars
                cand["has_more"] = has_more
                cand["next_offset"] = new_next if has_more else None
                encoded = json.dumps(cand, ensure_ascii=False)
                if len(encoded) <= _MAX_RESULT_CHARS:
                    best_json = encoded
                    lo = mid + 1
                else:
                    hi = mid - 1
            if best_json is not None and hi >= 0:
                return best_json
    return text[:_MAX_RESULT_CHARS] + _TRUNCATED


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
        return scope.schemas() if scope is not None else []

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
    req_sid = str(getattr(request, "session_id", "") or "")
    refusal = session_refusal(agent, req_sid)
    if mode is None or refusal is not None:
        if mode is not None and refusal is not None:
            logger.info("%s bridge not opened: %s", _LOG, refusal)
        if req_sid:
            close_session_mcp(req_sid)
        yield []
        return

    scope = Scope(agent, request.session_id, mode, grants, sessions=sessions)
    if not scope.allowed():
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
            relay.unbind(scope)
            scope.close()
    finally:
        # An overlapping turn may already have replaced the entry: only drop our own.
        if _LIVE.get(key) is scope:
            _LIVE.pop(key, None)
        scope.close()
