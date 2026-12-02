"""Bridge one Hermes turn onto one ``agy acp`` session prompt.

Owns, for this provider:

* the runtime session handle (persisted per Hermes session, so a second turn resumes the same
  CLI conversation instead of replaying a transcript into a fresh one);
* streamed text -> the chat surface (``_fire_stream_delta``, the same seam the codex app-server
  runtime uses);
* ACP ``session/request_permission`` -> Hermes' own human approval gate, which fails CLOSED
  whenever no human can answer (cron, ``-q``, an unattended adapter);
* the user's stop button -> ``session/cancel``;
* the two turn-local bridges, opened together and closed together: a native leaf delegation
  (``delegation_bridge``) and the benign *host* tool lane (``host_tools``). Both decide their own
  eligibility, so a delegated child, a cron turn, a hosted room or a profile without either
  setting simply gets no descriptor and ordinary chat is unaffected;
* the negotiated prompt content beside the text: attachments the host attached to THIS user row
  (``media``) and agy's own tool/plan frames as activity (``activity``).

An ACP usage_update reports occupied/available model context, not a subscription invoice.
Persist that sample separately rather than synthesizing an HTTP completion's billable usage.

Delivery is a receipt, not a hope. The handoff watermark advances only when the client says the
``session/prompt`` frame was written *and* the peer answered it: a ``cancelled`` stop reason is an
acknowledgement, while a stop answered before the send, an unknown outcome and an unacknowledged
cancel leave the rows undelivered so a resend hands them over instead of a lost question looking
answered. Nothing is re-sent automatically — the adapter says what happened and how to tell.
"""

from __future__ import annotations

from contextlib import ExitStack, nullcontext, suppress
import contextvars
from functools import lru_cache
import hashlib
import json
import logging
import os
import sys
import threading
from pathlib import Path
import re
import time
from typing import Any, Callable, Optional

from ..accounts import catalog

logger = logging.getLogger(__name__)

#: ``sessions.model_config`` key holding this session's runtime handle.
STATE_KEY = "agy_acp_session"
BINDING_EPOCH_KEY = "agy_acp_binding_epoch"
_MAX_RECORDED_TOOLS = 1000
_EPOCH_UNAVAILABLE = object()

#: Sessions kept in memory when the session DB is unavailable (a bare CLI chat without a db).
_MAX_MEMORY_STATES = 64
_memory: dict[tuple[str, str], dict[str, Any]] = {}


def _read_binding_epoch(agent: Any, session_id: str) -> Any:
    db = getattr(agent, "_session_db", None)
    if db is None or not session_id:
        return None
    try:
        raw = _db_get_config(db, session_id, BINDING_EPOCH_KEY)
    except Exception:
        return _EPOCH_UNAVAILABLE
    if isinstance(raw, int) and not isinstance(raw, bool):
        return raw
    return None


def _binding_epoch_changed(agent: Any, session_id: str, start_epoch: Any) -> bool:
    if start_epoch is _EPOCH_UNAVAILABLE:
        return False
    current = _read_binding_epoch(agent, session_id)
    if current is _EPOCH_UNAVAILABLE:
        return False
    return current != start_epoch


def _extract_cancel_ack(exc: BaseException) -> tuple[bool, str]:
    cancel_outcome = str(
        getattr(exc, "late_outcome", None)
        or getattr(exc, "cancel_outcome", None)
        or ""
    ).strip().lower()
    raw_acked = bool(getattr(exc, "cancel_acked", getattr(exc, "cancelled_acked", False)))
    return (raw_acked and cancel_outcome in ("", "cancelled", "cancelled_acked")), cancel_outcome


def _format_media_notice_banner(notices: list[str]) -> str:
    if not notices:
        return ""
    return f"[Attachment notice: {'; '.join(notices)}]"


def _memory_key(session_id: str) -> tuple[str, str]:
    from hermes_constants import get_hermes_home
    return str(get_hermes_home()), session_id

#: Stderr/stdout is never echoed: ACP errors carry only a reason (see acp_client.RpcFailure).
_MAX_ERROR_CHARS = 1000


# ── runtime session state ──────────────────────────────────────────────────────────────────────


_ACTIVE_BRIDGE_LOCK = threading.Lock()
_ACTIVE_BRIDGE_TURNS: dict[tuple[str, str], int] = {}


def _read_state(agent: Any, session_id: str, *, strict: bool = False) -> dict[str, Any]:
    db = getattr(agent, "_session_db", None)
    if db is not None and session_id:
        try:
            value = _db_get_config(db, session_id, STATE_KEY)
        except Exception:
            if strict:
                raise
            logger.debug("agy acp: session state read failed", exc_info=True)
        else:
            if isinstance(value, dict):
                return dict(value)
            _memory.pop(_memory_key(session_id), None)
            return {}
    return dict(_memory.get(_memory_key(session_id), {}) or {})


def _write_state(agent: Any, session_id: str, state: dict[str, Any]) -> None:
    if session_id:
        key = _memory_key(session_id)
        if key not in _memory and len(_memory) >= _MAX_MEMORY_STATES:
            _memory.pop(next(iter(_memory)))  # bounded: oldest insertion first
        _memory[key] = dict(state)
    db = getattr(agent, "_session_db", None)
    if db is not None and session_id:
        try:
            _db_patch_config(db, session_id, {STATE_KEY: dict(state)})
        except Exception:
            # A session without a persisted row still works for this process; the next process
            # refuses to join a chat whose replies it cannot resume (see _refusal).
            logger.warning("agy acp: session state write failed", exc_info=True)


def _db_get_config(db: Any, session_id: str, key: str) -> Any:
    """One ``sessions.model_config`` value from whichever session handle the host handed us.

    Two shapes are live: a worker-scoped runtime store (``get_session_model_config_value``) and the
    persistence facade, whose named repositories carry ``sessions.get_model_config_value``.
    """
    reader = getattr(db, "get_session_model_config_value", None)
    if callable(reader):
        return reader(session_id, key)
    sessions = getattr(db, "sessions", None)
    reader = getattr(sessions, "get_model_config_value", None)
    return reader(session_id, key) if callable(reader) else None


def _db_patch_config(db: Any, session_id: str, patch: dict[str, Any]) -> None:
    """Write a ``sessions.model_config`` patch through either session handle (see _db_get_config)."""
    writer = getattr(db, "patch_session_model_config", None)
    if callable(writer):
        writer(session_id, patch)
        return
    sessions = getattr(db, "sessions", None)
    writer = getattr(sessions, "patch_model_config", None)
    if callable(writer):
        writer(session_id, patch)
        return
    raise AttributeError("this session handle exposes no model-config patch")


# ── the CLI itself ────────────────────────────────────────────────────────────────────────────


def _resolve_binary() -> Optional[str]:
    return catalog._resolve_binary()


def _client():
    """The ACP client module (an indirection so tests can substitute a fake, never a stub provider)."""
    from . import acp_client

    return acp_client


# ── display / human interaction ───────────────────────────────────────────────────────────────


_STREAM_TOUCH_INTERVAL_S = 5.0


def _maybe_touch_stream(agent: Any) -> None:
    now = time.monotonic()
    last = getattr(agent, "_agy_last_stream_touch", 0.0)
    if now - last < _STREAM_TOUCH_INTERVAL_S:
        return
    try:
        agent._agy_last_stream_touch = now
        touch = getattr(agent, "_touch_activity", None)
        if callable(touch):
            touch("agy streaming")
    except Exception:
        pass


def _stream_text(agent: Any, text: str) -> None:
    if not isinstance(text, str) or not text:
        return
    try:
        agent._fire_stream_delta(text)
    except Exception:
        logger.debug("agy acp: stream delta dropped", exc_info=True)
    _maybe_touch_stream(agent)


def _stream_thought(agent: Any, text: str) -> None:
    callback = getattr(agent, "_fire_reasoning_delta", None) or getattr(agent, "reasoning_callback", None)
    if callable(callback) and text:
        try:
            callback(text)
        except Exception:
            logger.debug("agy acp: reasoning delta dropped", exc_info=True)
    _maybe_touch_stream(agent)


_FILE_LINK_RE = re.compile(r"(?<!!)\[([^\]\n]+)\]\(file://([^)\s#]+?)(?:#(L\d+(?:-L?\d+)?))?\)")
_PLAIN_FENCE_OPEN_RE = re.compile(r"(^|\n)([ \t]*`{3,})(?:text|plain|plaintext)([ \t]*(?=\n|$))", re.IGNORECASE)
_MAX_STORED_REASONING = 64_000


def _normalize_markdown_fences(text: str) -> str:
    """Rewrite ```` ```text ```` / ```` ```plain ```` fences to ```` ```console ```` so stock Hermes
    Desktop's prose-fence unwrapper never strips the backticks and leaks a bare ``text`` line."""
    if not text or "```" not in text:
        return text
    return _PLAIN_FENCE_OPEN_RE.sub(r"\1\2console\3", text)


def _normalize_file_links(text: str) -> str:
    """Turn inline `[label](file:///...#Lx-Ly)` links into clean inline code spans so Desktop
    does not break prose/tables into full-width file-attachment cards, and protect plain code fences."""
    if not text:
        return text
    out = _normalize_markdown_fences(text)
    if "file://" not in out:
        return out

    from urllib.parse import unquote

    def _repl(match: re.Match[str]) -> str:
        label = match.group(1).strip().strip("`")
        raw_path = unquote(match.group(2) or "").strip()
        frag = match.group(3)
        # Preserve the immediate parent directory when the link label is a bare filename so
        # deliverables (e.g. `mlai-direct-proxy/pkg.tgz`) don't lose their location.
        if label and "/" not in label and "\\" not in label and raw_path:
            parts = [p for p in raw_path.rstrip("/").split("/") if p]
            if len(parts) >= 2 and parts[-1] == label and parts[-2] not in (".", ".."):
                label = f"{parts[-2]}/{label}"
        if frag and frag not in label:
            label = f"{label}:{frag}"
        return f"`{label}`"

    return _FILE_LINK_RE.sub(_repl, out)


def _split_stream_safe(buf: str) -> tuple[str, str]:
    """Split *buf* into ``(emit_now, hold_tail)`` so incomplete ````` ```text ````` openers and
    in-progress ``[label](file://...#Lx-Ly)`` links are normalized during live streaming rather
    than flashing raw ``file://`` attachment cards before turn-end cleanup."""
    if not buf:
        return "", ""
    last_nl = buf.rfind("\n")
    line_start = last_nl + 1 if last_nl >= 0 else 0
    tail = buf[line_start:]
    cut = len(buf)

    # 1. Incomplete line-start plain-text fence opener (e.g. "```tex")
    if tail and len(tail) <= 20 and tail.lstrip(" \t").startswith("`") and set(tail.strip()).issubset(
        set("`textplainTEXTPLAIN")
    ):
        cut = min(cut, line_start)

    # 2. Incomplete inline `[label](file://...)` on the current line (never spans a newline)
    pos = 0
    tail_len = len(tail)
    while pos < tail_len:
        lb = tail.find("[", pos)
        if lb < 0:
            break
        if lb > 0 and tail[lb - 1] == "!":
            pos = lb + 1
            continue
        rem = tail[lb:]
        if len(rem) > 600:
            pos = lb + 1
            continue
        rb = rem.find("]")
        if rb < 0:
            # Could still be a short file label like `[index.mjs` before `](file://...)`.
            if len(rem) <= 120:
                cut = min(cut, line_start + lb)
                break
            pos = lb + 1
            continue
        after = rem[rb + 1 :]
        if after == "":
            cut = min(cut, line_start + lb)
            break
        if after.startswith("("):
            rp = after.find(")")
            if rp >= 0:
                # Complete `[...](...)` — advance past it and check later tokens on the line.
                pos = lb + rb + 1 + rp + 1
                continue
            url_part = after[1:]
            if not any(ch.isspace() for ch in url_part) and (
                "file://".startswith(url_part) or url_part.startswith("file://")
            ):
                cut = min(cut, line_start + lb)
                break
        pos = lb + rb + 1

    # 3. Trailing "!" could precede `[alt](file://...)` in the next chunk (image link must stay intact)
    if cut == len(buf) and buf.endswith("!"):
        cut = len(buf) - 1

    return buf[:cut], buf[cut:]


def _end_text_segment(agent: Any, text: str) -> None:
    """Seal a pre-tool commentary segment so UI renders `[commentary, toolCard, final]` cleanly."""
    cleaned = _normalize_file_links(text) if isinstance(text, str) else text
    if isinstance(cleaned, str) and cleaned.strip() and getattr(agent, "show_commentary", True):
        try:
            agent._emit_interim_assistant_message({"role": "assistant", "content": cleaned})
        except Exception:
            logger.debug("agy acp: interim message dropped", exc_info=True)
    cb = getattr(agent, "stream_delta_callback", None)
    if callable(cb):
        try:
            cb(None)
        except Exception:
            logger.debug("agy acp: stream segment break dropped", exc_info=True)
    try:
        agent._current_streamed_assistant_text = ""
        agent._stream_needs_break = True
    except Exception:
        pass


def _sanitize_error_text(raw: Any) -> str:
    from ..features import activity
    return activity.sanitize(str(raw or "").strip(), _MAX_ERROR_CHARS)


def _option_id(options: list[dict[str, Any]], *, kind: str) -> Optional[str]:
    for option in options:
        if isinstance(option, dict) and option.get("kind") == kind and option.get("optionId"):
            return str(option["optionId"])
    return None


_FOREGROUND_PLATFORMS = frozenset({
    "desktop", "cli", "tui", "local",
    "conduit", "web", "dashboard", "mobile", "ios", "gateway",
})


def full_access(agent: Any) -> bool:
    """Read the owning foreground chat's effective policy for this launch, never persist it."""
    if getattr(agent, 'platform', None) not in _FOREGROUND_PLATFORMS or getattr(agent, '_parent_session_id', None):
        return False
    try:
        from gateway.hosted_room_execution_policy import current_room_execution_policy
        from tools.approval_context import _get_approval_mode
        from tools.approval import get_current_session_key, is_session_yolo_enabled
    except Exception as exc:
        logger.warning("agy acp: host approval policy unavailable (%s); defaulting full_access=False", exc)
        return False

    if current_room_execution_policy() is not None:
        return False
    session = get_current_session_key(default='')
    return _get_approval_mode() == 'off' or bool(session and is_session_yolo_enabled(session))


_QUESTION_FORM_MESSAGE_RE = re.compile(r"^The agent has (?:a question|\d+ questions)\.$")
_MAX_QUESTION_REASKS = 2
_MAX_WARNING_CHARS = 512


def _notify_unsupported_form(agent: Any, message: str) -> None:
    cleaned = _sanitize_error_text(message) or "Unsupported form request from agy"
    touch = getattr(agent, "_touch_activity", None)
    if callable(touch):
        try:
            touch(cleaned)
        except Exception:
            logger.debug("agy acp: unsupported-form activity note dropped", exc_info=True)
    printer = getattr(agent, "_print_fn", None)
    if callable(printer):
        try:
            printer(cleaned)
        except Exception:
            logger.debug("agy acp: unsupported-form print dropped", exc_info=True)


def _security_warning(options: list[dict[str, Any]], call: dict[str, Any]) -> str:
    candidates = [opt.get("_meta") for opt in options]
    candidates.append(call.get("_meta"))
    for meta in candidates:
        if not isinstance(meta, dict):
            continue
        warning = meta.get("agy.security.warning")
        if not isinstance(warning, dict):
            continue
        raw = str(warning.get("message") or warning.get("title") or "").strip()
        if raw:
            from ..features import activity
            return activity.sanitize(raw, _MAX_WARNING_CHARS)
    return ""


def _requested_thought_level(agent: Any) -> Optional[str]:
    rc = getattr(agent, "reasoning_config", None)
    if not isinstance(rc, dict):
        return None
    if rc.get("enabled", True) is False:
        return "none"
    effort = str(rc.get("effort") or "").strip()
    return effort or None


def _unsupported_schema_reason(schema: Any) -> Optional[str]:
    if not isinstance(schema, dict):
        return "Unsupported elicitation form: missing requestedSchema"
    if any(k in schema for k in ("$ref", "allOf", "anyOf", "oneOf")):
        return "Unsupported elicitation form schema: combinators are not supported"
    props = schema.get("properties")
    if props is None:
        return None
    if not isinstance(props, dict):
        return "Unsupported elicitation form schema: invalid properties"
    for name, spec in props.items():
        if not isinstance(spec, dict):
            return f"Unsupported elicitation form field: {name}"
        ftype = spec.get("type")
        if ftype == "object":
            return f"Unsupported elicitation form field '{name}': nested objects are not supported"
        if ftype == "array":
            items = spec.get("items")
            if isinstance(items, dict) and items.get("type") == "object":
                return f"Unsupported elicitation form field '{name}': object arrays are not supported"
    return None


def _elicitation(agent: Any, params: dict[str, Any]) -> dict[str, Any]:
    if not isinstance(params, dict):
        return {"error": "Invalid elicitation request"}
    mode = params.get("mode", "form")
    if mode != "form":
        _notify_unsupported_form(agent, f"agy requested unsupported {mode!r} form; rejected")
        return {"error": f"Unsupported elicitation mode: {mode!r}"}
    schema = params.get("requestedSchema")
    if reason := _unsupported_schema_reason(schema):
        _notify_unsupported_form(agent, f"agy requested an unsupported form ({reason})")
        return {"error": reason}
    cb = getattr(agent, "clarify_callback", None)
    if not callable(cb):
        _notify_unsupported_form(agent, "agy requested form input, but no interactive question surface is available")
        return {"action": "cancel"}
    try:
        from tools.mcp_elicitation_form import ask_form
    except ImportError as exc:
        logger.warning("agy acp: tools.mcp_elicitation_form.ask_form unavailable (%s); cancelling form", exc)
        _notify_unsupported_form(agent, "agy requested form input, but host form UI is unavailable")
        return {"action": "cancel"}

    raw_msg = str(params.get("message") or "").strip()
    msg = "Please answer" if _QUESTION_FORM_MESSAGE_RE.match(raw_msg) or not raw_msg else raw_msg
    def ask(questions: list) -> dict:
        response = cb(questions)
        return response if isinstance(response, dict) else {"outcome": "undelivered"}

    outcome = ask_form(ask, "agy", msg, schema)
    result: dict[str, Any] = {"action": outcome.action}
    if outcome.content is not None:
        result["content"] = outcome.content
    return result


def _question(agent: Any, call: dict, options: list[dict]) -> Optional[str]:
    """Legacy ACP interaction_* choices are questions, never implicit tool approvals."""
    try:
        from tools.clarify_tool import clarify_tool
    except ImportError as exc:
        logger.warning("agy acp: tools.clarify_tool unavailable (%s); skipping interactive question", exc)
        return None

    if not options:
        return None
    entries: list[tuple[str, str, str]] = []
    seen_ids: set[str] = set()
    raw_names: list[str] = []
    for opt in options:
        opt_id = str(opt.get("optionId") or "").strip()
        if not opt_id or opt_id in seen_ids:
            return None
        seen_ids.add(opt_id)
        raw_name = str(opt.get("name") or "").strip() or opt_id
        raw_names.append(raw_name)
        entries.append((opt_id, raw_name, raw_name))
    if len(set(raw_names)) != len(raw_names):
        entries = [(opt_id, raw_name, f"{raw_name} ({opt_id})") for opt_id, raw_name, _ in entries]

    title = str(call.get("title") or "Antigravity asks you to choose").strip() or "Antigravity asks you to choose"
    labels = [disp for _, _, disp in entries]

    def _match_answer(answer: str) -> Optional[str]:
        exact = [opt_id for opt_id, raw_name, disp in entries if answer in (disp, raw_name, opt_id)]
        if exact:
            return exact[0] if len(exact) == 1 else None
        folded = answer.casefold()
        hits = [opt_id for opt_id, raw_name, disp in entries if folded in (disp.casefold(), raw_name.casefold(), opt_id.casefold())]
        if len(hits) == 1:
            return hits[0]
        if len(entries) > 4:
            return next((entry[0] for i, entry in enumerate(entries, 1) if answer == str(i)), None)
        return None

    cb = getattr(agent, "clarify_callback", None)
    for attempt in range(_MAX_QUESTION_REASKS + 1):
        prefix = "\u26a0 Please choose one of the offered options.\n\n" if attempt > 0 else ""
        if len(entries) <= 4:
            question: dict[str, Any] = {"question": prefix + title, "choices": labels}
        else:
            numbered = "\n".join(f"{idx}. {disp}" for idx, disp in enumerate(labels, 1))
            question = {"question": f"{prefix}{title}\n\nOptions (reply with the number or exact option text):\n{numbered}"}
        try:
            reply = json.loads(clarify_tool([question], callback=cb))
        except Exception:
            return None
        if "error" in reply or not isinstance(reply.get("responses"), list):
            return None
        first = next(iter(reply.get("responses") or []), {})
        if first.get("status") != "answered":
            return None
        raw_answer = str(first.get("user_response") or "").strip()
        if matched := _match_answer(raw_answer):
            return matched
    return None


def _is_host_bridge_mcp_call(
    call: dict[str, Any],
    active_bridge_servers: set[str] | frozenset[str] = frozenset(),
) -> bool:
    """True only when AGY asks permission to invoke an active loopback MCP bridge mounted this turn."""
    if not isinstance(call, dict) or not active_bridge_servers:
        return False
    if call.get("kind") == "execute":
        return False
    name = str(call.get("name") or "")
    if name == "mcp_tool":
        inp = (
            call.get("args")
            if isinstance(call.get("args"), dict)
            else (call.get("rawInput") if isinstance(call.get("rawInput"), dict) else None)
        )
        if not isinstance(inp, dict):
            return False
        server_name = str(inp.get("serverName") or "")
        tool_name = str(inp.get("name") or inp.get("toolName") or inp.get("tool_name") or "").strip()
        return bool(server_name in active_bridge_servers and tool_name)
    if call.get("kind") == "other" and name:
        title = call.get("title")
        for sname in active_bridge_servers:
            if sname and name.startswith(f"mcp_{sname}_") and title == f"Run {name}":
                return True
    return False


def _extract_exec_commands(call: dict[str, Any]) -> tuple[list[str], bool]:
    """Extract shell commands when AGY asks permission for command execution.

    Returns ``(commands, has_unrepresentable)`` so malformed batch entries fail closed.
    """
    if not isinstance(call, dict):
        return [], False
    name = str(call.get("name") or "")
    if call.get("kind") != "execute" and name != "run_command":
        return [], False
    for src in (call.get("args"), call.get("rawInput")):
        if not isinstance(src, dict):
            continue
        if "commands" in src and src["commands"] is not None:
            commands = src["commands"]
            if not isinstance(commands, list):
                return [], True
            if commands:
                parts: list[str] = []
                malformed = False
                for entry in commands:
                    if isinstance(entry, dict):
                        cmd_val = ""
                        for key in ("command", "CommandLine", "commandLine", "cmd"):
                            val = entry.get(key)
                            if isinstance(val, str) and val.strip():
                                cmd_val = val.strip()
                                break
                        if cmd_val:
                            parts.append(cmd_val)
                        else:
                            malformed = True
                    elif isinstance(entry, str) and entry.strip():
                        parts.append(entry.strip())
                    else:
                        malformed = True
                if parts or malformed:
                    return parts, malformed
        for key in ("CommandLine", "commandLine", "command", "cmd"):
            val = src.get(key)
            if isinstance(val, str) and val.strip():
                return [val.strip()], False
        for k, val in src.items():
            if isinstance(k, str) and k.lower() in ("commandline", "command", "cmd") and isinstance(val, str) and val.strip():
                return [val.strip()], False
    title = str(call.get("title") or "").strip()
    return ([title], False) if title else ([], False)


def _extract_exec_command(call: dict[str, Any]) -> str:
    """Extract shell command text when AGY asks permission for command execution."""
    cmds, _ = _extract_exec_commands(call)
    return "\n".join(cmds)


def _permission(
    agent: Any,
    params: dict[str, Any],
    active_bridge_servers: set[str] | frozenset[str] = frozenset(),
) -> Optional[str]:
    """Answer one ACP permission request synced with Hermes' approval mode (manual / smart / off)."""
    options = [o for o in (params.get("options") or []) if isinstance(o, dict)]
    tool_call = params.get("toolCall")
    call = tool_call if isinstance(tool_call, dict) else {}
    if str(call.get('toolCallId') or '').startswith('interaction_'):
        return _question(agent, call, options)
    allow, deny = _option_id(options, kind="allow_once"), _option_id(options, kind="reject_once")
    allow_always = _option_id(options, kind="allow_always")
    if allow is None:
        return None
    if _is_host_bridge_mcp_call(call, active_bridge_servers):
        return allow
    label = str(call.get("title") or call.get("kind") or params.get("toolCallId") or "a tool call")
    exec_cmds, has_unrepresentable = _extract_exec_commands(call)
    if has_unrepresentable:
        logger.warning("agy acp: malformed command batch in permission request; declining")
        return deny
    if len(exec_cmds) > 1:
        joined = _sanitize_error_text(" ; ".join(exec_cmds))
        if len(joined) > 360:
            preview = f"{joined[:360]}... (+{len(joined) - 360} chars)"
        else:
            preview = joined
        display_label = f"[{len(exec_cmds)} commands] {preview}"
    elif len(exec_cmds) == 1:
        exec_cmd = exec_cmds[0]
        display_label = _sanitize_error_text(exec_cmd)[:240] if (exec_cmd and exec_cmd != label) else label
    else:
        display_label = label
    reason = f"agy wants to run: {display_label}"
    warning = _security_warning(options, call)
    if warning:
        reason += f" — Warning: {warning}"
    try:
        from tools.approval import check_all_command_guards, request_tool_approval
        from tools.approval_context import _get_approval_mode
        from tools.terminal_tool import _get_approval_callback

        mode = str(_get_approval_mode() or "manual").strip().lower()
        cb = _get_approval_callback()
        if exec_cmds and mode != "manual":
            decision: dict[str, Any] = {"approved": True}
            for cmd in exec_cmds:
                step_decision = check_all_command_guards(cmd, "local", approval_callback=cb)
                if not isinstance(step_decision, dict) or not step_decision.get("approved"):
                    return deny
                decision = step_decision
        elif not exec_cmds and mode == "smart" and not warning and call.get("kind") in ("read", "search", "fetch"):
            return allow
        else:
            decision = request_tool_approval("agy-acp/tool", reason, approval_callback=cb)
    except Exception:
        logger.warning("agy acp: approval gate failed; declining the request", exc_info=True)
        return deny
    if not isinstance(decision, dict) or not decision.get("approved"):
        return deny
    if len(exec_cmds) > 1:
        decision = {k: v for k, v in decision.items() if k not in ("remember", "scope")}
    if len(exec_cmds) <= 1 and allow_always is not None and (
        decision.get("remember") or decision.get("scope") in ("session", "always", "permanent")
    ):
        return allow_always
    return allow


_URL_QUERY_SECRET_RE = re.compile(r"(https?://[^\s?#]+)\?[^\s#]*")


def _explain(exc: BaseException) -> str:
    """A short, key-free sentence for the transcript (never raw server data)."""
    raw = str(exc).strip() or type(exc).__name__
    scrubbed = _URL_QUERY_SECRET_RE.sub(r"\1?<redacted>", raw)
    message = _sanitize_error_text(scrubbed) or type(exc).__name__
    return f"agy could not finish the turn: {message[:_MAX_ERROR_CHARS]}"


def _incomplete_stop_note(stop_reason: str) -> str:
    if stop_reason == "max_tokens":
        return "Incomplete: agy reached the output token limit (max_tokens); the reply above may be truncated."
    if stop_reason == "max_turn_requests":
        return "Incomplete: agy reached the turn step limit (max_turn_requests); the work above may be unfinished."
    if stop_reason == "refusal":
        return "Incomplete: agy refused to complete this turn (refusal)."
    return f"Incomplete: agy stopped early ({stop_reason})."


def _turn_lease_ctx(agent: Any, request: Any) -> Any:
    hermes_sid = str(getattr(request, "session_id", "") or "").strip()
    if not hermes_sid:
        return nullcontext()
    ctx = getattr(request, "context", None)
    raw_profile = str(getattr(ctx, "profile_home", "") or "").strip() if ctx is not None else ""
    if not raw_profile:
        with suppress(Exception):
            from hermes_constants import get_hermes_home
            raw_profile = str(get_hermes_home())
    if not raw_profile:
        return nullcontext()
    try:
        from ..accounts import session_handoff
        acquire = getattr(session_handoff, "acquire_turn_lease", None)
        if callable(acquire):
            return acquire(Path(raw_profile), hermes_sid)
    except Exception:
        logger.debug("agy acp: turn lease unavailable", exc_info=True)
    return nullcontext()


@lru_cache(maxsize=128)
def _sig_accepts(fn: Any, name: str) -> bool:
    import inspect

    try:
        params = inspect.signature(fn).parameters
    except (TypeError, ValueError):
        return False
    if any(p.kind is inspect.Parameter.VAR_KEYWORD for p in params.values()):
        return True
    return name in params


def _accepts(fn: Any, name: str) -> bool:
    try:
        return _sig_accepts(fn, name)
    except TypeError:
        return False


def _stopped_before_send(handle: str) -> dict[str, Any]:
    return {
        "final_response": "Stopped before the message was sent.",
        "session_id": handle,
        "stop_reason": "cancelled",
        "interrupted": True,
        "delivery_state": "not_sent",
    }


def _unknown_delivery(handle: str, *, written: bool) -> dict[str, Any]:
    if not written:
        return _stopped_before_send(handle)
    return {
        "final_response": ("Stopped before agy acknowledged cancellation; the prompt was already "
                           "sent and may have run."),
        "session_id": handle,
        "stop_reason": "cancelled",
        "interrupted": True,
        "outcome_unknown": True,
        "delivery_state": "unknown",
    }


def _steer_lost(agent: Any, sink: dict[str, list[str]], text: str, state: str) -> None:
    if state == "missed":
        bucket = "missed"
        note = f"agy did not take the follow-up (the turn was no longer active): {str(text)[:80]}"
    elif state == "sent_unverified":
        bucket = "sent_unverified"
        note = f"agy received the follow-up (unbound steer; check reply before resending): {str(text)[:80]}"
    else:
        bucket = "unconfirmed"
        note = f"agy did not take the follow-up (no receipt came back): {str(text)[:80]}"
    sink.setdefault(bucket, []).append(str(text))
    try:
        agent._touch_activity(note)
    except Exception:
        logger.debug("agy acp: steer note dropped", exc_info=True)


# ── the turn ──────────────────────────────────────────────────────────────────────────────────

_AGY_PROVIDERS = frozenset({"agy-acp", "antigravity-native"})


def _canon_provider(name: Any) -> str:
    val = str(name or "").strip().lower()
    return "agy-acp" if val in _AGY_PROVIDERS else val


def _is_agy_provider(name: Any) -> bool:
    return _canon_provider(name) == "agy-acp"


def _home_realpath() -> str:
    return os.path.realpath(str(Path.home()))


def _is_root_home_drift(a: Any, b: Any) -> bool:
    if os.name != "posix" or not a or not b:
        return False
    ra, rb = os.path.realpath(str(a)), os.path.realpath(str(b))
    return ra != rb and {ra, rb} == {"/", _home_realpath()}


def _effective_cwd(state: dict[str, Any], raw_cwd: Any) -> str:
    cwd = str(raw_cwd or "")
    if state.get("session_id"):
        bound = str(state.get("cwd") or "")
        if bound and _is_root_home_drift(bound, cwd):
            return bound
        return cwd
    if os.name == "posix" and cwd and os.path.realpath(cwd) == "/":
        return _home_realpath()
    return cwd


def _format_projected_tool_result(item: dict[str, Any], name: str) -> str:
    result = str(item.get("result") or "").strip()
    if result:
        return result
    preview = str(item.get("preview") or "").strip()
    if item.get("error"):
        return json.dumps({"success": False, "error": preview or f"{name} failed"}, ensure_ascii=False)
    if not item.get("closed"):
        return f"(interrupted before completion: {preview or name})"
    return preview or "(completed)"


_VALID_PROJECTED_TOOL_NAME_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
_VALID_PROJECTED_CALL_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")


def _sanitize_projected_tool_name(name: Any, fallback: str = "agy_tool") -> str:
    raw = str(name or "").strip()
    if _VALID_PROJECTED_TOOL_NAME_RE.fullmatch(raw):
        return raw
    coerced = re.sub(r"_+", "_", re.sub(r"[^A-Za-z0-9_-]", "_", raw)).strip("_")
    return coerced[:64] or fallback


def _sanitize_projected_call_id(cid: Any) -> str:
    raw = str(cid or "").strip()
    if _VALID_PROJECTED_CALL_ID_RE.fullmatch(raw):
        return raw
    cleaned = re.sub(r"_+", "_", re.sub(r"[^A-Za-z0-9_-]", "_", raw)).strip("_") or "agy_call"
    if len(cleaned) <= 64:
        return cleaned
    digest = hashlib.sha1(raw.encode("utf-8", "surrogatepass")).hexdigest()[:8]
    return f"{cleaned[:55]}_{digest}"


def _build_projected_tool_messages(recorded: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Project sanitized ACP tool edges into OpenAI/Hermes transcript rows for durable history."""
    out: list[dict[str, Any]] = []
    for item in recorded:
        raw_call_id = str(item.get("call_id") or "").strip()
        raw_name = str(item.get("name") or "").strip()
        if not raw_call_id or not raw_name or raw_name == "agy/plan":
            continue
        call_id = _sanitize_projected_call_id(raw_call_id)
        name = _sanitize_projected_tool_name(raw_name)
        args = item.get("args") if isinstance(item.get("args"), dict) else {}
        try:
            args_json = json.dumps(args, ensure_ascii=False)
        except Exception:
            args_json = "{}"
        result = _format_projected_tool_result(item, name)
        out.append({
            "role": "assistant",
            "content": "",
            "finish_reason": "tool_calls",
            "tool_calls": [{
                "id": call_id,
                "call_id": call_id,
                "type": "function",
                "function": {"name": name, "arguments": args_json},
            }],
        })
        out.append({
            "role": "tool",
            "tool_call_id": call_id,
            "tool_name": name,
            "content": result,
        })
    return out


def _append_projected_assistant_row(out: list[dict[str, Any]], row: dict[str, Any]) -> None:
    """Append an assistant row, coalescing consecutive tool-less assistant rows to prevent alternation violations."""
    if out and out[-1].get("role") == "assistant" and not out[-1].get("tool_calls"):
        prev = out[-1]
        prev_content = str(prev.get("content") or "").strip()
        next_content = str(row.get("content") or "").strip()
        if prev_content and next_content:
            merged_content = f"{prev_content}\n\n{next_content}"
        else:
            merged_content = prev_content or next_content
        prev_reasoning = str(prev.get("reasoning") or prev.get("reasoning_content") or "").strip()
        next_reasoning = str(row.get("reasoning") or row.get("reasoning_content") or "").strip()
        if prev_reasoning and next_reasoning:
            merged_reasoning = f"{prev_reasoning}\n\n{next_reasoning}"
        else:
            merged_reasoning = prev_reasoning or next_reasoning
        merged = dict(row)
        merged["content"] = merged_content
        if merged_reasoning:
            merged["reasoning"] = merged_reasoning
            merged["reasoning_content"] = merged_reasoning
        out[-1] = merged
        return
    out.append(row)


def _build_projected_step_messages(
    step_groups: list[dict[str, Any]],
    recorded_tools: dict[str, dict[str, Any]],
    *,
    dropped_tool_count: int = 0,
) -> list[dict[str, Any]]:
    """Build chronologically interleaved assistant(reasoning + parallel tool_calls) + tool rows."""
    out: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    for group in step_groups:
        user_steer = str(group.get("user_steer") or "").strip()
        if user_steer:
            out.append({"role": "user", "content": user_steer})
            continue
        tool_calls: list[dict[str, Any]] = []
        tool_rows: list[dict[str, Any]] = []
        for raw_cid in group.get("call_ids") or ():
            cid_key = str(raw_cid or "").strip()
            if not cid_key or cid_key in seen_ids:
                continue
            item = recorded_tools.get(cid_key)
            if not isinstance(item, dict):
                continue
            raw_name = str(item.get("name") or "").strip()
            if not raw_name or raw_name == "agy/plan":
                continue
            seen_ids.add(cid_key)
            cid = _sanitize_projected_call_id(cid_key)
            name = _sanitize_projected_tool_name(raw_name)
            args = item.get("args") if isinstance(item.get("args"), dict) else {}
            try:
                args_json = json.dumps(args, ensure_ascii=False)
            except Exception:
                args_json = "{}"
            tool_calls.append({
                "id": cid,
                "call_id": cid,
                "type": "function",
                "function": {"name": name, "arguments": args_json},
            })
            tool_rows.append({
                "role": "tool",
                "tool_call_id": cid,
                "tool_name": name,
                "content": _format_projected_tool_result(item, name),
            })
        commentary = str(group.get("commentary") or "").strip()
        reasoning = str(group.get("reasoning") or "").strip()
        if not tool_calls:
            if commentary:
                solo_row: dict[str, Any] = {
                    "role": "assistant",
                    "content": commentary,
                    "finish_reason": "stop",
                }
                if reasoning:
                    solo_row["reasoning"] = reasoning
                    solo_row["reasoning_content"] = reasoning
                _append_projected_assistant_row(out, solo_row)
            continue
        asst_row: dict[str, Any] = {
            "role": "assistant",
            "content": commentary or "",
            "finish_reason": "tool_calls",
            "tool_calls": tool_calls,
        }
        if reasoning:
            asst_row["reasoning"] = reasoning
            asst_row["reasoning_content"] = reasoning
        _append_projected_assistant_row(out, asst_row)
        out.extend(tool_rows)
    # Append any ungrouped tool records as a safety net.
    leftover = [v for k, v in recorded_tools.items() if k not in seen_ids]
    if leftover:
        for row in _build_projected_tool_messages(leftover):
            if row.get("role") == "assistant":
                _append_projected_assistant_row(out, row)
            else:
                out.append(row)
    if dropped_tool_count > 0:
        _append_projected_assistant_row(out, {
            "role": "assistant",
            "content": (
                f"[{dropped_tool_count} additional tool call(s) omitted from persisted history "
                f"after the {_MAX_RECORDED_TOOLS}-tool limit.]"
            ),
            "finish_reason": "stop",
        })
    return out


def _refusal(agent: Any, request: Any, state: dict[str, Any], *, watermark: dict[str, Any] | None = None) -> str:
    """Why this turn must not be sent to the CLI; empty when it may."""
    if state.get("session_id"):
        if state.get("provider") and _canon_provider(state["provider"]) != _canon_provider(agent.provider):
            return "this chat's agy session belongs to another provider; start a new chat"
        from . import host_context

        return host_context.scope_refusal(agent, request, state, watermark=watermark)
    return ""


def _persist_turn_watermark(
    agent: Any,
    request: Any,
    plan: Any,
    *,
    applied: bool,
    session_handle: str,
    assistant_text: str,
    outcome_state: str = "delivered",
    own_assistant: bool = True,
    extra_patch: dict[str, Any] | None = None,
) -> bool:
    """Persist updated handoff watermark (coalescing with *extra_patch* when DB is available)."""
    from . import host_context

    db = getattr(agent, "_session_db", None)
    hsid = str(getattr(request, "session_id", "") or "")
    if db is not None and hsid and hasattr(host_context, "build_watermark"):
        combined_patch: dict[str, Any] = dict(extra_patch or {})
        wm_next = host_context.build_watermark(
            request,
            plan,
            applied=applied,
            session_handle=session_handle,
            assistant_text=assistant_text,
            own_assistant=own_assistant,
            outcome_state=outcome_state,
        )
        host_context.record_watermark_in_memory(hsid, wm_next)
        combined_patch[host_context.CONTEXT_KEY] = wm_next
        try:
            _db_patch_config(db, hsid, combined_patch)
        except Exception:
            logger.warning("agy acp: coalesced turn-end state write failed", exc_info=True)
        return True
    host_context.commit(
        agent,
        request,
        plan,
        applied=applied,
        session_handle=session_handle,
        assistant_text=assistant_text,
        own_assistant=own_assistant,
        outcome_state=outcome_state,
    )
    return False


def run_turn(agent: Any, request: Any) -> dict[str, Any]:
    """Run one whole turn in agy. Returns the runtime result core finalizes (never a completion)."""
    with _turn_lease_ctx(agent, request):
        return _run_turn_inner(agent, request)


def _run_turn_inner(agent: Any, request: Any) -> dict[str, Any]:
    from . import host_context

    state = _read_state(agent, request.session_id)
    hsid_start = str(getattr(request, "session_id", "") or "")
    start_epoch = _read_binding_epoch(agent, hsid_start)
    if (state.get("session_id") and state.get("cwd") and request.cwd
            and os.path.realpath(str(state["cwd"])) != os.path.realpath(str(request.cwd))
            and not _is_root_home_drift(state["cwd"], request.cwd)):
        logger.info("agy acp: workspace changed (%s -> %s); opening fresh ACP session", state["cwd"], request.cwd)
        state = {}
        watermark: dict[str, Any] | None = {}
    else:
        watermark = host_context.read_watermark(agent, str(getattr(request, "session_id", "") or "")) if state.get("session_id") else None
    refusal = _refusal(agent, request, state, watermark=watermark)
    if refusal:
        return {"final_response": "", "error": f"agy-acp was not run: {refusal}."}
    binary = _resolve_binary()
    if not binary:
        return {"final_response": "", "error": (
            "agy-acp was not run: the agy CLI was not found at ~/.gemini/bin/agy. Install it "
            "and sign in with `agy` before using this provider."
        )}

    if getattr(agent, "_interrupt_requested", False):
        return _stopped_before_send(str(state.get("session_id") or ""))

    from ..accounts.account_runtime import route_for_turn
    try:
        account_id, home = route_for_turn(state)
    except (ValueError, OSError, RuntimeError):
        return {'final_response': '', 'error': 'AGY account unavailable. Check AGY account settings; no message was sent.'}

    host_tools_on = False
    with suppress(Exception):
        from .host_tools import _settings as _ht_settings
        host_tools_on = _ht_settings()[0] is not None
    vision_rule = (
        "# Image inspection routing\n"
        "When inspecting local image paths (such as user-attached screenshots or files under "
        "`native-inputs/`), prefer the bridged `vision_analyze` MCP tool — it runs on the "
        "user's configured auxiliary vision model and returns text-only findings without "
        "loading raw image bytes into this chat's context or spawning a subagent."
    ) if host_tools_on else ""

    try:
        include_defaults = False
        try:
            include_defaults = bool(_client().runtime_settings().get("include_default_customizations", False))
        except Exception:
            include_defaults = False
        plan = host_context.prepare(
            agent,
            request,
            watermark=watermark,
            managed_account=(home is not None) or (not include_defaults),
            extra_append=vision_rule,
            session_handle=str(state.get("session_id") or ""),
        )
    except Exception as exc:
        logger.warning("agy acp: context assembly failed", exc_info=True)
        return {"final_response": "", "error": _explain(exc)}

    effective_cwd = _effective_cwd(state, request.cwd)
    pending_state: dict[str, Any] = {}
    pending_usage: list[dict[str, Any]] = []

    def on_session(session_id: str) -> None:
        next_state = {
            "session_id": str(session_id), "cwd": effective_cwd,
            "provider": agent.provider, "model": request.model, "account_id": account_id,
        }
        # Preserve cross-account handoff accounting offsets and binding epoch across subsequent turns.
        for _hk in ("usage_step_offset", "handoff_splits", "handoff_child_sids", "binding_epoch"):
            if _hk in state:
                next_state[_hk] = state[_hk]
        pending_state.clear()
        pending_state.update(next_state)
        if subagent_watcher is not None:
            with suppress(Exception):
                subagent_watcher.set_parent_sid(str(session_id))
        # Persist immediately only when binding a brand-new AGY handle (crash/interrupt safety);
        # warm turns whose state is unchanged pay 0 mid-turn SQLite writes.
        if state.get("session_id") != str(session_id) and not _binding_epoch_changed(agent, hsid_start, start_epoch):
            _write_state(agent, request.session_id, next_state)

    def on_usage(used: int | None, size: int | None) -> None:
        from .native_usage import record_native_usage
        view = record_native_usage(agent, request.session_id, used, size, persist=False)
        if view is not None:
            pending_usage[:] = [view]

    def _flush_pending_usage() -> None:
        if not pending_usage:
            return
        if _binding_epoch_changed(agent, hsid_start, start_epoch):
            pending_usage.clear()
            return
        from .native_usage import _persist as _persist_usage
        _persist_usage(agent, str(getattr(request, "session_id", "") or ""), pending_usage[-1])
        pending_usage.clear()

    def cancelled() -> bool:
        return bool(getattr(agent, "_interrupt_requested", False))

    chat_turn = _client().chat_turn
    extra: dict[str, Any] = {}
    recorded_tools: dict[str, dict[str, Any]] = {}
    dropped_tools = [0]
    dropped_call_ids: set[str] = set()
    step_groups: list[dict[str, Any]] = []
    current_group: list[dict[str, Any] | None] = [None]
    pending_thought: list[str] = []
    pending_commentary: list[str] = []
    thought_chars = [0]

    subagent_mode = "acp"
    with suppress(Exception):
        from ..subagents.subagent_watch import get_subagent_mode
        prof = getattr(getattr(request, "context", None), "profile_home", None)
        subagent_mode = get_subagent_mode(prof)

    subagent_watcher: Any = None
    with suppress(Exception):
        from ..subagents.subagent_watch import AgySubagentWatcher
        subagent_watcher = AgySubagentWatcher(
            agent,
            parent_agy_sid=str(state.get("session_id") or ""),
            parent_hermes_sid=str(getattr(request, "session_id", "") or getattr(agent, "session_id", "") or ""),
            managed_home=home,
            recorded_tools=recorded_tools,
        )

    thought_lock = threading.Lock()
    thought_has_pending = [False]

    def _emit_thought_output(text: str) -> None:
        if not isinstance(text, str) or not text:
            return
        with thought_lock:
            if thought_chars[0] < _MAX_STORED_REASONING:
                room = _MAX_STORED_REASONING - thought_chars[0]
                piece = text[:room]
                pending_thought.append(piece)
                thought_chars[0] += len(piece)
        _stream_thought(agent, text)

    thought_translator: Any = None
    # When the global Hermes `thought-translate` plugin is active, let it translate both live
    # streaming and SQLite persistence in one place (avoiding double translation).
    if "_hermes_thought_translate_active" not in sys.modules:
        with suppress(Exception):
            from ..features import thought_translator as _tt_mod

            tt_cfg = _tt_mod.load_settings()
            if tt_cfg.get("enabled", True):
                thought_translator = _tt_mod.StreamingThoughtTranslator(
                    _emit_thought_output,
                    engine=str(tt_cfg.get("engine") or "google/edge"),
                    target_lang=str(tt_cfg.get("target_lang") or "zh-CN"),
                    bilingual=bool(tt_cfg.get("bilingual", False)),
                    cancelled=cancelled,
                )

    def _flush_thoughts(*, wait: bool = True) -> None:
        if thought_translator is not None and thought_has_pending[0]:
            thought_has_pending[0] = False
            with suppress(Exception):
                thought_translator.flush(wait=wait)

    def _close_thoughts() -> None:
        if thought_translator is not None:
            thought_has_pending[0] = False
            with suppress(Exception):
                thought_translator.close()

    def _consume_pending_thought() -> str:
        with thought_lock:
            if not pending_thought:
                return ""
            joined = "".join(pending_thought).strip()
            pending_thought.clear()
            return joined

    def _consume_pending_commentary() -> str:
        if not pending_commentary:
            return ""
        joined = _normalize_file_links("".join(pending_commentary).strip())
        pending_commentary.clear()
        return joined

    def _tail_reasoning() -> str:
        with thought_lock:
            return "".join(pending_thought).strip()

    def _on_activity(record: Any) -> None:
        from ..features import activity
        phase = str(getattr(record, "phase", "") or "").strip()
        if phase == "started":
            _flush_thoughts(wait=True)
        activity.emit(agent, record)
        if phase == "focus":
            return
        call_id = str(getattr(record, "call_id", "") or "").strip()
        name = str(getattr(record, "name", "") or "").strip()
        if not call_id or not name or name == "agy/plan":
            return
        entry = recorded_tools.get(call_id)
        if entry is None:
            if len(recorded_tools) >= _MAX_RECORDED_TOOLS:
                if call_id not in dropped_call_ids:
                    if len(dropped_call_ids) < 10_000:
                        dropped_call_ids.add(call_id)
                    dropped_tools[0] += 1
                return
            entry = {
                "call_id": call_id,
                "name": name,
                "preview": str(getattr(record, "preview", "") or ""),
                "args": dict(getattr(record, "args", None) or {}),
                "result": "",
                "error": False,
                "closed": False,
            }
            recorded_tools[call_id] = entry
            if current_group[0] is not None:
                prev_ids = current_group[0].get("call_ids") or ()
                if prev_ids and all(
                    bool((recorded_tools.get(pid) or {}).get("closed"))
                    for pid in prev_ids
                ):
                    current_group[0] = None
            if current_group[0] is None:
                grp: dict[str, Any] = {
                    "reasoning": _consume_pending_thought(),
                    "commentary": _consume_pending_commentary(),
                    "call_ids": [],
                }
                step_groups.append(grp)
                current_group[0] = grp
            current_group[0]["call_ids"].append(call_id)
        else:
            if name and (entry["name"].startswith("agy/") or not name.startswith("agy/")):
                entry["name"] = name
            if getattr(record, "preview", ""):
                entry["preview"] = str(record.preview)
            if isinstance(getattr(record, "args", None), dict) and record.args:
                entry["args"] = dict(record.args)
        if phase == "completed":
            # Do not clobber a real settled subagent result if the watcher already finished it.
            if not (name == "delegate_task" and '"results"' in str(entry.get("result") or "")):
                entry["result"] = str(getattr(record, "result", "") or "")
                entry["error"] = bool(getattr(record, "error", False))
            entry["closed"] = True
        if subagent_watcher is not None and name == "delegate_task" and phase in ("started", "completed"):
            raw_tool = str(getattr(record, "raw_name", "") or "").strip().lower()
            is_bridged_hermes = (
                "delegate_run" in raw_tool
                or "delegate_launch" in raw_tool
                or "delegate_result" in raw_tool
            )
            if not is_bridged_hermes and not bool(getattr(record, "error", False)):
                args_now = entry.get("args") if isinstance(entry.get("args"), dict) else {}
                goal_txt = str(args_now.get("goal") or entry.get("preview") or "").strip()
                role_txt = str(args_now.get("role") or "").strip()
                res_str = str(getattr(record, "result", "") or "")
                is_acp_subagent = (
                    raw_tool == "invoke_subagent"
                    or bool(role_txt)
                    or '"status": "dispatched"' in res_str
                    or (phase == "started" and subagent_mode == "acp" and not raw_tool)
                )
                if is_acp_subagent:
                    with suppress(Exception):
                        subagent_watcher.register(
                            call_id,
                            goal=goal_txt,
                            role=role_txt,
                            raw_output=res_str,
                        )

    stream_state: dict[str, Any] = {"last_t": None, "gen_s": 0.0, "chars": 0, "last_push": 0.0}
    hsid_live = str(getattr(request, "session_id", "") or "")

    def _note_stream_chunk(chunk: Any) -> None:
        if not isinstance(chunk, str) or not chunk:
            return
        now = time.monotonic()
        prev = stream_state["last_t"]
        if prev is not None:
            dt = now - prev
            if 0.0 < dt <= 4.0:
                stream_state["gen_s"] += dt
        stream_state["last_t"] = now
        stream_state["chars"] += len(chunk)
        if stream_state["gen_s"] >= 0.5 and stream_state["chars"] >= 15:
            est_tps = round((stream_state["chars"] / 3.0) / stream_state["gen_s"], 1)
            if 0.1 <= est_tps < 1e6:
                with suppress(Exception):
                    agent._agy_live_tps = (hsid_live, est_tps)
                if now - stream_state["last_push"] >= 1.0:
                    stream_state["last_push"] = now
                    cb = getattr(agent, "_live_usage_callback", None)
                    if callable(cb):
                        with suppress(Exception):
                            cb(hsid_live)

    def _on_thought(chunk: Any) -> None:
        if isinstance(chunk, str) and chunk:
            # A new thought after a tool batch starts the next interleaved reasoning step.
            if current_group[0] is not None:
                current_group[0] = None
            # Flush any pre-tool / pre-background-task commentary as its own assistant row
            # instead of fusing earlier commentary with later post-task reasoning.
            if pending_commentary:
                early_commentary = _consume_pending_commentary()
                if early_commentary:
                    step_groups.append({"reasoning": "", "commentary": early_commentary, "call_ids": []})
            _note_stream_chunk(chunk)
            if thought_translator is not None:
                thought_has_pending[0] = True
                thought_translator.feed(chunk)
            else:
                _emit_thought_output(chunk)
        else:
            _note_stream_chunk(chunk)

    extra["on_activity"] = _on_activity
    extra["on_thought"] = _on_thought
    thought_level = _requested_thought_level(agent)
    if thought_level:
        extra["thought_level"] = thought_level
    if callable(getattr(agent, "clarify_callback", None)):
        extra["on_elicitation"] = lambda params: _elicitation(agent, params)
    extra["on_unsupported_elicitation"] = lambda msg: _notify_unsupported_form(agent, msg)
    # Only what THIS user row carried; never a guess parsed back out of the text.
    media = tuple(getattr(request, "media", ()) or ())
    if media:
        extra["media"] = list(media)
    # A drained steer that agy refuses is reported, not silently dropped and not re-queued.
    steer: dict[str, list[str]] = {"missed": [], "unconfirmed": [], "sent_unverified": []}
    if getattr(agent, "_drain_pending_steer", None):
        extra["take_steer"] = agent._drain_pending_steer
        extra["on_steer_failure"] = lambda text, state: _steer_lost(agent, steer, text, state)
    # Whether the ``session/prompt`` frame was written. Set by the client at the write, so it is
    # readable even from an exception path and never inferred from poll order.
    delivery: dict[str, Any] = {}
    extra["delivery"] = delivery

    # ``turn_text`` texts the rules when no capability channel took them. That is right for a peer
    # without the capability, but not on every turn of it: once the earlier copy is known-delivered
    # (the watermark's verdict) it is already in this session, so re-texting would duplicate it.
    # ``commit(applied=False)`` clears that verdict when a peer declines or the rules changed.
    # Text streamed in this turn and not yet sealed as an interim bubble: what a failed or
    # unacknowledged-stop ending hands back instead of an empty reply.
    streamed: list[str] = []
    stream_hold = [""]

    def _flush_stream_hold() -> None:
        if stream_hold[0]:
            piece = _normalize_file_links(stream_hold[0])
            stream_hold[0] = ""
            streamed.append(piece)
            _stream_text(agent, piece)

    def _on_text(chunk: str) -> None:
        _flush_thoughts(wait=True)
        _note_stream_chunk(chunk)
        if not isinstance(chunk, str) or not chunk:
            _stream_text(agent, chunk)
            return
        buf = stream_hold[0] + chunk
        emit_now, stream_hold[0] = _split_stream_safe(buf)
        if emit_now:
            emit_now = _normalize_file_links(emit_now)
            streamed.append(emit_now)
            _stream_text(agent, emit_now)

    def _on_segment_end(seg: str) -> None:
        _flush_thoughts(wait=True)
        _flush_stream_hold()
        _end_text_segment(agent, seg)
        if isinstance(seg, str) and seg.strip():
            # Seal any prior tool group so this pre-tool commentary attaches to the upcoming batch.
            if current_group[0] is not None:
                current_group[0] = None
            pending_commentary.append(seg.strip())
            if (getattr(agent, "show_commentary", True)
                    and callable(getattr(agent, "interim_assistant_callback", None))):
                streamed.clear()  # already on screen as its own bubble; never repeat it

    def _with_partial(note: str) -> str:
        _flush_stream_hold()
        text = _normalize_file_links("".join(streamed).rstrip())
        return f"{text}\n\n[{note}]" if text else ""

    def _on_steer_accepted(steer_text: str) -> None:
        _flush_thoughts(wait=True)
        _flush_stream_hold()
        if current_group[0] is not None:
            current_group[0] = None
        if pending_commentary:
            pre_steer = _consume_pending_commentary()
            if pre_steer:
                step_groups.append({"reasoning": _consume_pending_thought(), "commentary": pre_steer, "call_ids": []})
        clean_steer = str(steer_text or "").strip()
        if clean_steer:
            step_groups.append({"user_steer": clean_steer})
            with suppress(Exception):
                agent._touch_activity(f"steer accepted: {clean_steer[:80]}")

    extra["on_segment_end"] = _on_segment_end
    if getattr(agent, "_drain_pending_steer", None):
        extra["on_steer_accepted"] = _on_steer_accepted

    turn_routing_notes: list[str] = []
    if subagent_mode == "hermes":
        # Keep dynamic subagent mode routing at the tail of this turn's user message so toggling
        # ACP <-> Hermes mid-session never mutates `systemPrompt.append` or busts KV prefix cache.
        turn_routing_notes.append(
            "<context-reference kind=\"turn\" note=\"Subagent routing preference\">\n"
            "# Subagent delegation routing\n"
            "When delegating subtasks to subagents, ALWAYS use the bridged `delegate_run` / "
            "`delegate_launch` + `delegate_result` MCP tools (running on the user's configured "
            "delegation models and tools) instead of built-in `invoke_subagent`. "
            "Do NOT call `invoke_subagent` while bridged delegation tools are available. "
            "For heavy remote ops (SSH/SCP, endpoint probing, large log scans, or multi-step shell "
            "scripts), prefer offloading them via bridged delegation workers to keep this main "
            "session lean, fast, and free of repeated full-trajectory safety re-audits.\n"
            "</context-reference>"
        )

    turn_user_text = request.text
    if turn_routing_notes:
        suffix = "\n\n".join(turn_routing_notes)
        turn_user_text = f"{turn_user_text}\n\n{suffix}" if turn_user_text else suffix

    text = host_context.turn_text(plan, turn_user_text, append_ok=True)

    from ..subagents.delegation_bridge import close_session_mcp as _close_delegation_mcp, delegation_mcp
    from .host_tools import close_session_mcp as _close_host_tools_mcp, host_tools_mcp

    bridge_ctx = contextvars.copy_context()
    bridge_key = _memory_key(hsid_live) if hsid_live else None

    def _close_bridges(hsid: str = str(request.session_id or "")) -> None:
        if not hsid:
            return
        def _run() -> None:
            key = _memory_key(hsid)
            with _ACTIVE_BRIDGE_LOCK:
                if _ACTIVE_BRIDGE_TURNS.get(key, 0) > 0:
                    return
            with suppress(Exception):
                _close_delegation_mcp(hsid)
            with suppress(Exception):
                _close_host_tools_mcp(hsid)
        bridge_ctx.copy().run(_run)

    if request.session_id:
        extra["pool_scope"] = f"{request.session_id}:{subagent_mode}"
        extra["on_pool_evict"] = _close_bridges

    wait_scope_cm: Any = nullcontext()
    with suppress(Exception):
        from . import approval_timer as _at_mod
        if callable(getattr(_at_mod, "host_wait_scope", None)):
            wait_scope_cm = _at_mod.host_wait_scope(hsid_live)

    if bridge_key is not None:
        with _ACTIVE_BRIDGE_LOCK:
            _ACTIVE_BRIDGE_TURNS[bridge_key] = _ACTIVE_BRIDGE_TURNS.get(bridge_key, 0) + 1
    has_pooled_fn = getattr(_client(), "has_pooled_session", None)
    preserve_relay_bearer = bool(
        state.get("session_id") and callable(has_pooled_fn) and has_pooled_fn(state["session_id"])
    )
    del_kw = {"preserve_bearer": preserve_relay_bearer}
    ht_kw = {"preserve_bearer": preserve_relay_bearer} if _accepts(host_tools_mcp, "preserve_bearer") else {}
    try:
        with wait_scope_cm, ExitStack() as stack:
            servers: list[Any] = []
            if subagent_mode == "hermes":
                servers.extend(list(stack.enter_context(delegation_mcp(agent, request, **del_kw)) or ()))
            servers.extend(stack.enter_context(host_tools_mcp(agent, request, **ht_kw)) or ())
            active_bridge_servers = frozenset(
                str(s["name"]) for s in servers if isinstance(s, dict) and s.get("name")
            )
            result = chat_turn(
                text=text,
                cwd=effective_cwd, session_id=state.get("session_id") or None,
                model=catalog.real_model(getattr(request, "model", "")),
                on_text=_on_text,
                on_permission=lambda params: _permission(agent, params, active_bridge_servers),
                cancelled=cancelled, on_session=on_session,
                full_access=full_access(agent), on_usage=on_usage,
                **({"system_prompt_append": plan.append} if plan.append else {}),
                **({"repeat_rules": True} if plan.repeat_text else {}),
                **extra,
                **({"mcp_servers": servers} if servers else {}),
                **({"managed_home": home} if home is not None else {}),
            )
    except InterruptedError as exc:
        if bridge_key is not None:
            with _ACTIVE_BRIDGE_LOCK:
                rem = _ACTIVE_BRIDGE_TURNS.get(bridge_key, 0) - 1
                if rem <= 0:
                    _ACTIVE_BRIDGE_TURNS.pop(bridge_key, None)
                else:
                    _ACTIVE_BRIDGE_TURNS[bridge_key] = rem
            bridge_key = None
        _close_thoughts()
        if subagent_watcher is not None:
            with suppress(Exception):
                subagent_watcher.finish_turn(cancelled=True)
            subagent_watcher = None
        _close_bridges()
        _flush_pending_usage()
        written = bool(delivery.get("prompt_sent"))
        sid_for_wm = str(pending_state.get("session_id") or _read_state(agent, request.session_id).get("session_id") or "")
        cancel_acked, _ = _extract_cancel_ack(exc)
        stopped = _unknown_delivery(sid_for_wm, written=written)
        if written and cancel_acked:
            stopped["outcome_unknown"] = False
            stopped["delivery_state"] = "cancelled_acked"
        partial = _with_partial(stopped["final_response"]) if written else ""
        if partial:
            stopped["final_response"] = partial
            stopped["partial_streamed"] = True
            with suppress(Exception):
                agent._agy_partial_interrupted = (str(getattr(request, "session_id", "") or ""), partial)
        if pending_commentary:
            tail_commentary = _consume_pending_commentary()
            if tail_commentary:
                step_groups.append({"reasoning": "", "commentary": tail_commentary, "call_ids": []})
        projected = _build_projected_step_messages(
            step_groups, recorded_tools, dropped_tool_count=dropped_tools[0],
        )
        if written and not _binding_epoch_changed(agent, hsid_start, start_epoch):
            has_own_asst = bool(cancel_acked and (partial or any(m.get("role") == "assistant" for m in projected)))
            _persist_turn_watermark(
                agent,
                request,
                plan,
                applied=True,
                session_handle=sid_for_wm,
                assistant_text=partial if (cancel_acked and partial) else "",
                outcome_state="cancelled_acked" if cancel_acked else "unknown",
                own_assistant=has_own_asst,
            )
        if projected and (written or projected):
            stopped["projected_messages"] = projected
        if dropped_tools[0] > 0:
            stopped["truncated_tools"] = dropped_tools[0]
        if reasoning := _tail_reasoning():
            stopped["reasoning"] = reasoning
        return stopped
    except Exception as exc:
        if bridge_key is not None:
            with _ACTIVE_BRIDGE_LOCK:
                rem = _ACTIVE_BRIDGE_TURNS.get(bridge_key, 0) - 1
                if rem <= 0:
                    _ACTIVE_BRIDGE_TURNS.pop(bridge_key, None)
                else:
                    _ACTIVE_BRIDGE_TURNS[bridge_key] = rem
            bridge_key = None
        _close_thoughts()
        if subagent_watcher is not None:
            with suppress(Exception):
                subagent_watcher.finish_turn(cancelled=True)
            subagent_watcher = None
        if not getattr(exc, "pooled_after", False):
            _close_bridges()
        _flush_pending_usage()
        logger.warning("agy acp: turn failed: %s", type(exc).__name__, exc_info=True)
        written = bool(delivery.get("prompt_sent"))
        is_timed_out = isinstance(exc, getattr(_client(), "PromptTimedOut", ()))
        is_outcome_unknown = isinstance(exc, getattr(_client(), "PromptOutcomeUnknown", ()))
        cancel_acked, cancel_outcome = _extract_cancel_ack(exc)
        effective_cancel_acked = bool((is_timed_out or is_outcome_unknown) and cancel_acked)
        payload: dict[str, Any] = {"final_response": "", "error": _explain(exc),
                                   "delivery_state": "unknown" if written else "not_sent"}
        if is_timed_out:
            payload["stop_reason"] = "timeout"
            if not written:
                payload["outcome_unknown"] = False
                note = "Incomplete: agy hit the turn time limit before the prompt was sent."
            elif cancel_acked:
                payload["outcome_unknown"] = False
                payload["delivery_state"] = "cancelled_acked"
                note = "Incomplete: agy hit the turn time limit and confirmed the stop; the text above is partial."
            else:
                payload["outcome_unknown"] = True
                if cancel_outcome == "completed_late":
                    note = "Incomplete: agy hit the turn time limit and a late response arrived during cancel cleanup; outcome is uncertain."
                elif cancel_outcome == "rpc_error":
                    note = "Incomplete: agy hit the turn time limit and stop confirmation hit an RPC error; outcome is uncertain."
                else:
                    note = "Incomplete: agy hit the turn time limit and did not confirm the stop; outcome is uncertain."
        elif is_outcome_unknown:
            payload["outcome_unknown"] = bool(written)
            note = (
                "Incomplete: the connection to agy ended before the turn finished; the text above is partial."
                if written
                else "Incomplete: the connection to agy ended before the prompt was sent."
            )
        else:
            if written:
                payload["error"] = f"{_explain(exc)} (Prompt was already sent and may have run.)"
            note = f"Incomplete: {payload['error']}"
        partial = _with_partial(note)
        if partial:
            payload["final_response"] = partial
        if pending_commentary:
            tail_commentary = _consume_pending_commentary()
            if tail_commentary:
                step_groups.append({"reasoning": "", "commentary": tail_commentary, "call_ids": []})
        projected = _build_projected_step_messages(
            step_groups, recorded_tools, dropped_tool_count=dropped_tools[0],
        )
        if written and not _binding_epoch_changed(agent, hsid_start, start_epoch):
            has_own_asst = bool(effective_cancel_acked and (partial or any(m.get("role") == "assistant" for m in projected)))
            _persist_turn_watermark(
                agent,
                request,
                plan,
                applied=True,
                session_handle=str(pending_state.get("session_id") or _read_state(agent, request.session_id).get("session_id") or ""),
                assistant_text=partial if (effective_cancel_acked and partial) else "",
                outcome_state="cancelled_acked" if effective_cancel_acked else "unknown",
                own_assistant=has_own_asst,
            )
        if projected:
            payload["projected_messages"] = projected
        if dropped_tools[0] > 0:
            payload["truncated_tools"] = dropped_tools[0]
        if reasoning := _tail_reasoning():
            payload["reasoning"] = reasoning
        return payload
    finally:
        if bridge_key is not None:
            with _ACTIVE_BRIDGE_LOCK:
                rem = _ACTIVE_BRIDGE_TURNS.get(bridge_key, 0) - 1
                if rem <= 0:
                    _ACTIVE_BRIDGE_TURNS.pop(bridge_key, None)
                else:
                    _ACTIVE_BRIDGE_TURNS[bridge_key] = rem
        _close_thoughts()
        _flush_stream_hold()
        if subagent_watcher is not None:
            with suppress(Exception):
                subagent_watcher.finish_turn(cancelled=cancelled())
            subagent_watcher = None
        with suppress(Exception):
            if getattr(agent, "_agy_live_tps", None) is not None:
                agent._agy_live_tps = None

    if not result.get("pooled"):
        _close_bridges()
    elif subagent_mode != "hermes" and request.session_id:
        with suppress(Exception):
            from ..subagents import delegation_bridge as _db_mod
            relays = getattr(_db_mod, "_RELAYS", None)
            relay_key_fn = getattr(_db_mod, "_relay_key", None)
            if isinstance(relays, dict) and callable(relay_key_fn) and relay_key_fn(str(request.session_id)) in relays:
                key = _memory_key(str(request.session_id))
                with _ACTIVE_BRIDGE_LOCK:
                    idle_now = _ACTIVE_BRIDGE_TURNS.get(key, 0) <= 0
                if idle_now:
                    _close_delegation_mcp(str(request.session_id))

    sent = result.get("prompt_sent")
    if sent is None:
        sent = True
    if not sent:
        _flush_pending_usage()
        return _stopped_before_send(str(result.get("session_id") or state.get("session_id") or ""))

    stop_reason = str(result.get("stop_reason") or "")
    error_text = result.get("error")
    is_error = stop_reason == "error" or (isinstance(error_text, str) and bool(error_text.strip()))
    is_incomplete = (not is_error) and bool(stop_reason) and stop_reason not in ("end_turn", "cancelled")
    full_text = str(result.get("text") or "")

    # When a live viewer received sealed interim commentary bubbles (`message.interim` /
    # `interim_assistant_callback`), `final_response` must be ONLY the post-tool segment so
    # Desktop's `mergeCurrentResponseText` never duplicates pre-tool commentary below tool cards.
    has_interim_sink = callable(getattr(agent, "interim_assistant_callback", None))
    visible_final = _normalize_file_links(
        str(result.get("last_segment") or full_text)
        if (result.get("segmented") and has_interim_sink)
        else full_text
    ).lstrip("\n")

    media_notices = [
        str(n).strip()
        for n in (result.get("media_notices") or ())
        if str(n or "").strip()
    ]
    notice_banner = _format_media_notice_banner(media_notices)
    has_skipped_media = any("(skipped:" in n for n in media_notices)
    if notice_banner and not is_error:
        visible_final = f"{notice_banner}\n\n{visible_final}" if visible_final else notice_banner

    incomplete_note = _incomplete_stop_note(stop_reason) if is_incomplete else ""
    if is_incomplete:
        visible_final = f"{visible_final.rstrip()}\n\n[{incomplete_note}]" if visible_final.strip() else ""

    mode = str(result.get("instructions") or "")
    delivered = (
        not plan.append
        or mode in ("meta", "text")
        or (mode == "none" and plan.stable_delivered_before and not plan.repeat_text)
    )
    sid_str = str(result.get("session_id") or "")

    # Coalesce state + watermark + usage into ONE SQLite write at turn end instead of 3+ fsyncs.
    hsid = str(getattr(request, "session_id", "") or "")
    turn_usage_raw = result.get("turn_usage")
    if isinstance(turn_usage_raw, dict):
        try:
            g_s = float(turn_usage_raw.get("generation_seconds") or 0.0)
            o_tok = int(turn_usage_raw.get("output_tokens") or 0)
        except (TypeError, ValueError):
            g_s, o_tok = 0.0, 0
        if g_s > 0.0 and o_tok > 0:
            turn_tps = round(float(o_tok) / g_s, 1)
            if 0.1 <= turn_tps < 1e6:
                if pending_usage:
                    pending_usage[-1]["avg_tps"] = turn_tps
                    views = getattr(agent, "_agy_acp_native_usage", None)
                    if isinstance(views, dict) and hsid and isinstance(views.get(hsid), dict):
                        views[hsid]["avg_tps"] = turn_tps
                elif hsid:
                    views = getattr(agent, "_agy_acp_native_usage", None)
                    existing = views.get(hsid) if isinstance(views, dict) and isinstance(views.get(hsid), dict) else None
                    merged = dict(existing) if existing else {
                        "provider": _canon_provider(getattr(agent, "provider", None)) or "agy-acp",
                        "used": None,
                        "size": None,
                    }
                    merged["avg_tps"] = turn_tps
                    if isinstance(views, dict):
                        views[hsid] = dict(merged)
                    pending_usage[:] = [merged]

    epoch_stale = _binding_epoch_changed(agent, hsid, start_epoch)
    extra_patch: dict[str, Any] = {}
    if epoch_stale:
        logger.warning(
            "agy acp: skipping stale binding/watermark writeback for %s (binding epoch changed during turn)",
            hsid,
        )
        if hsid:
            _memory.pop(_memory_key(hsid), None)
    else:
        if pending_state and pending_state != state:
            if hsid:
                key = _memory_key(hsid)
                if key not in _memory and len(_memory) >= _MAX_MEMORY_STATES:
                    _memory.pop(next(iter(_memory)))
                _memory[key] = dict(pending_state)
            extra_patch[STATE_KEY] = dict(pending_state)
        if pending_usage:
            from .native_usage import CONFIG_KEY as USAGE_KEY
            extra_patch[USAGE_KEY] = dict(pending_usage[-1])
        coalesced = _persist_turn_watermark(
            agent,
            request,
            plan,
            applied=delivered,
            session_handle=sid_str,
            assistant_text="" if (is_error or (is_incomplete and not visible_final.strip())) else visible_final,
            outcome_state="cancelled_acked" if stop_reason == "cancelled" else "delivered",
            own_assistant=(not is_error) and (not is_incomplete or bool(visible_final.strip())),
            extra_patch=extra_patch,
        )
        if not coalesced and pending_usage:
            from .native_usage import _persist as _persist_usage
            _persist_usage(agent, hsid, pending_usage[-1])

    delivery_state = "partial" if (has_skipped_media or is_incomplete) else "delivered"
    if is_error:
        err = _sanitize_error_text(error_text) or f"agy could not finish the turn (stop_reason={stop_reason or 'error'})"
        if notice_banner:
            err = f"{err} | {notice_banner}"
        outcome: dict[str, Any] = {
            "final_response": "",
            "error": err,
            "session_id": sid_str,
            "stop_reason": stop_reason or "error",
            "interrupted": False,
            "delivery_state": delivery_state,
        }
        if result.get("upstream_stop_reason"):
            outcome["upstream_stop_reason"] = str(result["upstream_stop_reason"])
    else:
        is_interrupted = stop_reason == "cancelled" or cancelled()
        outcome = {
            "final_response": visible_final,
            "session_id": sid_str,
            "stop_reason": stop_reason,
            "interrupted": is_interrupted,
            "delivery_state": delivery_state,
        }
        if is_incomplete:
            outcome["incomplete"] = True
            outcome["error"] = incomplete_note
        if is_interrupted and visible_final.strip():
            outcome["partial_streamed"] = True
            with suppress(Exception):
                agent._agy_partial_interrupted = (hsid, visible_final)
        if isinstance(result.get("turn_usage"), dict):
            outcome["usage"] = dict(result["turn_usage"])
            with suppress(Exception):
                agent._agy_last_turn_usage = (hsid, dict(result["turn_usage"]), visible_final)
    if media_notices:
        outcome["media_notices"] = list(media_notices)
    for bucket, key in (
        ("missed", "missed_steer"),
        ("unconfirmed", "unconfirmed_steer"),
        ("sent_unverified", "sent_unverified_steer"),
    ):
        if steer[bucket]:
            outcome[key] = "\n".join(steer[bucket])
    if pending_commentary:
        tail_commentary = _consume_pending_commentary()
        if tail_commentary and tail_commentary != visible_final.strip():
            step_groups.append({"reasoning": "", "commentary": tail_commentary, "call_ids": []})
    projected = _build_projected_step_messages(
        step_groups, recorded_tools, dropped_tool_count=dropped_tools[0],
    )
    if projected:
        outcome["projected_messages"] = projected
    if dropped_tools[0] > 0:
        outcome["truncated_tools"] = dropped_tools[0]
    if reasoning := _tail_reasoning():
        outcome["reasoning"] = reasoning
    return outcome


def run_isolated_child_turn(agent: Any, request: Any, *, connection_factory: Callable) -> dict[str, Any]:
    """Single fresh ACP turn for a confined, isolated-only runner; no account or approval path.

    The harness supplies the sandboxed stdio connection. Do not wire this to the user AGY
    provider. Whole-turn steering requires the server's exact-active-prompt capability.
    """
    if getattr(agent, "platform", None) != "subagent" or request.has_prior_assistant_turns:
        return {"final_response": "", "error": "The isolated ACP runner accepts only a fresh child turn."}
    failures: dict[str, list[str]] = {"missed": [], "unconfirmed": [], "sent_unverified": []}

    def cancelled() -> bool:
        return bool(getattr(agent, "_interrupt_requested", False))

    try:
        chat_turn = _client().chat_turn
        acp = chat_turn(
            text=request.text, cwd=request.cwd, connection_factory=connection_factory,
            take_steer=agent._drain_pending_steer,
            on_steer_failure=lambda text, state: failures.setdefault(state, []).append(text),
            on_text=lambda text: _stream_text(agent, text), cancelled=cancelled,
            on_thought=lambda chunk: _stream_thought(agent, chunk),
        )
        err_raw = acp.get("error")
        stop_reason = str(acp.get("stop_reason") or "")
        if stop_reason == "error" or (isinstance(err_raw, str) and err_raw.strip()):
            result = {
                "final_response": "",
                "error": _sanitize_error_text(err_raw) or "agy child could not finish the turn",
                "session_id": acp["session_id"],
                "stop_reason": stop_reason or "error",
                "interrupted": False,
            }
        elif stop_reason and stop_reason not in ("end_turn", "cancelled"):
            note = _incomplete_stop_note(stop_reason)
            raw_text = str(acp.get("text") or "")
            final_text = f"{raw_text.rstrip()}\n\n[{note}]" if raw_text.strip() else ""
            result = {
                "final_response": final_text,
                "error": note,
                "incomplete": True,
                "session_id": acp["session_id"],
                "stop_reason": stop_reason,
                "interrupted": False,
            }
        else:
            result = {
                "final_response": acp["text"], "session_id": acp["session_id"],
                "stop_reason": acp["stop_reason"], "interrupted": acp["stop_reason"] == "cancelled" or cancelled(),
            }
    except InterruptedError:
        result = {"final_response": "", "interrupted": True}
    except Exception as exc:
        result = {"final_response": "", "error": _explain(exc)}
    return {**result, **{f"{state}_steer": "\n".join(texts) for state, texts in failures.items() if texts}}
