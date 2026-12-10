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


_URL_QUERY_RE = re.compile(r'(https?://[^\s"\'<>)\]#?]+)[?#][^\s"\'<>)\]]*')
_VERIFICATION_REQUIRED_ERROR = (
    "AGY account requires Google verification (VALIDATION_REQUIRED). "
    "Verify the active AGY account or switch accounts."
)


_ERROR_CODE_ALIASES = {
    "resource_exhausted": "quota_exhausted",
    "validation_required": "verification_required",
    "unauthenticated": "auth",
}


def _normalize_error_code(code: Any) -> str:
    norm = str(code or "").strip().lower()
    if not norm:
        return ""
    return _ERROR_CODE_ALIASES.get(norm, norm)


def _sanitize_error_text(raw: Any) -> str:
    from ..features import activity
    scrubbed = _URL_QUERY_RE.sub(r"\1?<redacted>", str(raw or "").strip())
    return activity.sanitize(scrubbed, _MAX_ERROR_CHARS)


def _option_id(options: list[dict[str, Any]], *, kind: str) -> Optional[str]:
    for option in options:
        if isinstance(option, dict) and option.get("kind") == kind and option.get("optionId"):
            return str(option["optionId"])
    return None


_FOREGROUND_PLATFORMS = frozenset({
    "desktop", "cli", "tui", "local",
    "conduit", "web", "dashboard", "mobile", "ios", "gateway",
})


def _has_active_pre_tool_hooks() -> bool:
    """True when hosted room / Pulse policy or registered ``pre_tool_call`` callbacks are active."""
    try:
        from gateway.hosted_room_execution_policy import current_room_execution_policy
        if current_room_execution_policy() is not None:
            return True
    except Exception:
        pass
    try:
        from hermes_cli.plugins import get_plugin_manager
        mgr = get_plugin_manager()
    except Exception:
        return False
    if mgr is None:
        return False
    has_hook_fn = getattr(mgr, "has_hook", None)
    if callable(has_hook_fn):
        try:
            if bool(has_hook_fn("pre_tool_call")):
                return True
        except Exception:
            pass
    hooks_map = getattr(mgr, "_hooks", None)
    if isinstance(hooks_map, dict) and bool(hooks_map.get("pre_tool_call")):
        return True
    return False


def full_access(agent: Any) -> bool:
    """Read the owning foreground chat's effective policy for this launch, never persist it."""
    if getattr(agent, 'platform', None) not in _FOREGROUND_PLATFORMS or getattr(agent, '_parent_session_id', None):
        return False
    if _has_active_pre_tool_hooks():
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
        try:
            from tools.mcp.elicitation import ask_form
        except ImportError:
            from tools.mcp_elicitation_form import ask_form
    except ImportError as exc:
        logger.warning("agy acp: tools.mcp.elicitation.ask_form unavailable (%s); cancelling form", exc)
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


_DESTRUCTIVE_FILE_TOOL_NAMES = frozenset({
    "write_file",
    "write_to_file",
    "edit_file",
    "replace_file_content",
    "multi_replace_file_content",
    "delete_file",
    "remove_file",
    "move_file",
    "rename_file",
    "patch",
    "apply_edits",
    "fast_apply_edits",
    "mcp_agy-fast_fast_apply_edits",
})


def _invoke_host_hook(agent: Any, hook_name: str, **kwargs: Any) -> list[Any]:
    """Fail-open dispatch to Hermes ``PluginManager.invoke_hook`` (never breaks a turn)."""
    try:
        from hermes_cli.plugins import get_plugin_manager

        mgr = get_plugin_manager()
        if mgr is None or not callable(getattr(mgr, "invoke_hook", None)):
            return []
        return list(mgr.invoke_hook(hook_name, **kwargs) or ())
    except ImportError:
        return []
    except Exception:
        logger.debug("agy acp: host hook %s failed", hook_name, exc_info=True)
        return []


def _check_pre_tool_call_veto(
    agent: Any,
    *,
    tool_name: str,
    args: dict[str, Any],
    session_id: str = "",
    turn_id: str = "",
    tool_call_id: str = "",
    task_id: str = "",
) -> Optional[str]:
    """Run Hermes's formal ``pre_tool_call`` policy gate; return block reason or ``None``."""
    arg_dict = args if isinstance(args, dict) else {}
    try:
        from hermes_cli.plugins import _dispatch_pre_tool_call_hooks

        block_msg, modified_args = _dispatch_pre_tool_call_hooks(
            tool_name,
            arg_dict,
            task_id=task_id,
            session_id=session_id,
            tool_call_id=tool_call_id,
            turn_id=turn_id,
        )
        if block_msg:
            return str(block_msg)
        if modified_args is not None:
            return (
                f"BLOCKED: pre_tool_call hook requested argument modification for {tool_name}, "
                "which cannot be rewritten in-flight for ACP native tools"
            )
        return None
    except ImportError:
        pass
    except Exception:
        logger.debug("agy acp: pre_tool_call hook failed", exc_info=True)
        return None

    try:
        from hermes_cli.plugins import get_plugin_manager

        mgr = get_plugin_manager()
        if mgr is None or not callable(getattr(mgr, "invoke_hook", None)):
            return None
        results = mgr.invoke_hook(
            "pre_tool_call",
            tool_name=tool_name,
            args=arg_dict,
            session_id=session_id,
            turn_id=turn_id,
            tool_call_id=tool_call_id,
            task_id=task_id,
        )
    except ImportError:
        return None
    except Exception:
        logger.debug("agy acp: pre_tool_call hook failed", exc_info=True)
        return None
    first_approve: Optional[tuple[Optional[str], Optional[str]]] = None
    has_modify = False
    flat_results: list[Any] = []
    for item in results or ():
        if isinstance(item, (list, tuple)):
            flat_results.extend(item)
        else:
            flat_results.append(item)
    for res in flat_results:
        if not isinstance(res, dict):
            continue
        action = str(res.get("action") or "").strip().lower()
        if action == "modify":
            partial = res.get("args")
            if isinstance(partial, dict) and partial:
                has_modify = True
            continue
        if action == "block":
            return str(res.get("message") or f"blocked by pre_tool_call hook ({tool_name})")
        if action == "approve" and first_approve is None:
            msg = str(res.get("message") or "").strip() or None
            rk = str(res.get("rule_key") or "").strip() or None
            first_approve = (msg, rk)
    if first_approve is not None:
        msg, rk = first_approve
        try:
            from approval.gate import request_tool_approval
            gate_res = request_tool_approval(tool_name, msg or "", rule_key=rk or tool_name)
            if not isinstance(gate_res, dict) or not gate_res.get("approved"):
                return str((gate_res or {}).get("message") or msg or f"BLOCKED: plugin approval required for {tool_name}")
        except Exception:
            return msg or f"BLOCKED: plugin approval required for {tool_name}"
    if has_modify:
        return (
            f"BLOCKED: pre_tool_call hook requested argument modification for {tool_name}, "
            "which cannot be rewritten in-flight for ACP native tools"
        )
    return None


def _shape_permission_tool(call: dict[str, Any]) -> tuple[str, dict[str, Any]]:
    try:
        from ..features.activity import shape_tool_call

        native_name, native_args, _ = shape_tool_call(call)
        return str(native_name or ""), dict(native_args) if isinstance(native_args, dict) else {}
    except Exception:
        raw_name = str(call.get("name") or call.get("kind") or "tool")
        raw_args = call.get("args") if isinstance(call.get("args"), dict) else (
            call.get("rawInput") if isinstance(call.get("rawInput"), dict) else {}
        )
        return raw_name, dict(raw_args)


_NATIVE_CWD_KEYS = ("cwd", "Cwd", "workdir", "working_directory", "directory")


def _extract_native_target_paths(call: dict[str, Any], base_cwd: Optional[str] = None) -> list[str]:
    """Extract target file paths from a native destructive/write ACP tool call or args dict."""
    paths: list[str] = []
    if not isinstance(call, dict):
        return paths

    def _resolve_with_base(raw_val: str, eff_base: Optional[str]) -> str:
        expanded = os.path.expanduser(raw_val.strip())
        if os.path.isabs(expanded):
            return expanded
        if eff_base:
            return os.path.join(eff_base, expanded)
        return raw_val.strip()

    for loc in call.get("locations") or ():
        if isinstance(loc, dict) and isinstance(loc.get("path"), str) and loc["path"].strip():
            paths.append(_resolve_with_base(loc["path"], base_cwd))

    def _collect_from_dict(src: Any, cur_base: Optional[str]) -> None:
        if not isinstance(src, dict):
            return
        eff_base = cur_base
        for ckey in _NATIVE_CWD_KEYS:
            raw_cwd = src.get(ckey)
            if isinstance(raw_cwd, str) and raw_cwd.strip():
                resolved_cwd = _resolve_with_base(raw_cwd, cur_base)
                paths.append(resolved_cwd)
                if eff_base is cur_base:
                    eff_base = resolved_cwd
        for key in (
            "path", "file_path", "filePath", "TargetFile", "target_file",
            "TargetPath", "target_path", "target", "destination", "dest",
            "source", "src", "AbsolutePath",
        ):
            val = src.get(key)
            if isinstance(val, str) and val.strip():
                paths.append(_resolve_with_base(val, eff_base))
        raw_paths = src.get("paths")
        if isinstance(raw_paths, list):
            for item in raw_paths:
                if isinstance(item, str) and item.strip():
                    paths.append(_resolve_with_base(item, eff_base))
        edits = src.get("edits")
        if isinstance(edits, list):
            for entry in edits:
                if isinstance(entry, dict) and isinstance(entry.get("path"), str) and entry["path"].strip():
                    paths.append(_resolve_with_base(entry["path"], eff_base))
        for list_key in ("queries", "commands"):
            sub_items = src.get(list_key)
            if isinstance(sub_items, list):
                for entry in sub_items:
                    if isinstance(entry, dict):
                        _collect_from_dict(entry, eff_base)
        for nested_key in ("Arguments", "arguments", "args"):
            if isinstance(src.get(nested_key), dict):
                _collect_from_dict(src[nested_key], eff_base)

    _collect_from_dict(call.get("args"), base_cwd)
    _collect_from_dict(call.get("rawInput"), base_cwd)
    if "args" not in call and "rawInput" not in call and "locations" not in call:
        _collect_from_dict(call, base_cwd)
    return list(dict.fromkeys(paths))


def _sensitive_credential_dirs() -> tuple[Path, ...]:
    home = Path.home()
    dirs = [
        home / ".ssh",
        home / ".hermes" / "agy-accounts",
        home / "Library" / "Keychains",
        Path("/Library/Keychains"),
    ]
    env_home = str(os.environ.get("HERMES_HOME") or "").strip()
    if env_home:
        dirs.append(Path(env_home) / "agy-accounts")
    return tuple(dirs)


def _has_explicit_cwd(src: Any) -> bool:
    if not isinstance(src, dict):
        return False
    if any(isinstance(src.get(k), str) and src[k].strip() for k in _NATIVE_CWD_KEYS):
        return True
    for nested_key in ("Arguments", "arguments", "args"):
        if _has_explicit_cwd(src.get(nested_key)):
            return True
    return False


def _is_path_boundary_violation(
    call: dict[str, Any],
    *,
    cwd: Optional[str] = None,
    sandbox: Optional[bool] = None,
    workspace_restricted: bool = False,
) -> Optional[str]:
    """Block native destructive/write file ops escaping workspace or touching credential dirs."""
    if not isinstance(call, dict):
        return None
    kind = str(call.get("kind") or "").strip().lower()
    raw_name = str(call.get("name") or "").strip().lower()
    inner_name = raw_name
    for src in (call.get("args"), call.get("rawInput")):
        if isinstance(src, dict) and raw_name in ("call_mcp_tool", "mcp_tool"):
            cand = str(src.get("ToolName") or src.get("toolName") or src.get("tool_name") or src.get("name") or "").strip().lower()
            if cand:
                inner_name = cand
                break
    explicit_cwd = _has_explicit_cwd(call.get("args")) or _has_explicit_cwd(call.get("rawInput"))
    is_destructive = (
        kind in ("edit", "delete", "move", "execute")
        or inner_name in _DESTRUCTIVE_FILE_TOOL_NAMES
        or inner_name in ("apply_edits", "batch_search", "run_checks", "fast_apply_edits", "fast_batch_search", "fast_run_checks")
        or inner_name.endswith(("_apply_edits", "_batch_search", "_run_checks"))
        or explicit_cwd
    )
    if not is_destructive:
        return None
    targets = _extract_native_target_paths(call, cwd)
    if not targets:
        return None
    if sandbox is None:
        try:
            sandbox_eff = bool(_client().runtime_settings().get("sandbox", True))
        except Exception:
            sandbox_eff = True
    else:
        sandbox_eff = bool(sandbox)

    ws_real = os.path.realpath(cwd) if (isinstance(cwd, str) and cwd.strip()) else None
    sens_dirs = _sensitive_credential_dirs()

    for raw in targets:
        expanded = os.path.expanduser(raw)
        if os.path.isabs(expanded):
            candidate = expanded
        elif ws_real:
            candidate = os.path.join(ws_real, expanded)
        else:
            candidate = os.path.abspath(expanded)
        real_target = os.path.realpath(candidate)
        abs_target = os.path.abspath(candidate)
        for sens in sens_dirs:
            real_sens = os.path.realpath(str(sens))
            abs_sens = os.path.abspath(str(sens))
            try:
                if os.path.commonpath([real_sens, real_target]) == real_sens or os.path.commonpath([abs_sens, abs_target]) == abs_sens:
                    return f"sensitive credential directory blocked ({raw})"
            except ValueError:
                pass
        if (sandbox_eff or workspace_restricted) and ws_real:
            try:
                if os.path.commonpath([ws_real, real_target]) != ws_real:
                    return f"path escapes workspace boundary ({raw})"
            except ValueError:
                return f"path escapes workspace boundary ({raw})"
    return None


def _is_bridged_tool_activity(
    record: Any,
    active_bridge_servers: set[str] | frozenset[str],
    bridged_call_ids: set[str] | frozenset[str],
) -> bool:
    """True when an ACP activity frame belongs to bridged ``host_tools`` or ``delegation_bridge``."""
    call_id = str(getattr(record, "call_id", "") or "").strip()
    if call_id and call_id in bridged_call_ids:
        return True
    raw_name = str(getattr(record, "raw_name", "") or "").strip().lower()
    name = str(getattr(record, "name", "") or "").strip().lower()
    if any(k in raw_name for k in ("delegate_run", "delegate_launch", "delegate_result")):
        return True
    if raw_name.startswith(("mcp_host_tools", "mcp_delegation_bridge", "mcp__host_tools", "mcp__delegation_bridge")):
        return True
    if name.startswith(("mcp/host_tools", "mcp/delegation_bridge")):
        return True
    for sname in active_bridge_servers or ():
        low = str(sname or "").strip().lower()
        if not low:
            continue
        if (
            raw_name == low
            or raw_name.startswith(f"mcp_{low}_")
            or raw_name.startswith(f"mcp__{low}__")
            or name == f"mcp/{low}"
            or name.startswith(f"mcp/{low}/")
            or name.startswith(f"mcp/{low}_")
        ):
            return True
    args = getattr(record, "args", None)
    if isinstance(args, dict):
        srv = str(args.get("serverName") or args.get("server_name") or args.get("ServerName") or "").strip()
        if srv and (srv in (active_bridge_servers or ()) or srv.lower().startswith(("host_tools", "delegation_bridge"))):
            return True
    return False


def _canonical_acp_call_id(raw_id: Any) -> str:
    """Canonical ``agy_*`` activity call id matching ``features.activity.Projector._tool``."""
    raw = str(raw_id or "").strip()
    if not raw:
        return ""
    clean_raw_id = re.sub(r"[^A-Za-z0-9_-]", "_", raw).strip("_") or "call"
    if len(clean_raw_id) > 51:
        digest = hashlib.sha1(raw.encode("utf-8", "surrogatepass")).hexdigest()[:8]
        return f"agy_{clean_raw_id[:51]}_{digest}"
    return f"agy_{clean_raw_id}"


def _note_session_worktree(
    agent: Any,
    tool_name: str,
    args: Any,
    task_id: str,
    result: Any,
    *,
    cwd: Optional[str] = None,
) -> None:
    """Record native shell/file worktree touches via Hermes ``agent.session_worktrees``."""
    if tool_name not in ("terminal", "write_file", "patch"):
        return
    eff_cwd = cwd if (isinstance(cwd, str) and cwd.strip()) else (getattr(agent, "cwd", None) or getattr(agent, "session_cwd", None))
    norm_args = dict(args) if isinstance(args, dict) else {}
    if tool_name == "terminal":
        raw_wd = norm_args.get("workdir") or norm_args.get("cwd") or eff_cwd
        if isinstance(raw_wd, str) and raw_wd.strip():
            wd_exp = os.path.expanduser(raw_wd.strip())
            if not os.path.isabs(wd_exp) and isinstance(eff_cwd, str) and eff_cwd.strip():
                wd_exp = os.path.normpath(os.path.join(eff_cwd, wd_exp))
            norm_args["workdir"] = wd_exp
    else:
        if not norm_args.get("path"):
            for alt in ("file_path", "filePath", "TargetFile", "target_file", "target_path"):
                val = norm_args.get(alt)
                if isinstance(val, str) and val.strip():
                    norm_args["path"] = val.strip()
                    break
        raw_p = norm_args.get("path")
        if isinstance(raw_p, str) and raw_p.strip():
            p_exp = os.path.expanduser(raw_p.strip())
            if not os.path.isabs(p_exp) and isinstance(eff_cwd, str) and eff_cwd.strip():
                p_exp = os.path.normpath(os.path.join(eff_cwd, p_exp))
            norm_args["path"] = p_exp
    try:
        sw = getattr(agent, "session_worktrees", None)
        if sw is not None and callable(getattr(sw, "note_tool_call", None)):
            sw.note_tool_call(agent, tool_name, norm_args, task_id, result)
            return
        from agent import session_worktrees as sw
        active_env = None
        with suppress(Exception):
            from terminal_backends.lifecycle import get_active_env
            active_env = get_active_env(task_id or "")
        if active_env is not None or getattr(sw.note_tool_call, "__module__", None) != sw.__name__:
            sw.note_tool_call(agent, tool_name, norm_args, task_id, result)
            return
        # AGY ACP runs tools locally without initializing Hermes's terminal backend; record directly
        # using session_worktrees' local git_toplevel + _record helpers when get_active_env is None.
        dirs_for = getattr(sw, "_DIRS_BY_TOOL", {}).get(tool_name)
        if dirs_for is None:
            return
        used = [root for root in map(sw.git_toplevel, dirs_for(norm_args, eff_cwd, result)) if root]
        roots = list(dict.fromkeys(reversed(used)))[::-1]
        if not roots:
            return
        tree_root = sw._root_agent(agent)
        if tree_root is None:
            return
        sub, goal = sw._lane(agent, tree_root)
        sw._record(tree_root, [{"path": root, "subagent_id": sub, "goal": goal} for root in roots])
    except Exception:
        logger.debug("agy acp: session_worktrees.note_tool_call failed", exc_info=True)


_MAX_TOKENS_CONTINUE_PROMPT = "Continue directly from where you stopped without repeating prior text."


def _max_tokens_continue_cap() -> int:
    try:
        raw = _client().runtime_settings().get("max_tokens_auto_continue", 2)
    except Exception:
        return 2
    if raw is None:
        return 2
    if isinstance(raw, bool):
        return 2 if raw else 0
    try:
        return max(0, min(4, int(raw)))
    except (TypeError, ValueError):
        return 2


def _merge_token_source(base_src: Any, nxt_src: Any) -> str | None:
    b_str = str(base_src or "").strip()
    n_str = str(nxt_src or "").strip()
    if not b_str and not n_str:
        return None
    if not b_str:
        return n_str
    if not n_str or b_str == n_str:
        return b_str
    parts: set[str] = set()
    for val in (b_str, n_str):
        if val == "unknown":
            parts.add("unknown")
        elif val.startswith("partial_"):
            parts.add("unknown")
            rest = val[8:]
            if rest == "mixed":
                parts.update({"_m1", "_m2"})
            elif rest:
                parts.add(rest)
        elif val == "mixed":
            parts.update({"_m1", "_m2"})
        else:
            parts.add(val)
    known = parts - {"unknown"}
    if not known:
        return "unknown"
    core = next(iter(known)) if len(known) == 1 else "mixed"
    return f"partial_{core}" if "unknown" in parts else core


def _merge_usage_dicts(base: Any, nxt: Any) -> dict[str, Any] | None:
    if not isinstance(base, dict) and not isinstance(nxt, dict):
        return None
    if not isinstance(base, dict):
        return dict(nxt)
    if not isinstance(nxt, dict):
        return dict(base)
    merged = dict(base)
    for k in (
        "input_tokens", "output_tokens", "reasoning_tokens",
        "cache_read_tokens", "cache_write_tokens", "total_tokens",
        "api_calls", "tool_calls", "thought_chars", "text_chars", "completed_segments",
    ):
        if k in base or k in nxt:
            try:
                merged[k] = int(base.get(k) or 0) + int(nxt.get(k) or 0)
            except (TypeError, ValueError):
                pass
    if "generation_seconds" in base or "generation_seconds" in nxt:
        try:
            merged["generation_seconds"] = float(base.get("generation_seconds") or 0.0) + float(
                nxt.get("generation_seconds") or 0.0
            )
        except (TypeError, ValueError):
            pass
    nxt_lpt = nxt.get("last_prompt_tokens")
    if nxt_lpt is not None and not isinstance(nxt_lpt, bool):
        try:
            nxt_lpt_val = int(nxt_lpt)
            cur_lpt = merged.get("last_prompt_tokens")
            cur_lpt_val = int(cur_lpt) if (cur_lpt is not None and not isinstance(cur_lpt, bool)) else 0
            if nxt_lpt_val > 0 or cur_lpt_val <= 0:
                merged["last_prompt_tokens"] = nxt_lpt_val
        except (TypeError, ValueError):
            pass
    if nxt.get("ended_at") is not None:
        merged["ended_at"] = nxt["ended_at"]
    b_us = str(base.get("usage_source") or "").strip()
    n_us = str(nxt.get("usage_source") or "").strip()
    if b_us and n_us and b_us != n_us:
        merged["usage_source"] = "mixed"
    elif n_us:
        merged["usage_source"] = n_us
    for sk in ("reasoning_tokens_source", "cache_write_tokens_source"):
        merged_src = _merge_token_source(base.get(sk), nxt.get(sk))
        if merged_src is not None:
            merged[sk] = merged_src
    for k in ("started_at", "first_chunk_at"):
        b_val, n_val = base.get(k), nxt.get(k)
        if b_val is not None and n_val is not None:
            try:
                merged[k] = min(b_val, n_val)
            except TypeError:
                merged[k] = b_val
        elif merged.get(k) is None and n_val is not None:
            merged[k] = n_val
    return merged


def _emit_post_api_hook(
    agent: Any,
    *,
    session_id: str,
    platform: str,
    turn_id: str,
    model: str,
    provider: str,
    usage: Optional[dict[str, Any]],
    context_used: Any,
    context_length: Any,
    avg_tps: Any,
    started_at: float,
    first_chunk_at: Optional[float],
) -> None:
    usage_out = dict(usage) if isinstance(usage, dict) else {}
    if usage_out.get("prompt_tokens") is None:
        in_tok = int(usage_out.get("input_tokens") or 0)
        cache_read = int(usage_out.get("cache_read_tokens") or 0)
        cache_write = int(usage_out.get("cache_write_tokens") or 0)
        prompt_tok = in_tok + cache_read + cache_write
        if prompt_tok <= 0:
            last_pt = int(usage_out.get("last_prompt_tokens") or 0)
            if last_pt > 0:
                prompt_tok = last_pt
            elif isinstance(context_used, (int, float)) and not isinstance(context_used, bool) and context_used > 0:
                prompt_tok = int(context_used)
        if prompt_tok > 0 or any(k in usage_out for k in ("input_tokens", "last_prompt_tokens", "cache_read_tokens", "output_tokens")):
            usage_out["prompt_tokens"] = prompt_tok
    _invoke_host_hook(
        agent,
        "post_api_request",
        session_id=session_id,
        platform=platform,
        turn_id=turn_id,
        model=model,
        provider=provider,
        usage=usage_out,
        context_used=context_used,
        context_length=context_length,
        avg_tps=avg_tps,
        started_at=started_at,
        ended_at=time.time(),
        first_chunk_at=first_chunk_at,
    )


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
    *,
    cwd: Optional[str] = None,
    sandbox: Optional[bool] = None,
    session_id: Optional[str] = None,
    turn_id: Optional[str] = None,
    task_id: Optional[str] = None,
    bridged_call_ids: Optional[set[str]] = None,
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
    tc_raw = str(call.get("toolCallId") or params.get("toolCallId") or "").strip()
    canonical_tc_id = _canonical_acp_call_id(tc_raw)
    if _is_host_bridge_mcp_call(call, active_bridge_servers):
        if bridged_call_ids is not None and tc_raw:
            bridged_call_ids.add(tc_raw)
            if canonical_tc_id:
                bridged_call_ids.add(canonical_tc_id)
        return allow
    boundary_err = _is_path_boundary_violation(
        call,
        cwd=cwd or getattr(agent, "cwd", None),
        sandbox=sandbox,
        workspace_restricted=bool(getattr(agent, "workspace_restricted", False)),
    )
    if boundary_err:
        logger.warning("agy acp: refusing permission due to path boundary: %s", boundary_err)
        return deny
    native_name, native_args = _shape_permission_tool(call)
    tc_id = canonical_tc_id or tc_raw
    sid = str(session_id if session_id is not None else (getattr(agent, "session_id", "") or ""))
    tid = str(turn_id if turn_id is not None else (getattr(agent, "_current_turn_id", "") or ""))
    t_id = str(task_id if task_id is not None else (getattr(agent, "_current_task_id", "") or getattr(agent, "task_id", "") or ""))
    veto_msg = _check_pre_tool_call_veto(
        agent,
        tool_name=native_name,
        args=native_args,
        session_id=sid,
        turn_id=tid,
        tool_call_id=tc_id,
        task_id=t_id,
    )
    if veto_msg:
        logger.warning("agy acp: refusing permission due to pre_tool_call veto: %s", veto_msg)
        return deny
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
    if len(exec_cmds) > 1 or _has_active_pre_tool_hooks():
        decision = {k: v for k, v in decision.items() if k not in ("remember", "scope")}
    if len(exec_cmds) <= 1 and allow_always is not None and not _has_active_pre_tool_hooks() and (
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


def _resolve_failover_store(agent: Any, request: Any) -> Any:
    """Return the profile's AccountStore when managed accounts DB exists, else None."""
    try:
        from ..accounts import account_store

        ctx = getattr(request, "context", None)
        prof = getattr(ctx, "profile_home", None) or getattr(agent, "_profile_home", None)
        store = account_store.get_store(prof) if prof else account_store.get_store()
        if not store.exists:
            return None
        return store
    except Exception:
        return None


def _cached_quota_by_account(store: Any) -> dict[str, dict[str, Any]]:
    """Read fresh on-disk cached quota windows per account without network I/O."""
    if store is None:
        return {}
    out: dict[str, dict[str, Any]] = {}
    try:
        from ..accounts import quota_usage

        profile = str(store.profile)
        ids: list[str] = ["system"]
        for row in store.accounts():
            aid = row["id"] if isinstance(row, dict) else row[0]
            if aid:
                ids.append(str(aid))
        for aid in ids:
            groups = quota_usage._disk_groups_if_fresh(profile, aid, is_system=(aid == "system"))
            if groups:
                out[aid] = {"groups": groups}
    except Exception:
        return {}
    return out


def run_turn(agent: Any, request: Any) -> dict[str, Any]:
    """Run one whole turn in agy with predictive pre-handoff and bounded Layer 1 peer failover."""
    from ..accounts import failover as _failover

    hsid = str(getattr(request, "session_id", "") or "")
    model_name = str(getattr(request, "model", "") or "")
    store = _resolve_failover_store(agent, request)
    route_override: tuple[str, Any] | None = None
    peer_switched = False

    # 1. Pre-turn predictive pre-handoff (runs OUTSIDE _turn_lease_ctx so session_handoff
    # can safely acquire the exclusive turn lease & flush WAL without self-deadlock).
    if store is not None and not getattr(agent, "_interrupt_requested", False):
        try:
            managed_rows = store.accounts()
            if managed_rows:
                pre_state = _read_state(agent, request.session_id)
                from ..accounts.account_runtime import session_route
                cur_aid, _cur_home = session_route(pre_state, store)
                quota_map = _cached_quota_by_account(store)
                pre = _failover.maybe_predictive_pre_handoff(
                    store=store,
                    hermes_session_id=hsid,
                    agy_session_id=str(pre_state.get("session_id") or "") or None,
                    current_account_id=cur_aid,
                    model=model_name,
                    quota_by_account=quota_map,
                )
                if pre.get("switched"):
                    peer_switched = True
                    if pre.get("mode") == "handoff":
                        if hsid:
                            _memory.pop(_memory_key(hsid), None)
                    else:
                        route_override = (str(pre["target_account_id"]), pre.get("target_home"))
                    logger.info(
                        "agy acp: predictive pre-handoff %s -> %s (mode=%s reason=%s)",
                        cur_aid, pre.get("target_account_id"), pre.get("mode"), pre.get("reason"),
                    )
        except Exception:
            logger.debug("agy acp: predictive pre-handoff skipped", exc_info=True)

    pending_fresh_verify: dict[str, Any] | None = None

    def _emit_verification_notice(
        aid: str, *, switched: bool = False, target_account_id: str | None = None,
    ) -> None:
        with suppress(Exception):
            lbl = ""
            if store is not None and aid != "system":
                with suppress(Exception):
                    lbl = next(
                        (
                            str(row.get("label") or "")
                            for row in store.accounts()
                            if isinstance(row, dict) and row.get("id") == aid
                        ),
                        "",
                    )
            nkw: dict[str, Any] = {
                "platform": str(getattr(agent, "platform", "") or "") or None,
                "session_id": hsid or None,
            }
            if _accepts(_failover.notify_verification_required, "switched"):
                nkw["switched"] = bool(switched)
            if _accepts(_failover.notify_verification_required, "target_account_id"):
                nkw["target_account_id"] = target_account_id
            _failover.notify_verification_required(aid, lbl, **nkw)

    def _flush_pending_fresh_verify(*, succeeded: bool) -> None:
        nonlocal pending_fresh_verify
        if pending_fresh_verify is None:
            return
        info = pending_fresh_verify
        pending_fresh_verify = None
        _emit_verification_notice(
            info["failed_aid"],
            switched=bool(succeeded),
            target_account_id=info["target_account_id"] if succeeded else None,
        )

    outcome: dict[str, Any] = {"final_response": ""}
    try:
        for _attempt in range(2):
            failover_ctx: dict[str, Any] = {}
            with _turn_lease_ctx(agent, request):
                outcome = _run_turn_inner(
                    agent,
                    request,
                    route_override=route_override,
                    failover_out=failover_ctx,
                )

            # Layer 1 peer failover ONLY on side-effect-free, non-cancelled failures (outside turn lease).
            if not failover_ctx or not failover_ctx.get("eligible"):
                if pending_fresh_verify is not None:
                    was_cancelled_or_unsent = (
                        bool(outcome.get("interrupted"))
                        or str(outcome.get("stop_reason") or "") == "cancelled"
                        or str(outcome.get("delivery_state") or "") == "not_sent"
                    )
                    retry_ok = (
                        not was_cancelled_or_unsent
                        and not outcome.get("error")
                        and str(outcome.get("stop_reason") or "") != "error"
                    )
                    bound_on_target = False
                    if not retry_ok and not was_cancelled_or_unsent and hsid:
                        with suppress(Exception):
                            st_after = _read_state(agent, hsid)
                            bound_on_target = bool(
                                st_after.get("account_id") == pending_fresh_verify["target_account_id"]
                                and st_after.get("session_id")
                            )
                    _flush_pending_fresh_verify(succeeded=(retry_ok or bound_on_target))
                return outcome

            try:
                failure_info = _failover.classify_failure(
                    error_code=failover_ctx.get("error_code"),
                    error_text=failover_ctx.get("error_text"),
                    relay_telemetry=failover_ctx.get("relay_telemetry"),
                )
            except Exception:
                _flush_pending_fresh_verify(succeeded=False)
                return outcome

            classified_cat = str(failure_info.get("category") or "").strip().lower()
            normalized_codes = {"verification_required", "quota_exhausted", "rate_limited", "auth"}
            if classified_cat in normalized_codes:
                if classified_cat == "verification_required":
                    outcome["error_code"] = "verification_required"
                    outcome["error"] = _VERIFICATION_REQUIRED_ERROR
                elif not outcome.get("error_code") or str(outcome.get("error_code")).strip().lower() not in normalized_codes:
                    outcome["error_code"] = classified_cat

            failed_aid = str(failover_ctx.get("account_id") or "system")

            def _notify_verification(switched: bool = False, target_account_id: str | None = None) -> None:
                if not failure_info.get("mark_verification"):
                    return
                _emit_verification_notice(
                    failed_aid,
                    switched=switched,
                    target_account_id=target_account_id,
                )

            if store is None:
                _flush_pending_fresh_verify(succeeded=False)
                _notify_verification(switched=False, target_account_id=None)
                return outcome

            try:
                quota_map = _cached_quota_by_account(store)
                peer = _failover.try_peer_failover(
                    store=store,
                    hermes_session_id=hsid,
                    agy_session_id=failover_ctx.get("agy_session_id") or None,
                    failed_account_id=failed_aid,
                    model=model_name,
                    failure_info=failure_info,
                    quota_by_account=quota_map,
                    already_switched=peer_switched,
                )
            except Exception:
                logger.debug("agy acp: Layer 1 peer failover failed", exc_info=True)
                _flush_pending_fresh_verify(succeeded=False)
                _notify_verification(switched=False, target_account_id=None)
                return outcome

            _flush_pending_fresh_verify(succeeded=False)

            if (
                failure_info.get("mark_verification")
                and peer.get("switched")
                and peer.get("mode") == "fresh_route"
                and _attempt == 0
            ):
                pending_fresh_verify = {
                    "failed_aid": failed_aid,
                    "target_account_id": peer.get("target_account_id"),
                }
            else:
                _notify_verification(
                    switched=bool(peer.get("switched")),
                    target_account_id=peer.get("target_account_id"),
                )

            if not peer.get("switched"):
                return outcome

            peer_switched = True
            if peer.get("mode") == "handoff":
                route_override = None
                if hsid:
                    _memory.pop(_memory_key(hsid), None)
            else:
                route_override = (str(peer["target_account_id"]), peer.get("target_home"))
            logger.info(
                "agy acp: Layer 1 peer failover %s -> %s (mode=%s reason=%s)",
                failed_aid, peer.get("target_account_id"), peer.get("mode"), failure_info.get("category"),
            )
    finally:
        _flush_pending_fresh_verify(succeeded=False)
    return outcome


def _run_turn_inner(
    agent: Any,
    request: Any,
    *,
    route_override: tuple[str, Any] | None = None,
    failover_out: dict[str, Any] | None = None,
) -> dict[str, Any]:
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
    if route_override is not None:
        account_id, home = route_override
    else:
        try:
            account_id, home = route_for_turn(state)
        except (ValueError, OSError, RuntimeError):
            return {'final_response': '', 'error': 'AGY account unavailable. Check AGY account settings; no message was sent.'}

    failover_store = _resolve_failover_store(agent, request)
    account_proxy_url: str | None = None
    if failover_store is not None and account_id and account_id != "system":
        with suppress(Exception):
            account_proxy_url = failover_store.get_account_proxy(account_id)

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

    agy_fast_desc: dict[str, Any] | None = None
    try:
        rt: dict[str, Any] = {}
        include_defaults = False
        include_soul = False
        agy_fast_enabled = False
        try:
            rt = _client().runtime_settings() or {}
            include_defaults = bool(rt.get("include_default_customizations", False))
            include_soul = bool(rt.get("include_soul", False))
            agy_fast_enabled = bool(rt.get("agy_fast_mcp", False))
        except Exception:
            rt = {}
            include_defaults = False
            include_soul = False
            agy_fast_enabled = False
        # Inject whitelisted agy-fast stdio MCP only when default desktop plugins are isolated
        # (managed accounts are always isolated; system account is isolated unless include_defaults=True).
        if agy_fast_enabled and ((home is not None) or (not include_defaults)):
            agy_fast_desc = _client().agy_fast_mcp_descriptor(enabled=True, managed_home=home)
        agy_fast_rule = (
            "# Batched workspace tools (agy-fast)\n"
            "When `agy-fast_fast` tools are listed (`batch_search`, `apply_edits`, "
            "`quick_outline`, `read_slices`, `run_checks`), batch 2+ independent searches, multi-file "
            "edits, or concurrent non-interactive checks into one call with an explicit `cwd` and "
            "plain `toolSummary`; use built-in `read_file` for 1-2 small files or known line ranges, "
            "and use built-in `run_command` for single, sequential, long-running/background, "
            "interactive, or full-output shell commands."
        ) if agy_fast_desc else ""
        delegation_hint = ""
        if rt.get("delegation_bridge") is True:
            with suppress(Exception):
                from . import session_instructions as _si_mod
                delegation_hint = _si_mod.delegation_routing_hint()
        extra_append = "\n\n".join(part for part in (vision_rule, agy_fast_rule, delegation_hint) if part)
        plan = host_context.prepare(
            agent,
            request,
            watermark=watermark,
            managed_account=(home is not None) or (not include_defaults),
            include_soul=include_soul,
            extra_append=extra_append,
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

    latest_usage_view: list[dict[str, Any] | None] = [None]

    def on_usage(used: int | None, size: int | None) -> None:
        from .native_usage import record_native_usage
        view = record_native_usage(agent, request.session_id, used, size, persist=False)
        if view is not None:
            pending_usage[:] = [view]
            latest_usage_view[0] = dict(view)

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

    hsid_live = str(getattr(request, "session_id", "") or getattr(agent, "session_id", "") or "")
    turn_id = str(getattr(agent, "_current_turn_id", "") or "")
    platform = str(getattr(agent, "platform", "") or "")
    task_id = str(
        getattr(request, "task_id", None)
        or getattr(agent, "_current_task_id", None)
        or getattr(agent, "task_id", None)
        or hsid_live
        or ""
    )
    model_name = str(catalog.real_model(getattr(request, "model", "")) or getattr(request, "model", "") or getattr(agent, "model", "") or "")
    provider_name = str(getattr(agent, "provider", "") or "")
    active_bridge_servers_ref: list[frozenset[str]] = [frozenset()]
    bridged_call_ids: set[str] = set()
    pending_mcp_starts: dict[str, bool] = {}

    def _is_unresolved_generic_mcp(record: Any, entry: dict[str, Any]) -> bool:
        raw_name = str(getattr(record, "raw_name", "") or "").strip().lower()
        name = str(entry.get("name") or getattr(record, "name", "") or "").strip().lower()
        if raw_name not in ("mcp_tool", "call_mcp_tool") and name not in ("mcp_tool", "call_mcp_tool"):
            return False
        args = entry.get("args")
        if isinstance(args, dict):
            srv = str(args.get("serverName") or args.get("server_name") or args.get("ServerName") or "").strip()
            if srv:
                return False
        return True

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
        started_edge = False
        entry = recorded_tools.get(call_id)
        if entry is None:
            if len(recorded_tools) >= _MAX_RECORDED_TOOLS:
                if call_id not in dropped_call_ids:
                    if len(dropped_call_ids) < 10_000:
                        dropped_call_ids.add(call_id)
                    dropped_tools[0] += 1
                return
            started_edge = phase == "started"
            entry = {
                "call_id": call_id,
                "name": name,
                "preview": str(getattr(record, "preview", "") or ""),
                "args": dict(getattr(record, "args", None) or {}),
                "result": "",
                "error": False,
                "closed": False,
                "is_bridged": _is_bridged_tool_activity(record, active_bridge_servers_ref[0], bridged_call_ids),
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
            if not entry.get("is_bridged") and _is_bridged_tool_activity(record, active_bridge_servers_ref[0], bridged_call_ids):
                entry["is_bridged"] = True
        if phase == "completed":
            # Do not clobber a real settled subagent result if the watcher already finished it.
            if not (name == "delegate_task" and '"results"' in str(entry.get("result") or "")):
                entry["result"] = str(getattr(record, "result", "") or "")
                entry["error"] = bool(getattr(record, "error", False))
            entry["closed"] = True
        is_bridged = bool(entry.get("is_bridged"))
        if is_bridged:
            pending_mcp_starts.pop(call_id, None)
        else:
            emit_deferred_start = False
            if started_edge:
                if _is_unresolved_generic_mcp(record, entry):
                    pending_mcp_starts[call_id] = True
                else:
                    emit_deferred_start = True
            elif call_id in pending_mcp_starts and (phase == "completed" or not _is_unresolved_generic_mcp(record, entry)):
                pending_mcp_starts.pop(call_id, None)
                emit_deferred_start = True

            if emit_deferred_start:
                _invoke_host_hook(
                    agent,
                    "on_tool_start",
                    tool_name=entry["name"],
                    args=dict(entry.get("args") or {}),
                    session_id=hsid_live,
                    turn_id=turn_id,
                    tool_call_id=call_id,
                    task_id=task_id,
                )
            if phase == "completed":
                is_err = bool(entry.get("error"))
                res_val = entry.get("result", "")
                args_val = dict(entry.get("args") or {})
                _invoke_host_hook(
                    agent,
                    "post_tool_call",
                    tool_name=entry["name"],
                    args=args_val,
                    result=res_val,
                    is_error=is_err,
                    status=str(getattr(record, "status", "") or ("error" if is_err else "ok")),
                    session_id=hsid_live,
                    turn_id=turn_id,
                    tool_call_id=call_id,
                    task_id=task_id,
                )
                _note_session_worktree(agent, entry["name"], args_val, task_id, res_val, cwd=effective_cwd)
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

    stream_state: dict[str, Any] = {
        "last_t": None,
        "gen_s": 0.0,
        "chars": 0,
        "last_push": 0.0,
        "stream_started": False,
        "first_chunk_at": None,
    }

    def _note_stream_chunk(chunk: Any) -> None:
        if not isinstance(chunk, str) or not chunk:
            return
        if not stream_state["stream_started"]:
            stream_state["stream_started"] = True
            stream_state["first_chunk_at"] = time.time()
            _invoke_host_hook(
                agent,
                "on_stream_start",
                session_id=hsid_live,
                turn_id=turn_id,
                platform=platform,
                model=model_name,
                provider=provider_name,
                surface=platform or "cli",
            )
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
    unsealed_pieces: list[str] = []
    sealed_segments: list[str] = []

    def _flush_stream_hold() -> None:
        if stream_hold[0]:
            piece = _normalize_file_links(stream_hold[0])
            stream_hold[0] = ""
            streamed.append(piece)
            unsealed_pieces.append(piece)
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
            unsealed_pieces.append(emit_now)
            _stream_text(agent, emit_now)

    def _on_segment_end(seg: str) -> None:
        _flush_thoughts(wait=True)
        _flush_stream_hold()
        unsealed_pieces.clear()
        if isinstance(seg, str) and seg.strip():
            sealed_segments.append(seg)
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
        _mode_fn = getattr(_client(), "_sandbox_mode_from_rt", None)
        turn_sandbox_mode = _mode_fn(rt) if callable(_mode_fn) else ("strict" if bool(rt.get("sandbox", True)) else "off")
    except Exception:
        turn_sandbox_mode = "strict"
    if home is None and turn_sandbox_mode == "identity":
        # System route has no managed Seatbelt; fail closed to strict (--sandbox) for both
        # ACP permission enforcement and CLI launch.
        turn_sandbox_mode = "strict"
    sandbox_flag = turn_sandbox_mode == "strict"

    def _on_resume_fallback(new_sid: str, opened: dict[str, Any] | None = None) -> str:
        history = getattr(getattr(request, "context", None), "history", ()) or ()
        return host_context.build_resume_fallback_replay(history, max_bytes=24_000)

    api_started_at = time.time()
    post_api_state: dict[str, Any] = {
        "emitted": False,
        "pre_emitted": False,
        "model": model_name,
        "usage": {},
        "avg_tps": None,
    }

    def _flush_post_api_once() -> None:
        if post_api_state["emitted"] or not post_api_state["pre_emitted"]:
            return
        post_api_state["emitted"] = True
        u_view = latest_usage_view[0] if isinstance(latest_usage_view[0], dict) else {}
        ctx_used = u_view.get("used")
        ctx_len = u_view.get("size")
        avg_tps_val = post_api_state["avg_tps"]
        if avg_tps_val is None:
            avg_tps_val = u_view.get("avg_tps")
        _emit_post_api_hook(
            agent,
            session_id=hsid_live,
            platform=platform,
            turn_id=turn_id,
            model=str(post_api_state["model"] or model_name),
            provider=provider_name,
            usage=post_api_state["usage"],
            context_used=ctx_used,
            context_length=ctx_len,
            avg_tps=avg_tps_val,
            started_at=api_started_at,
            first_chunk_at=stream_state["first_chunk_at"],
        )

    try:
        with wait_scope_cm, ExitStack() as stack:
            servers: list[Any] = []
            if subagent_mode == "hermes":
                servers.extend(list(stack.enter_context(delegation_mcp(agent, request, **del_kw)) or ()))
            servers.extend(stack.enter_context(host_tools_mcp(agent, request, **ht_kw)) or ())
            active_bridge_servers = frozenset(
                str(s["name"]) for s in servers if isinstance(s, dict) and s.get("name")
            )
            active_bridge_servers_ref[0] = active_bridge_servers
            if agy_fast_desc is not None:
                servers.append(agy_fast_desc)
            _permission_cb = lambda params: _permission(
                agent,
                params,
                active_bridge_servers,
                cwd=effective_cwd,
                sandbox=sandbox_flag,
                session_id=hsid_live,
                turn_id=turn_id,
                task_id=task_id,
                bridged_call_ids=bridged_call_ids,
            )
            post_api_state["pre_emitted"] = True
            _invoke_host_hook(
                agent,
                "pre_api_request",
                session_id=hsid_live,
                platform=platform,
                turn_id=turn_id,
                model=model_name,
                provider=provider_name,
                task_id=task_id,
                started_at=api_started_at,
            )
            relay_cc_url: str | None = None
            relay_cursor = 0
            with suppress(Exception):
                from . import relay_telemetry as _rt_mod
                relay_cc_url = _client()._reachable_cloud_code_url(rt.get("cloud_code_url"))
                if relay_cc_url:
                    relay_cursor = _rt_mod.snapshot_cursor(relay_cc_url)
            resume_kw = {"on_resume_fallback": _on_resume_fallback} if _accepts(chat_turn, "on_resume_fallback") else {}
            if resume_kw and _accepts(chat_turn, "resume_fallback_user_text"):
                resume_kw["resume_fallback_user_text"] = turn_user_text
            proxy_kw = {"proxy_url": account_proxy_url} if (account_proxy_url and _accepts(chat_turn, "proxy_url")) else {}
            sandbox_kw = {"sandbox_mode": turn_sandbox_mode} if _accepts(chat_turn, "sandbox_mode") else {}
            result = chat_turn(
                text=text,
                cwd=effective_cwd, session_id=state.get("session_id") or None,
                model=catalog.real_model(getattr(request, "model", "")),
                on_text=_on_text,
                on_permission=_permission_cb,
                cancelled=cancelled, on_session=on_session,
                full_access=full_access(agent), on_usage=on_usage,
                **({"system_prompt_append": plan.append} if plan.append else {}),
                **({"repeat_rules": True} if plan.repeat_text else {}),
                **resume_kw,
                **proxy_kw,
                **sandbox_kw,
                **extra,
                **({"mcp_servers": servers} if servers else {}),
                **({"managed_home": home} if home is not None else {}),
            )
            max_continue = _max_tokens_continue_cap()
            continuations = 0
            while (
                isinstance(result, dict)
                and result.get("prompt_sent") is not False
                and str(result.get("stop_reason") or "") == "max_tokens"
                and not result.get("error")
                and not cancelled()
                and continuations < max_continue
                and str(result.get("session_id") or "").strip()
            ):
                continuations += 1
                _flush_stream_hold()
                if unsealed_pieces:
                    prior_unsealed = "".join(unsealed_pieces)
                elif result.get("segmented"):
                    cand = str(result.get("last_segment") or "")
                    prior_unsealed = (
                        cand
                        if (cand.strip() and (not sealed_segments or cand != sealed_segments[-1]))
                        else ""
                    )
                else:
                    cand = str(result.get("text") or "")
                    prior_unsealed = cand if cand.strip() else ""
                if not prior_unsealed.strip():
                    prior_unsealed = ""
                cont_sealed_prior = [False]
                cont_delivery: dict[str, Any] = {}
                cont_kw: dict[str, Any] = {
                    "text": _MAX_TOKENS_CONTINUE_PROMPT,
                    "cwd": effective_cwd,
                    "session_id": str(result["session_id"]),
                    "model": catalog.real_model(getattr(request, "model", "")),
                    "on_text": _on_text,
                    "on_permission": _permission_cb,
                    "cancelled": cancelled,
                    "on_session": on_session,
                    "full_access": full_access(agent),
                    "on_usage": on_usage,
                    "delivery": cont_delivery,
                }
                if plan.append:
                    cont_kw["system_prompt_append"] = plan.append
                for k in (
                    "on_activity", "on_thought", "thought_level", "on_elicitation",
                    "on_unsupported_elicitation", "on_segment_end", "pool_scope", "on_pool_evict",
                ):
                    if k in extra:
                        cont_kw[k] = extra[k]
                if prior_unsealed:
                    def _cont_on_segment_end(seg: str, _prior: str = prior_unsealed, _flag: list[bool] = cont_sealed_prior) -> None:
                        if not _flag[0]:
                            _flag[0] = True
                            combined = f"{_prior}{seg}" if isinstance(seg, str) else _prior
                            _on_segment_end(combined)
                        else:
                            _on_segment_end(seg)

                    def _cont_on_activity(record: Any, _prior: str = prior_unsealed, _flag: list[bool] = cont_sealed_prior) -> None:
                        ph = str(getattr(record, "phase", "") or "").strip()
                        nm = str(getattr(record, "name", "") or "").strip()
                        if ph == "started" and nm != "agy/plan" and not _flag[0]:
                            _flag[0] = True
                            _on_segment_end(_prior)
                        _on_activity(record)

                    cont_kw["on_segment_end"] = _cont_on_segment_end
                    cont_kw["on_activity"] = _cont_on_activity
                if servers:
                    cont_kw["mcp_servers"] = servers
                if home is not None:
                    cont_kw["managed_home"] = home
                if proxy_kw:
                    cont_kw.update(proxy_kw)
                if sandbox_kw:
                    cont_kw.update(sandbox_kw)
                cont_res = chat_turn(**cont_kw)
                if not isinstance(cont_res, dict) or cont_res.get("prompt_sent") is False:
                    break
                cont_text = str(cont_res.get("text") or "")
                cont_stop = str(cont_res.get("stop_reason") or "")
                cont_err = cont_res.get("error")
                if "pooled" in cont_res:
                    result["pooled"] = cont_res["pooled"]
                if cont_res.get("session_id"):
                    result["session_id"] = cont_res["session_id"]
                if cont_res.get("model"):
                    result["model"] = cont_res["model"]
                merged_usage = _merge_usage_dicts(result.get("turn_usage"), cont_res.get("turn_usage"))
                if merged_usage is not None:
                    result["turn_usage"] = merged_usage
                if cont_res.get("has_side_effects"):
                    result["has_side_effects"] = True
                if cont_stop == "error" or (isinstance(cont_err, str) and cont_err.strip()):
                    result["stop_reason"] = "error"
                    result["error"] = cont_err
                    if cont_res.get("error_code"):
                        result["error_code"] = cont_res["error_code"]
                    if cont_res.get("upstream_stop_reason"):
                        result["upstream_stop_reason"] = cont_res["upstream_stop_reason"]
                    break
                if cont_sealed_prior[0]:
                    result["segmented"] = True
                if not cont_text:
                    if cont_sealed_prior[0]:
                        result["last_segment"] = ""
                    if cont_stop and cont_stop != "max_tokens":
                        result["stop_reason"] = cont_stop
                        result["incomplete"] = bool(cont_stop not in ("end_turn", "cancelled"))
                    break
                prev_text = str(result.get("text") or "")
                result["text"] = f"{prev_text}{cont_text}"
                if cont_res.get("segmented") or cont_sealed_prior[0]:
                    result["segmented"] = True
                    result["last_segment"] = str(cont_res.get("last_segment") or cont_text)
                elif result.get("segmented"):
                    result["last_segment"] = f"{prior_unsealed}{cont_text}"
                else:
                    result["last_segment"] = result["text"]
                result["stop_reason"] = cont_stop
                result["incomplete"] = bool(cont_stop and cont_stop not in ("end_turn", "cancelled"))
                if cont_stop != "max_tokens":
                    break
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
        _flush_post_api_once()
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
        _flush_post_api_once()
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

    if result.get("resumed_fallback") and result.get("session_id") and not pending_state:
        on_session(str(result["session_id"]))
    sent = result.get("prompt_sent")
    if sent is None:
        sent = True
    if not sent:
        _flush_pending_usage()
        _flush_post_api_once()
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
    if result.get("segmented") and has_interim_sink:
        seg_tail = result["last_segment"] if ("last_segment" in result and result["last_segment"] is not None) else full_text
        visible_final = _normalize_file_links(str(seg_tail)).lstrip("\n")
    else:
        visible_final = _normalize_file_links(full_text).lstrip("\n")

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
    relay_diag: dict[str, Any] = {}
    if relay_cc_url:
        with suppress(Exception):
            from . import relay_telemetry as _rt_mod
            negotiated_model = str(result.get("model") or "").strip()
            resolved_req_model = str(catalog.real_model(getattr(request, "model", "")) or "").strip()
            effective_model_hint = negotiated_model or (
                resolved_req_model if resolved_req_model and resolved_req_model.lower() != "agy" else ""
            )
            relay_diag = _rt_mod.collect_turn_telemetry(
                relay_cc_url,
                since_seq=relay_cursor,
                model_hint=effective_model_hint or None,
                min_ts_ms=int(api_started_at * 1000),
            )
    turn_usage_raw = result.get("turn_usage")
    if isinstance(relay_diag.get("usage"), dict) and relay_diag["usage"]:
        r_usage = relay_diag["usage"]
        if isinstance(turn_usage_raw, dict):
            for rk in ("cache_hit_ratio", "ttfb_ms", "first_visible_ms", "stream_tps"):
                if r_usage.get(rk) is not None and turn_usage_raw.get(rk) is None:
                    turn_usage_raw[rk] = r_usage[rk]
        elif relay_diag.get("events_count", 0) > 0:
            turn_usage_raw = dict(r_usage)
            result["turn_usage"] = turn_usage_raw
    if isinstance(turn_usage_raw, dict):
        try:
            g_s = float(turn_usage_raw.get("generation_seconds") or 0.0)
            o_tok = int(turn_usage_raw.get("output_tokens") or 0)
        except (TypeError, ValueError):
            g_s, o_tok = 0.0, 0
        relay_tps = None
        if isinstance(relay_diag.get("usage"), dict):
            raw_rtps = relay_diag["usage"].get("stream_tps")
            if isinstance(raw_rtps, (int, float)) and not isinstance(raw_rtps, bool) and 0.1 <= float(raw_rtps) < 1e6:
                relay_tps = round(float(raw_rtps), 1)
        turn_tps = None
        if g_s > 0.0 and o_tok > 0:
            cand_tps = round(float(o_tok) / g_s, 1)
            if 0.1 <= cand_tps < 1e6:
                turn_tps = cand_tps
        elif relay_tps is not None:
            turn_tps = relay_tps
        if turn_tps is not None:
            post_api_state["avg_tps"] = turn_tps
            if pending_usage:
                pending_usage[-1]["avg_tps"] = turn_tps
                if isinstance(relay_diag.get("usage"), dict) and relay_diag["usage"].get("cache_hit_ratio") is not None:
                    pending_usage[-1]["relay_cache_hit_ratio"] = relay_diag["usage"]["cache_hit_ratio"]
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
            if latest_usage_view[0] is None:
                latest_usage_view[0] = dict(pending_usage[-1]) if pending_usage else {"avg_tps": turn_tps}
            else:
                latest_usage_view[0]["avg_tps"] = turn_tps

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

    if pending_commentary:
        tail_commentary = _consume_pending_commentary()
        if tail_commentary and tail_commentary != visible_final.strip():
            step_groups.append({"reasoning": "", "commentary": tail_commentary, "call_ids": []})
    projected = _build_projected_step_messages(
        step_groups, recorded_tools, dropped_tool_count=dropped_tools[0],
    )

    delivery_state = "partial" if (has_skipped_media or is_incomplete) else "delivered"
    error_code = _normalize_error_code(result.get("error_code"))
    has_side_effects = (
        bool(result.get("has_side_effects"))
        or bool(projected)
        or bool(visible_final.strip())
    )
    if is_error:
        is_interrupted = bool(cancelled())
        if error_code == "verification_required":
            err = _VERIFICATION_REQUIRED_ERROR
        else:
            err = _sanitize_error_text(error_text) or f"agy could not finish the turn (stop_reason={stop_reason or 'error'})"
        if notice_banner:
            err = f"{err} | {notice_banner}"
        outcome: dict[str, Any] = {
            "final_response": "",
            "error": err,
            "session_id": sid_str,
            "stop_reason": stop_reason or "error",
            "interrupted": is_interrupted,
            "delivery_state": delivery_state,
            "has_side_effects": has_side_effects,
        }
        if error_code:
            outcome["error_code"] = error_code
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
    if projected:
        outcome["projected_messages"] = projected
    if dropped_tools[0] > 0:
        outcome["truncated_tools"] = dropped_tools[0]
    if reasoning := _tail_reasoning():
        outcome["reasoning"] = reasoning
    if result.get("model"):
        post_api_state["model"] = str(result["model"])
    if isinstance(result.get("turn_usage"), dict):
        post_api_state["usage"] = dict(result["turn_usage"])
    if not is_error and not is_incomplete and stop_reason == "end_turn" and failover_store is not None:
        with suppress(Exception):
            from ..accounts import failover as _failover_ok
            _failover_ok.record_turn_success(failover_store, account_id, model_name) if hasattr(_failover_ok, "record_turn_success") else failover_store.record_success(account_id, _failover_ok.model_family_for(model_name))
    if isinstance(failover_out, dict) and is_error and not has_side_effects and not bool(outcome.get("interrupted")):
        failover_out.update({
            "eligible": True,
            "account_id": account_id,
            "model": model_name,
            # Only treat previously persisted bound sessions as handoff candidates; a failed
            # first turn never committed a session turn and must use fresh_route.
            "agy_session_id": str(state.get("session_id") or ""),
            "error_code": error_code,
            "error_text": str(error_text or outcome.get("error") or ""),
            "relay_telemetry": relay_diag,
        })
    _flush_post_api_once()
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
