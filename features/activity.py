"""ACP tool/plan updates -> Hermes' native structured activity, sanitized and de-duplicated.

The CLI runs its own tools; ACP reports them as ``session/update`` frames
(``tool_call``, ``tool_call_update``, ``plan``). Hermes' display seams expect the shapes its own
tool loop emits (``tool_progress_callback`` / ``tool_start_callback`` / ``tool_complete_callback``)
and its activity clock (``_touch_activity``) feeds the turn-liveness watchdog and the durable
session-activity row. This module translates ACP tool frames into Hermes native tool names,
argument schemas, and result JSON envelopes so Desktop renders rich native cards (code previews,
terminal transcripts, unified diffs, search results, todo progress) instead of opaque ``agy/other``.

Two hard rules remain intact:
- **Nothing secret leaks.** Every string (single-line previews and multiline bodies/diffs) is
  control-stripped, token-redacted, and length-capped before reaching display hooks or history.
- **One event per edge.** ``tool_call_update`` re-sends the whole call, so the projector keeps a
  per-turn id table: a call announces itself once (``tool.started``), only a *changed* preview moves
  it forward (``tool.progress``), and a terminal status closes it exactly once (``tool.completed``).
"""

from __future__ import annotations

import difflib
import hashlib
import json
import logging
import os
import re
import time
from dataclasses import dataclass, field
from typing import Any, Optional

logger = logging.getLogger(__name__)

#: Budgets. They are rendering limits, not protocol limits.
MAX_TITLE = 80
MAX_PREVIEW = 120
MAX_RESULT = 400
MAX_BODY_CHARS = 12_000
MAX_DIFF_CHARS = 12_000
MAX_ARG_CHARS = 240
MAX_COMMAND_CHARS = 2_000
MAX_ACTIVITY_DESC = 120
MAX_TRACKED_CALLS = 1000
MAX_SEEN_CALL_IDS = 4000

TERMINAL_STATUSES = frozenset({"completed", "failed", "cancelled"})
#: ACP tool kinds (``ToolKind``); anything else degrades to ``other``.
KINDS = frozenset({"read", "edit", "delete", "move", "search", "execute", "think", "fetch",
                   "switch_mode", "other"})

_CONTROL = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]")
_DATA_URL = re.compile(r"data:[\w/+.-]+;base64,[A-Za-z0-9+/=]{16,}")
_REDACTIONS: tuple[tuple[re.Pattern[str], str], ...] = (
    (_DATA_URL, "<data>"),
    (re.compile(r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z0-9 ]*PRIVATE KEY-----"), "<private_key>"),
    (re.compile(r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----[\s\S]*"), "<private_key>"),
    (re.compile(r"\b(?:AKIA|ASIA)[0-9A-Z]{16,}\b"), "<key>"),
    (re.compile(r"\bxox[abprs]-[A-Za-z0-9-]{8,}"), "<token>"),
    (re.compile(r"\bya29\.[A-Za-z0-9._-]{10,}"), "<token>"),
    (re.compile(r"\b(?:sk|pk|rk)-[A-Za-z0-9_-]{8,}"), "<key>"),
    (re.compile(r"\b(?:gh[pousr]_|github_pat_)[A-Za-z0-9_]{8,}"), "<token>"),
    (re.compile(r"\bhf_[A-Za-z0-9]{10,}\b"), "<token>"),
    (re.compile(r"\bGOCSPX-[A-Za-z0-9_-]{10,}"), "<token>"),
    (re.compile(r"\bAIza[A-Za-z0-9_-]{10,}"), "<key>"),
    (re.compile(r"\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{4,}"), "<jwt>"),
    (re.compile(r"(?i)\bauthorization\s*:\s*basic\s+[A-Za-z0-9+/=]{4,}"), "Authorization: Basic <redacted>"),
    (re.compile(r"(?i)\bbearer\s+[A-Za-z0-9._~+/-]{8,}"), "bearer <token>"),
    (re.compile(r"([a-zA-Z][a-zA-Z0-9+.-]*://)([^/\s:@\"']+:[^/\s@\"']+@)"), r"\1<redacted>@"),
    (re.compile(r"(?i)\b(mysql|mariadb|mysqldump)\b([^\r\n]*?\s)-p([^\s\"';)}\]]{2,})"), r"\1\2-p<redacted>"),
    (re.compile(r"(?i)(--?(?:api[-_]?key|client[-_]?secret|access[-_]?token|auth[-_]?token|token|secret|password|passwd)\s+)"
                r"(?!<redacted>|<token>|<key>|<jwt>|<data>|<private_key>)(?!-)([^\s\"';)}\]]{4,})"),
     r"\1<redacted>"),
    (re.compile(r"(?i)(?<![A-Za-z0-9_])([\"']?)([A-Za-z0-9_]*(?:key|token|secret|password|passwd|credential|(?:^|_)pass\b)[A-Za-z0-9_]*)(\1\s*[:=]\s*)([\"'])([^\r\n]+?)\4"),
     r"\1\2\3\4<redacted>\4"),
    (re.compile(r"(?i)(?<![A-Za-z0-9_])(?!(?:total|input|output|cache_read|cache_write|max|prompt|completion|reasoning)_tokens\b)"
                r"([A-Za-z0-9_]*(?:key|token|secret|password|passwd|credential|(?:^|_)pass\b)[A-Za-z0-9_]*)(\s*[=:]\s*)"
                r"(?!<redacted>|<token>|<key>|<jwt>|<data>|<private_key>)([^\s\"',;)}\]]{3,})"),
     r"\1\2<redacted>"),
    (re.compile(r"(?<![A-Za-z0-9_])([A-Z][A-Z0-9_]*(?:_KEY|_TOKEN|_SECRET|_PASSWORD|_PASSWD|_PASS|_CREDENTIAL))([ \t]+)"
                r"(?!<redacted>|<token>|<key>|<jwt>|<data>|<private_key>)(?!-)([^\s\"'=:,;)}\]]{8,})"),
     r"\1\2<redacted>"),
)
_CALL_ID = re.compile(r"[^A-Za-z0-9_-]")
_TIMESTAMP_LINE_RE = re.compile(r"(?m)^\s*(?:Created|Completed)\s+At:\s+[^\n]*\n?")
_EXIT_CODE_RE = re.compile(r"(?m)^Command exited with code\s+(-?\d+)\s*$")
_PATH_IN_OUTPUT_RE = re.compile(r"(?:in|at|to)\s+((?:/|[A-Za-z]:[\\/])[^\s,;\"']+)")

_SILENT_FOCUS_TOOLS = frozenset({"update_focus"})
_READ_TOOLS = frozenset({
    "read_file", "view_file", "view_file_outline", "view_code_item", "read_resource",
    "mcp_agy-fast_fast_read_slices", "mcp_agy-fast_fast_quick_outline",
    "fast_read_slices", "fast_quick_outline",
})
_TERMINAL_TOOLS = frozenset({
    "run_command", "command_status", "send_command_input", "manage_task",
    "mcp_agy-fast_fast_run_checks", "fast_run_checks",
})
_SEARCH_TOOLS = frozenset({
    "search_files", "grep_search", "grep", "find_by_name", "codegraph_explore",
    "mcp_codegraph_codegraph_explore", "mcp_agy-fast_fast_batch_search", "fast_batch_search",
})
_EDIT_TOOLS = frozenset({
    "edit_file", "replace_file_content", "multi_replace_file_content",
    "mcp_agy-fast_fast_apply_edits", "fast_apply_edits",
})
_WRITE_TOOLS = frozenset({"write_file", "write_to_file"})
_LIST_TOOLS = frozenset({"list_dir", "list_files", "list_resources"})
_WEB_SEARCH_TOOLS = frozenset({"search_web", "web_search"})
_WEB_EXTRACT_TOOLS = frozenset({"read_url_content", "fetch_url", "web_fetch", "web_extract"})
_TODO_TOOLS = frozenset({"update_steps", "todo", "todo_list"})
_DELEGATE_TOOLS = frozenset({
    "invoke_subagent", "delegate_task", "delegate_run", "delegate_launch", "delegate_result",
    "manage_subagents", "send_message", "run_workflow", "define_subagent",
})
_MEMORY_TOOLS = frozenset({
    "memory", "hindsight_recall", "hindsight_retain", "hindsight_reflect",
    "hindsight_read_core_memory", "hindsight_list_mental_models",
})


@dataclass(frozen=True)
class Activity:
    """One sanitized activity edge for the display/audit seams."""

    phase: str  # "started" | "progress" | "completed" | "plan" | "focus"
    name: str
    preview: str = ""
    status: str = ""
    args: dict[str, Any] = field(default_factory=dict)
    result: str = ""
    error: bool = False
    duration: Optional[float] = None
    call_id: str = ""
    raw_name: str = ""


def redact_secrets(text: str) -> str:
    """Redact API keys, tokens, credentials, private key blocks, and URI passwords."""
    if not text:
        return ""
    out = str(text)
    for pattern, replacement in _REDACTIONS:
        out = pattern.sub(replacement, out)
    return out


def _redact_multiline(text: str) -> str:
    return redact_secrets(_CONTROL.sub(" ", text))


def _bound_multiline(text: str, limit: int = MAX_BODY_CHARS) -> str:
    cleaned = _redact_multiline(text).replace("\r\n", "\n").replace("\r", "\n").strip("\n")
    if limit > 0 and len(cleaned) > limit:
        cut = cleaned.rfind("\n", 0, max(limit - 40, 0))
        cleaned = cleaned[: cut if cut > limit // 2 else limit].rstrip() + "\n… (output truncated)"
    return cleaned


def _strip_timestamps(text: str) -> str:
    return _TIMESTAMP_LINE_RE.sub("", text).strip()


def sanitize(value: Any, limit: int = MAX_PREVIEW) -> str:
    """Control-stripped, whitespace-collapsed, token-redacted, bounded single line."""
    if value is None:
        return ""
    text = _CONTROL.sub(" ", str(value))
    text = " ".join(text.split())
    text = redact_secrets(text)
    if limit > 0 and len(text) > limit:
        text = text[: limit - 1] + "…"
    return text


def _as_int(value: Any) -> Optional[int]:
    if isinstance(value, bool) or value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _join_path(cwd: str, path: str) -> str:
    p = str(path or "").strip()
    if not p:
        return ""
    if os.path.isabs(p) or p.startswith("~") or not cwd:
        return p
    return os.path.join(cwd, p)


def _kind(update: dict) -> str:
    raw = str(update.get("kind") or "").strip().lower()
    return raw if raw in KINDS else "other"


def _raw_input(update: dict) -> Any:
    raw = update.get("rawInput")
    if raw is None:
        raw = update.get("args")
    return raw


_TITLE_RUN_TOOL_RE = re.compile(r"^(?:run|call|use)\s+([A-Za-z0-9_.:/-]+)$", re.IGNORECASE)


def _raw_tool_name(update: dict) -> str:
    name = str(update.get("name") or "").strip().lower()
    if name:
        return name
    title = str(update.get("title") or "").strip()
    m = _TITLE_RUN_TOOL_RE.match(title)
    if m:
        return m.group(1).strip().lower()
    return ""


def _paths(update: dict) -> list[str]:
    out = []
    for location in update.get("locations") or ():
        if isinstance(location, dict) and location.get("path"):
            out.append(str(location["path"]))
    return out


def _extract_mcp_inner(raw_name: str, raw_input: Any) -> tuple[str, dict[str, Any]]:
    if raw_name == "call_mcp_tool" and isinstance(raw_input, dict):
        inner_name = str(raw_input.get("ToolName") or raw_input.get("tool_name") or "").strip().lower()
        inner_args = raw_input.get("Arguments") or raw_input.get("arguments")
        return inner_name, inner_args if isinstance(inner_args, dict) else {}
    return raw_name, raw_input if isinstance(raw_input, dict) else {}


def _extract_server_name(mapping: Any) -> str:
    if not isinstance(mapping, dict):
        return ""
    return str(mapping.get("serverName") or mapping.get("server_name") or mapping.get("ServerName") or "").strip()


def _is_focus_only(raw_name: str, raw_input: Any) -> bool:
    if raw_name in _SILENT_FOCUS_TOOLS:
        return True
    return isinstance(raw_input, dict) and set(raw_input.keys()) == {"focus"}


def _native_tool_name(kind: str, update: dict, raw_input: Any) -> str:
    """Map ACP tool names/kinds/inputs to Hermes native tool names for rich Desktop cards."""
    raw_name = _raw_tool_name(update)
    inner_name, inner_args = _extract_mcp_inner(raw_name, raw_input)

    if inner_name:
        if inner_name in _READ_TOOLS or inner_name.endswith(("_read_slices", "_quick_outline")):
            return "read_file"
        if inner_name in _TERMINAL_TOOLS or inner_name.endswith("_run_checks"):
            return "terminal"
        if inner_name in _SEARCH_TOOLS or inner_name.endswith("_batch_search") or "codegraph" in inner_name:
            return "search_files"
        if inner_name in _WRITE_TOOLS:
            return "write_file"
        if inner_name in _EDIT_TOOLS or inner_name.endswith("_apply_edits"):
            if isinstance(inner_args.get("edits"), list) and inner_args["edits"]:
                if all(isinstance(e, dict) and "create" in e and not e.get("hunks") for e in inner_args["edits"]):
                    return "write_file"
            return "patch"
        if inner_name in _LIST_TOOLS:
            return "list_files"
        if inner_name in _WEB_SEARCH_TOOLS:
            return "web_search"
        if inner_name in _WEB_EXTRACT_TOOLS:
            return "web_extract"
        if inner_name in _TODO_TOOLS:
            return "todo"
        if inner_name in _DELEGATE_TOOLS or "delegate_" in inner_name:
            return "delegate_task"
        if inner_name in _MEMORY_TOOLS or "hindsight" in inner_name:
            return "memory"
        if "session_search" in inner_name:
            return "session_search_recall"
        if inner_name == "vision_analyze" or "vision_analyze" in inner_name:
            return "vision_analyze"
        if inner_name.startswith("browser_"):
            return inner_name

    # Input-shape inference when ACP omits `name` or sends a generic `kind="other"`.
    if isinstance(inner_args, dict):
        if isinstance(inner_args.get("commands"), list) or any(
            k in inner_args for k in ("CommandLine", "command", "cmd")
        ):
            return "terminal"
        if isinstance(inner_args.get("queries"), list):
            return "search_files"
        if isinstance(inner_args.get("edits"), list):
            return "patch"
        if any(k in inner_args for k in ("slices", "lineRanges", "outlines")) or (
            isinstance(inner_args.get("paths"), list) and "pattern" not in inner_args
        ):
            return "read_file"
        if isinstance(inner_args.get("steps"), list) or isinstance(inner_args.get("todos"), list):
            return "todo"
        if "Prompt" in inner_args and ("Role" in inner_args or "TypeName" in inner_args):
            return "delegate_task"

    if kind == "edit":
        title = str(update.get("title") or "").strip().lower()
        if title.startswith("write") or (
            isinstance(inner_args, dict)
            and any(k in inner_args for k in ("Content", "content", "CodeContent"))
            and not any(k in inner_args for k in ("Target", "target", "Replacement", "replacement", "old_string", "oldText"))
        ):
            return "write_file"
        return "patch"
    if kind == "execute":
        return "terminal"
    if kind == "read":
        return "read_file"
    if kind == "search":
        return "search_files"
    if kind == "fetch":
        if isinstance(inner_args, dict) and ("query" in inner_args or "search_term" in inner_args):
            return "web_search"
        return "web_extract"
    if kind in ("delete", "move"):
        return "patch"
    if inner_name:
        if raw_name == "call_mcp_tool":
            return f"mcp/{inner_name}"
        return f"agy/{inner_name}"
    return f"agy/{kind}"


def _normalize_todo_steps(steps: Any) -> list[dict[str, str]]:
    if not isinstance(steps, list):
        return []
    status_map = {
        "done": "completed",
        "completed": "completed",
        "in_progress": "in_progress",
        "running": "in_progress",
        "pending": "pending",
        "skipped": "cancelled",
        "failed": "cancelled",
        "cancelled": "cancelled",
    }
    todos: list[dict[str, str]] = []
    for idx, item in enumerate(steps[:30], 1):
        if not isinstance(item, dict):
            continue
        content = sanitize(item.get("title") or item.get("content") or "", 140)
        if not content:
            continue
        raw_st = str(item.get("status") or "pending").strip().lower()
        todos.append({
            "id": str(item.get("id") or idx),
            "content": content,
            "status": status_map.get(raw_st, "pending"),
        })
    return todos


def _first_path_from_input(raw: Any, fallback_path: str) -> tuple[str, int]:
    """Return ``(primary_path, total_path_count)`` across single-file and batched tools."""
    if fallback_path:
        return fallback_path, 1
    if not isinstance(raw, dict):
        return "", 0
    cwd = str(raw.get("cwd") or "").strip()
    for pkey in ("Path", "path", "file_path", "filepath", "TargetFile", "TargetPath", "Uri"):
        val = raw.get(pkey)
        if isinstance(val, str) and val.strip():
            return _join_path(cwd, val), 1
    for list_key in ("paths", "outlines"):
        items = raw.get(list_key)
        if isinstance(items, list) and items:
            first = next((str(x).strip() for x in items if isinstance(x, str) and x.strip()), "")
            if first:
                return _join_path(cwd, first), len(items)
    slices = raw.get("slices")
    if isinstance(slices, list) and slices:
        first = next((str(s.get("path") or "").strip() for s in slices if isinstance(s, dict) and s.get("path")), "")
        if first:
            return _join_path(cwd, first), len(slices)
    line_ranges = raw.get("lineRanges")
    if isinstance(line_ranges, list) and line_ranges:
        first_lr = next((str(x).split(":", 1)[0].strip() for x in line_ranges if isinstance(x, str) and x.strip()), "")
        if first_lr:
            return _join_path(cwd, first_lr), len(line_ranges)
    edits = raw.get("edits")
    if isinstance(edits, list) and edits:
        first_e = next((str(e.get("path") or "").strip() for e in edits if isinstance(e, dict) and e.get("path")), "")
        if first_e:
            return _join_path(cwd, first_e), len(edits)
    queries = raw.get("queries")
    if isinstance(queries, list) and queries:
        first_q = next((str(q.get("path") or "").strip() for q in queries if isinstance(q, dict) and q.get("path")), "")
        if first_q:
            return _join_path(cwd, first_q), len(queries)
    return cwd, 1 if cwd else 0


def _shape_native_args(
    native_name: str,
    raw_name: str,
    raw_input: Any,
    *,
    kind: str,
    title: str,
    path: str,
) -> tuple[dict[str, Any], str]:
    """Build Hermes-native ``args`` dict and a clean one-line ``preview`` for ``native_name``."""
    inner_name, inner = _extract_mcp_inner(raw_name, raw_input)
    primary_path, path_count = _first_path_from_input(inner, path)
    args: dict[str, Any] = {}

    if native_name == "read_file":
        if primary_path:
            args["path"] = sanitize(primary_path, MAX_ARG_CHARS)
        start_line = _as_int(inner.get("StartLine") or inner.get("start_line") or inner.get("offset"))
        end_line = _as_int(inner.get("EndLine") or inner.get("end_line"))
        limit = _as_int(inner.get("limit"))
        if start_line is None and isinstance(inner.get("slices"), list) and inner["slices"]:
            first_slice = inner["slices"][0]
            if isinstance(first_slice, dict) and isinstance(first_slice.get("ranges"), list) and first_slice["ranges"]:
                rng = first_slice["ranges"][0]
                if isinstance(rng, (list, tuple)) and len(rng) >= 2:
                    start_line, end_line = _as_int(rng[0]), _as_int(rng[1])
        if start_line is not None and start_line > 0:
            args["offset"] = start_line
            if end_line is not None and end_line >= start_line:
                args["limit"] = end_line - start_line + 1
            elif limit is not None and limit > 0:
                args["limit"] = limit
        elif limit is not None and limit > 0:
            args["limit"] = limit
        base = primary_path.rsplit("/", 1)[-1] if primary_path else (title or "file")
        line_part = ""
        if "offset" in args:
            off = args["offset"]
            lim = args.get("limit")
            line_part = f" L{off}-{off + lim - 1}" if (lim and lim > 1) else f" L{off}"
        # Only set context for multi-file batch reads; single-file reads let Desktop compute
        # `basename + Lx-Ly` directly from path/offset/limit.
        if path_count > 1:
            preview = sanitize(f"{base} (+{path_count - 1} files)")
            args["context"] = preview
        else:
            preview = sanitize(f"{base}{line_part}")
        return args, preview

    if native_name == "terminal":
        cmd = ""
        summary = sanitize(inner.get("toolSummary") or "", MAX_PREVIEW)
        commands = inner.get("commands")
        if isinstance(commands, list) and commands:
            parts: list[str] = []
            first_cmd = ""
            for entry in commands[:8]:
                if isinstance(entry, dict):
                    c = str(entry.get("command") or "").strip()
                    n = sanitize(entry.get("name") or "", 48)
                    if c:
                        if not first_cmd:
                            first_cmd = c
                        parts.append(f"# {n}\n{c}" if n else c)
                elif isinstance(entry, str) and entry.strip():
                    if not first_cmd:
                        first_cmd = entry.strip()
                    parts.append(entry.strip())
            cmd = _bound_multiline("\n\n".join(parts), MAX_COMMAND_CHARS)
            if not summary and first_cmd:
                summary = sanitize(
                    f"{first_cmd} (+{len(commands) - 1} more)" if len(commands) > 1 else first_cmd,
                    MAX_PREVIEW,
                )
        elif raw_name == "manage_task" or inner_name == "manage_task":
            act = sanitize(inner.get("Action") or "status", 32)
            tid = sanitize(inner.get("TaskId") or "", 64)
            cmd = f"manage_task {act} {tid}".strip()
            summary = summary or cmd
        else:
            raw_cmd = inner.get("CommandLine") or inner.get("command") or inner.get("cmd") or ""
            if isinstance(raw_cmd, str) and raw_cmd.strip():
                cmd = _bound_multiline(raw_cmd, MAX_COMMAND_CHARS)
                if not summary:
                    summary = sanitize(raw_cmd.strip().splitlines()[0], MAX_PREVIEW)
        if not cmd and title:
            cmd = sanitize(title, MAX_COMMAND_CHARS)
        if cmd:
            args["command"] = cmd
        preview = summary or sanitize(cmd.splitlines()[0] if cmd else title or "command", MAX_PREVIEW)
        if preview:
            args["context"] = preview
        return args, preview

    if native_name == "search_files":
        queries = inner.get("queries")
        patterns: list[str] = []
        all_files = True
        if isinstance(queries, list) and queries:
            for q in queries[:6]:
                if isinstance(q, dict):
                    pat = sanitize(q.get("pattern") or "", 60)
                    qtype = str(q.get("type") or "text").lower()
                    if qtype not in ("glob", "fuzzy"):
                        all_files = False
                    if pat and pat not in patterns:
                        patterns.append(pat)
            pattern_str = " | ".join(patterns[:3])
            if len(queries) > 3:
                pattern_str += f" (+{len(queries) - 3})"
            args["pattern"] = sanitize(pattern_str or title or "*", MAX_ARG_CHARS)
            args["target"] = "files" if (all_files and queries) else "content"
        else:
            pat = inner.get("pattern") or inner.get("query") or inner.get("Query") or inner.get("Pattern") or ""
            if pat:
                args["pattern"] = sanitize(pat, MAX_ARG_CHARS)
            if inner_name in ("find_by_name",):
                args["target"] = "files"
        if primary_path:
            args["path"] = sanitize(primary_path, MAX_ARG_CHARS)
        summary = sanitize(inner.get("toolSummary") or "", MAX_PREVIEW)
        pat_disp = args.get("pattern") or summary or title or "search"
        base = primary_path.rsplit("/", 1)[-1] if primary_path else ""
        preview = sanitize(f"{pat_disp} · {base}" if base and base not in pat_disp else pat_disp)
        if summary and not args.get("pattern"):
            args["pattern"] = summary
        return args, preview

    if native_name in ("patch", "write_file"):
        if primary_path:
            args["path"] = sanitize(primary_path, MAX_ARG_CHARS)
        base = primary_path.rsplit("/", 1)[-1] if primary_path else (title or "file")
        preview = sanitize(f"{base} (+{path_count - 1} files)" if path_count > 1 else base)
        return args, preview

    if native_name == "todo":
        todos = _normalize_todo_steps(inner.get("steps") or inner.get("todos"))
        if todos:
            args["todos"] = todos
            done = sum(1 for t in todos if t["status"] == "completed")
            running = next((t["content"] for t in todos if t["status"] == "in_progress"), "")
            preview = sanitize(f"{done}/{len(todos)} done" + (f": {running}" if running else ""))
            return args, preview
        return args, sanitize(title or "tasks")

    if native_name == "web_search":
        q = inner.get("query") or inner.get("search_term") or title or ""
        if q:
            args["query"] = sanitize(q, MAX_ARG_CHARS)
        return args, sanitize(q or "web search")

    if native_name == "web_extract":
        url = inner.get("url") or inner.get("Url") or inner.get("uri") or ""
        if url:
            args["url"] = sanitize(url, MAX_ARG_CHARS)
        return args, sanitize(url or title or "fetch")

    if native_name == "delegate_task":
        role = sanitize(inner.get("Role") or inner.get("role") or inner.get("TypeName") or "", 60)
        goal = sanitize(inner.get("Prompt") or inner.get("goal") or inner.get("Description") or title or "", MAX_ARG_CHARS)
        if goal:
            args["goal"] = goal
        if role:
            args["role"] = role
        preview = sanitize(f"{role}: {goal}" if role and goal else (role or goal or "subagent"))
        return args, preview

    if native_name == "memory":
        action = inner_name or raw_name or "memory"
        query = sanitize(inner.get("query") or inner.get("content") or inner.get("text") or "", MAX_ARG_CHARS)
        args["action"] = sanitize(action, 48)
        if query:
            args["query"] = query
        preview = sanitize(f"{action}: {query}" if query else action)
        return args, preview

    if native_name == "list_files":
        if primary_path:
            args["path"] = sanitize(primary_path, MAX_ARG_CHARS)
        return args, sanitize(primary_path or title or "list files")

    # Generic fallback for unknown / third-party MCP tools.
    if primary_path:
        args["path"] = sanitize(primary_path, MAX_ARG_CHARS)
    if title:
        args["title"] = title
    for key, value in list(inner.items())[:6]:
        k = str(key)[:30]
        if isinstance(value, (str, int, float, bool)):
            args[k] = sanitize(value, MAX_ARG_CHARS)
        elif isinstance(value, list) and all(isinstance(v, (str, int, float)) for v in value):
            args[k] = sanitize(", ".join(map(str, value[:6])), MAX_ARG_CHARS)
    preview = sanitize(" · ".join(filter(None, (title, primary_path)))) or native_name
    args["context"] = preview
    return args, preview


def _extract_diff(update: dict, raw_input: Any, fallback_path: str) -> tuple[str, str]:
    """Build a bounded, redacted unified diff from ACP content blocks or rawInput when available."""
    path = fallback_path
    old_text = ""
    new_text = ""
    has_diff_pair = False

    content_items = update.get("content")
    if isinstance(content_items, list):
        for item in content_items:
            if isinstance(item, dict) and item.get("type") == "diff":
                path = str(item.get("path") or path or "")
                old_text = str(item.get("oldText") or "")
                new_text = str(item.get("newText") or "")
                has_diff_pair = True
                break

    if not has_diff_pair and isinstance(raw_input, dict):
        cwd = str(raw_input.get("cwd") or "").strip()
        # Handle batched `mcp_agy-fast_fast_apply_edits` payloads cleanly.
        edits = raw_input.get("edits")
        if isinstance(edits, list) and edits:
            all_chunks: list[str] = []
            for entry in edits[:4]:
                if not isinstance(entry, dict):
                    continue
                epath = _join_path(cwd, str(entry.get("path") or ""))
                if not path and epath:
                    path = epath
                rel = epath.rsplit("/", 1)[-1] if epath else "file"
                if isinstance(entry.get("create"), str):
                    lines = list(difflib.unified_diff(
                        [],
                        entry["create"].splitlines(keepends=True),
                        fromfile=f"a/{rel}",
                        tofile=f"b/{rel}",
                        n=3,
                    ))
                    if lines:
                        all_chunks.append("".join(lines).rstrip("\n"))
                elif isinstance(entry.get("hunks"), list):
                    for hunk in entry["hunks"][:8]:
                        if not isinstance(hunk, dict):
                            continue
                        t = str(hunk.get("target") or "")
                        r = str(hunk.get("replacement") or "")
                        if t == r:
                            continue
                        lines = list(difflib.unified_diff(
                            t.splitlines(keepends=True),
                            r.splitlines(keepends=True),
                            fromfile=f"a/{rel}",
                            tofile=f"b/{rel}",
                            n=3,
                        ))
                        if lines:
                            all_chunks.append("".join(lines).rstrip("\n"))
            if all_chunks:
                diff_text = _bound_multiline("\n".join(all_chunks), MAX_DIFF_CHARS)
                return path, diff_text

        for pkey in ("Path", "path", "file_path", "filepath", "TargetFile", "TargetPath"):
            if isinstance(raw_input.get(pkey), str) and raw_input[pkey].strip():
                path = _join_path(cwd, raw_input[pkey].strip())
                break
        for ok, nk in (("Target", "Replacement"), ("target", "replacement"),
                       ("old_string", "new_string"), ("oldText", "newText")):
            if isinstance(raw_input.get(ok), str) or isinstance(raw_input.get(nk), str):
                old_text = str(raw_input.get(ok) or "")
                new_text = str(raw_input.get(nk) or "")
                has_diff_pair = True
                break
        if not has_diff_pair:
            for ck in ("Content", "content", "CodeContent"):
                if isinstance(raw_input.get(ck), str):
                    old_text = ""
                    new_text = raw_input[ck]
                    has_diff_pair = True
                    break

    if not has_diff_pair or old_text == new_text:
        return path, ""

    rel = path.rsplit("/", 1)[-1] if path else "file"
    diff_lines = list(difflib.unified_diff(
        old_text.splitlines(keepends=True),
        new_text.splitlines(keepends=True),
        fromfile=f"a/{rel}",
        tofile=f"b/{rel}",
        n=3,
    ))
    if not diff_lines:
        return path, ""
    diff_text = _bound_multiline("".join(diff_lines), MAX_DIFF_CHARS)
    return path, diff_text


def _extract_multiline_output(raw: Any) -> str:
    """Extract multiline text from ``rawOutput`` or ACP ``content`` blocks (preserving newlines)."""
    if raw is None:
        return ""
    if isinstance(raw, str):
        return raw
    if isinstance(raw, dict):
        # ACP ContentBlock envelope: {"type": "content", "content": {"type": "text", "text": "..."}}
        if raw.get("type") == "content" and isinstance(raw.get("content"), dict):
            return _extract_multiline_output(raw["content"])
        if raw.get("type") == "text" and isinstance(raw.get("text"), str):
            return raw["text"]
        for key in ("output", "stdout", "content", "text", "result", "message", "stderr"):
            val = raw.get(key)
            if val not in (None, ""):
                extracted = _extract_multiline_output(val)
                if extracted:
                    return extracted
        try:
            return json.dumps(raw, ensure_ascii=False, indent=2)
        except Exception:
            return str(raw)
    if isinstance(raw, (list, tuple)):
        parts: list[str] = []
        for item in raw[:20]:
            piece = _extract_multiline_output(item)
            if piece:
                parts.append(piece)
        return "\n".join(parts)
    return str(raw)


def _extract_exit_code(raw_output: Any, body: str) -> Optional[int]:
    if isinstance(raw_output, dict):
        code = _as_int(raw_output.get("exit_code") if "exit_code" in raw_output else raw_output.get("exitCode"))
        if code is not None:
            return code
    m = _EXIT_CODE_RE.search(body)
    if m:
        return _as_int(m.group(1))
    return None


def _format_native_result(
    native_name: str,
    state: dict[str, Any],
    raw_output: Any,
    content_blocks: Any,
    *,
    is_err: bool,
    status: str = "",
) -> str:
    """Shape tool completion output into Hermes Desktop's native JSON contracts."""
    raw_text = _extract_multiline_output(raw_output)
    if not raw_text and isinstance(content_blocks, list):
        non_diff = [c for c in content_blocks if not (isinstance(c, dict) and c.get("type") == "diff")]
        raw_text = _extract_multiline_output(non_diff)
    cleaned = _strip_timestamps(raw_text)
    body = _bound_multiline(cleaned, MAX_BODY_CHARS) if cleaned else ""
    short = sanitize(cleaned, MAX_RESULT) if cleaned else ""

    if is_err:
        is_cancelled = status == "cancelled"
        err_label = "cancelled" if is_cancelled else "failed"
        err_msg = body or short or f"{state['preview'] or state['kind']} {err_label}"
        payload: dict[str, Any] = {"success": False, "error": err_msg}
        if is_cancelled:
            payload["status"] = "cancelled"
            payload["cancelled"] = True
        if native_name == "terminal":
            code = _extract_exit_code(raw_output, body)
            payload["exit_code"] = code if (code is not None and code != 0) else 1
            if body:
                payload["output"] = body
        return json.dumps(payload, ensure_ascii=False)

    if native_name in ("patch", "write_file", "edit_file"):
        payload: dict[str, Any] = {}
        if state.get("path"):
            payload["path"] = state["path"]
        if state.get("diff"):
            payload["inline_diff"] = state["diff"]
        if short:
            payload["message"] = short
        return json.dumps(payload, ensure_ascii=False) if payload else short

    if native_name == "read_file":
        payload = {"content": body}
        if state.get("path"):
            payload["path"] = state["path"]
        return json.dumps(payload, ensure_ascii=False) if body else json.dumps({"content": "(empty file)"}, ensure_ascii=False)

    if native_name == "terminal":
        payload = {"output": body}
        code = _extract_exit_code(raw_output, body)
        if code is not None:
            payload["exit_code"] = code
        return json.dumps(payload, ensure_ascii=False)

    if native_name == "todo":
        todos = state.get("args", {}).get("todos")
        if isinstance(todos, list):
            done = sum(1 for t in todos if isinstance(t, dict) and t.get("status") == "completed")
            return json.dumps({"todos": todos, "message": f"{done}/{len(todos)} completed"}, ensure_ascii=False)
        return json.dumps({"message": short or "updated"}, ensure_ascii=False)

    if native_name == "web_extract":
        payload = {"content": body}
        if state.get("args", {}).get("url"):
            payload["url"] = state["args"]["url"]
        return json.dumps(payload, ensure_ascii=False)

    if native_name == "memory":
        return json.dumps({"success": True, "message": body or short or "done"}, ensure_ascii=False)

    if native_name == "delegate_task":
        raw_name = str(state.get("raw_name") or "").lower()
        args = state.get("args") or {}
        role = str(args.get("role") or "").strip()
        goal = str(args.get("goal") or state.get("preview") or role or "Delegated task").strip()
        call_id = str(state.get("call_id") or "").strip()
        is_bridged_hermes = (
            "delegate_run" in raw_name
            or "delegate_launch" in raw_name
            or "delegate_result" in raw_name
        )
        is_async_subagent = (
            not is_bridged_hermes
            and (
                raw_name == "invoke_subagent"
                or bool(role)
                or "created the following subagent" in (body or "").lower()
            )
        )
        if is_async_subagent and not is_err:
            # Emit Hermes's native background-dispatch handle so the card stays joined to live
            # `subagent.*` events (spinner + rolling tool steps) instead of marking 1.0s green done.
            payload: dict[str, Any] = {"status": "dispatched", "goals": [goal]}
            if call_id:
                payload["delegation_id"] = call_id
            cid_m = re.search(r'"conversationId"\s*:\s*"([0-9a-fA-F-]{8,})"', body or "")
            if cid_m:
                payload["subagent_conversation_id"] = cid_m.group(1)
            return json.dumps(payload, ensure_ascii=False)

        # Parse structured Hermes delegation_bridge (`delegate_run` / `delegate_result`) JSON so
        # reloaded history keeps real model, duration, and clean single-line summary.
        parsed_bridge: Optional[dict[str, Any]] = None
        if body and body.lstrip().startswith("{"):
            try:
                cand = json.loads(body)
                if isinstance(cand, dict) and ("job_key" in cand or "state" in cand or "summary" in cand):
                    parsed_bridge = cand
            except ValueError:
                parsed_bridge = None

        if parsed_bridge is not None:
            st_raw = str(parsed_bridge.get("state") or "").strip().upper()
            row_err = is_err or st_raw in ("FAILED", "ERROR", "TIMEOUT", "CANCELLED", "CANCELED")
            raw_sum = str(parsed_bridge.get("summary") or parsed_bridge.get("error") or "").strip()
            clean_sum = re.sub(r"`{3,}[A-Za-z0-9_+-]*", "", raw_sum).replace("`", "")
            clean_sum = re.sub(r"\s+", " ", clean_sum).strip()
            if len(clean_sum) > 160:
                clean_sum = clean_sum[:159].rstrip() + "…"
            summary_txt = clean_sum or ("failed" if row_err else "completed")
            res_row: dict[str, Any] = {"status": "error" if row_err else "ok", "summary": summary_txt}
            if parsed_bridge.get("model"):
                res_row["model"] = str(parsed_bridge["model"])
            started_at = state.get("at")
            if isinstance(started_at, (int, float)):
                dur_s = round(max(0.1, time.monotonic() - started_at), 1)
                res_row["duration_seconds"] = dur_s
            return json.dumps(
                {
                    "status": "error" if row_err else "ok",
                    **({"delegation_id": call_id} if call_id else {}),
                    "summary": summary_txt,
                    "results": [res_row],
                },
                ensure_ascii=False,
            )

        raw_sum = body or short or ("failed" if is_err else "completed")
        summary_txt = re.sub(r"\s+", " ", re.sub(r"`{3,}[A-Za-z0-9_+-]*", "", raw_sum).replace("`", "")).strip()[:160]
        return json.dumps(
            {
                "status": "error" if is_err else "ok",
                **({"delegation_id": call_id} if call_id else {}),
                "summary": summary_txt,
                "results": [{"status": "error" if is_err else "ok", "summary": summary_txt}],
            },
            ensure_ascii=False,
        )

    if body:
        return json.dumps({"output": body}, ensure_ascii=False)
    return short


def _title(update: dict, kind: str, path: str) -> str:
    base = path.rsplit("/", 1)[-1] if path else ""
    return sanitize(update.get("title") or base or kind or "tool", MAX_TITLE)


def shape_tool_call(
    update: dict[str, Any],
    *,
    raw_name: Optional[str] = None,
    raw_input: Any = None,
    kind: Optional[str] = None,
    title: Optional[str] = None,
    path: str = "",
) -> tuple[str, dict[str, Any], str]:
    """Normalize an ACP tool frame or transcript ``tool_call`` into ``(native_name, native_args, preview)``."""
    resolved_name = _raw_tool_name(update) if raw_name is None else str(raw_name).strip().lower()
    resolved_input = _raw_input(update) if raw_input is None else raw_input
    resolved_kind = _kind(update) if kind is None else kind
    resolved_path = path
    if not resolved_path:
        paths = _paths(update)
        resolved_path = paths[0] if paths else ""
    resolved_title = _title(update, resolved_kind, resolved_path) if title is None else title
    native_name = _native_tool_name(resolved_kind, update, resolved_input)
    native_args, preview = _shape_native_args(
        native_name,
        resolved_name,
        resolved_input,
        kind=resolved_kind,
        title=resolved_title,
        path=resolved_path,
    )
    return native_name, native_args, preview


class Projector:
    """Per-turn dedupe/ordering state for one session prompt."""

    def __init__(self, clock=time.monotonic):
        self.clock = clock
        self.calls: dict[str, Any] = {}
        self.seen_call_ids: dict[str, bool] = {}
        self._focus: Optional[str] = None
        self._plan_preview: Optional[str] = None
        self._plan_at: Optional[float] = None
        self._plan_closed: bool = False

    # -- public -----------------------------------------------------------------------------
    def feed(self, update: Any) -> list[Activity]:
        """Activities for one ``sessionUpdate`` payload (``[]`` when it is not actionable)."""
        if not isinstance(update, dict):
            return []
        kind = update.get("sessionUpdate")
        if kind == "plan":
            return self._plan(update)
        if kind not in ("tool_call", "tool_call_update"):
            return []
        return self._tool(update, started=kind == "tool_call")

    # -- internals --------------------------------------------------------------------------
    def _tool(self, update: dict, *, started: bool) -> list[Activity]:
        raw_id = str(update.get("toolCallId") or "").strip()
        if not raw_id:
            return []
        raw_name = _raw_tool_name(update)
        raw_input = _raw_input(update)
        if _is_focus_only(raw_name, raw_input):
            focus_text = sanitize(
                (raw_input.get("focus") if isinstance(raw_input, dict) else "") or update.get("title") or "",
                MAX_ACTIVITY_DESC,
            )
            if focus_text and focus_text != self._focus:
                self._focus = focus_text
                return [Activity(phase="focus", name="agy/focus", preview=focus_text, status="in_progress")]
            return []

        clean_raw_id = _CALL_ID.sub("_", raw_id).strip("_") or "call"
        if len(clean_raw_id) > 51:
            digest = hashlib.sha1(raw_id.encode("utf-8", "surrogatepass")).hexdigest()[:8]
            call_id = f"agy_{clean_raw_id[:51]}_{digest}"
        else:
            call_id = f"agy_{clean_raw_id}"
        kind = _kind(update)
        paths = _paths(update)
        diff_path, diff_text = _extract_diff(update, raw_input, paths[0] if paths else "")
        first_path = diff_path or (paths[0] if paths else "")
        has_input = isinstance(raw_input, dict) and bool(raw_input)
        labelled = bool(update.get("title") or first_path or has_input)
        title = _title(update, kind, first_path)
        status = str(update.get("status") or "").strip().lower()
        native_name, fresh_args, preview = shape_tool_call(
            update,
            raw_name=raw_name,
            raw_input=raw_input,
            kind=kind,
            title=title,
            path=first_path,
        )
        state = self.calls.get(call_id)
        eff_raw_name = raw_name or (state.get("raw_name") if isinstance(state, dict) else "")
        if eff_raw_name in ("mcp_tool", "call_mcp_tool"):
            raw_srv = _extract_server_name(raw_input)
            if raw_srv and not _extract_server_name(fresh_args):
                fresh_args["serverName"] = sanitize(raw_srv, MAX_ARG_CHARS)
        resolved_path = first_path or str(fresh_args.get("path") or "")

        out: list[Activity] = []
        if state is None:
            if call_id in self.seen_call_ids:
                # Detail cache was evicted past MAX_TRACKED_CALLS, but dedupe remembers this call_id.
                if self.seen_call_ids[call_id] or status not in TERMINAL_STATUSES:
                    return out
                state = {
                    "at": self.clock(), "preview": preview, "kind": kind, "name": native_name,
                    "raw_name": raw_name, "call_id": call_id, "path": resolved_path,
                    "diff": diff_text, "closed": False, "args": dict(fresh_args),
                }
            else:
                if len(self.seen_call_ids) >= MAX_SEEN_CALL_IDS:
                    self.seen_call_ids.pop(next(iter(self.seen_call_ids)))
                self.seen_call_ids[call_id] = False
                if len(self.calls) >= MAX_TRACKED_CALLS:
                    evict_key = next((k for k, v in self.calls.items() if v.get("closed")), None)
                    if evict_key is None:
                        evict_key = next(iter(self.calls))
                    self.calls.pop(evict_key, None)
                state = {
                    "at": self.clock(), "preview": preview, "kind": kind, "name": native_name,
                    "raw_name": raw_name, "call_id": call_id, "path": resolved_path,
                    "diff": diff_text, "closed": False, "args": dict(fresh_args),
                }
                self.calls[call_id] = state
                out.append(Activity(phase="started", name=state["name"], preview=preview,
                                    status=status or "pending", call_id=call_id,
                                    args=dict(fresh_args), raw_name=state["raw_name"]))
        elif state["closed"]:
            return out
        else:
            prev_name = state["name"]
            prev_server = _extract_server_name(state["args"])
            if raw_name and not state.get("raw_name"):
                state["raw_name"] = raw_name
            if diff_text:
                state["diff"] = diff_text
            if resolved_path and not state["path"]:
                state["path"] = resolved_path
                if state["name"] in ("read_file", "patch", "write_file", "list_files", "search_files"):
                    state["args"]["path"] = resolved_path
            if state["name"].startswith("agy/") and not native_name.startswith("agy/"):
                state["name"] = native_name
            if has_input:
                state["args"].update(fresh_args)
            new_server = _extract_server_name(state["args"])
            is_generic_mcp = (
                raw_name in ("mcp_tool", "call_mcp_tool")
                or state.get("raw_name") in ("mcp_tool", "call_mcp_tool")
            )
            server_changed = bool(is_generic_mcp and new_server and new_server != prev_server)
            name_resolved = bool(
                is_generic_mcp
                and prev_name != state["name"]
                and prev_name.startswith("agy/")
                and not state["name"].startswith("agy/")
            )
            if status not in TERMINAL_STATUSES:
                if labelled and preview and preview != state["preview"]:
                    state["preview"] = preview
                    if state["name"] not in ("read_file", "patch", "write_file", "todo"):
                        state["args"]["context"] = preview
                    out.append(Activity(phase="progress", name=state["name"], preview=preview,
                                        status=status or "in_progress", call_id=call_id,
                                        args=dict(state["args"]), raw_name=state["raw_name"]))
                elif server_changed or name_resolved:
                    out.append(Activity(phase="update", name=state["name"], preview=state["preview"],
                                        status=status or "in_progress", call_id=call_id,
                                        args=dict(state["args"]), raw_name=state["raw_name"]))
                elif started:
                    return out

        if status in TERMINAL_STATUSES:
            state["closed"] = True
            self.seen_call_ids[call_id] = True
            if labelled and preview:
                state["preview"] = preview
            raw_output = update.get("rawOutput")
            if not state["path"] and state["name"] in ("read_file", "patch", "write_file", "list_files", "search_files"):
                flat_probe = _strip_timestamps(_extract_multiline_output(raw_output))
                m_path = _PATH_IN_OUTPUT_RE.search(flat_probe)
                if m_path:
                    safe_path = redact_secrets(m_path.group(1))
                    state["path"] = safe_path
                    state["args"]["path"] = safe_path
            is_err = status in ("failed", "cancelled")
            result = _format_native_result(
                state["name"], state, raw_output, update.get("content"), is_err=is_err, status=status,
            )
            out.append(Activity(
                phase="completed", name=state["name"], preview=state["preview"],
                status=status, args=dict(state["args"]),
                result=result, error=is_err, call_id=call_id,
                duration=max(0.0, round(self.clock() - state["at"], 3)),
                raw_name=state["raw_name"],
            ))
        return out

    def _plan(self, update: dict) -> list[Activity]:
        entries = [e for e in (update.get("entries") or ()) if isinstance(e, dict)]
        if not entries:
            return []
        counts: dict[str, int] = {}
        for entry in entries:
            status = str(entry.get("status") or "pending").strip().lower()
            counts[status] = counts.get(status, 0) + 1
        summary = f"{counts.get('completed', 0)}/{len(entries)} done"
        if counts.get("in_progress"):
            summary += f", {counts['in_progress']} running"
        running = next((e for e in entries if str(e.get("status")) == "in_progress"), None)
        if running:
            summary += ": " + sanitize(running.get("content"), MAX_PREVIEW)
        preview = sanitize(summary)
        if preview == self._plan_preview:
            return []
        first = self._plan_preview is None
        self._plan_preview = preview
        all_done = counts.get("completed", 0) == len(entries)
        plan_args = {"context": preview, "entries": len(entries)}
        out: list[Activity] = []
        if first:
            self._plan_at = self.clock()
            out.append(Activity(phase="started", name="agy/plan", preview=preview,
                                status="in_progress", args=plan_args, call_id="agy_plan"))
        else:
            out.append(Activity(phase="plan", name="agy/plan", preview=preview,
                                status="completed" if all_done else "in_progress",
                                args=plan_args, call_id="agy_plan"))
        if all_done and not self._plan_closed:
            self._plan_closed = True
            started_at = self._plan_at if self._plan_at is not None else self.clock()
            out.append(Activity(phase="completed", name="agy/plan", preview=preview,
                                status="completed", args=plan_args, result=preview,
                                duration=max(0.0, round(self.clock() - started_at, 3)),
                                call_id="agy_plan"))
        return out


# ── emission ────────────────────────────────────────────────────────────────────────────────────


def _guarded(fn: Any, what: str, *args: Any, **kwargs: Any) -> None:
    if not callable(fn):
        return
    try:
        fn(*args, **kwargs)
    except Exception:
        logger.debug("agy activity: %s raised", what, exc_info=True)


def _touch(agent: Any, description: str) -> None:
    _guarded(getattr(agent, "_touch_activity", None), "_touch_activity",
             sanitize(description, MAX_ACTIVITY_DESC))


def emit(agent: Any, activity: Activity) -> None:
    """Push one activity to the display seams and the activity clock (never raises)."""
    verbose = _guarded
    progress = getattr(agent, "tool_progress_callback", None)
    args_dict = activity.args if isinstance(activity.args, dict) else {}
    if activity.phase == "focus":
        _touch(agent, activity.preview)
        return
    if activity.phase == "started":
        verbose(progress, "tool_progress_callback", "tool.started", activity.name,
                activity.preview, args_dict)
        _guarded(getattr(agent, "tool_start_callback", None), "tool_start_callback",
                 activity.call_id, activity.name, args_dict)
        _touch(agent, f"{activity.name}: {activity.preview}")
    elif activity.phase == "progress":
        _guarded(progress, "tool_progress_callback", "tool.progress", activity.name,
                 activity.preview, None, tool_call_id=activity.call_id)
        _touch(agent, f"{activity.name}: {activity.preview}")
    elif activity.phase == "completed":
        _guarded(progress, "tool_progress_callback", "tool.completed", activity.name, None, None,
                 duration=activity.duration, is_error=activity.error, result=activity.result)
        _guarded(getattr(agent, "tool_complete_callback", None), "tool_complete_callback",
                 activity.call_id, activity.name, args_dict, activity.result)
        _touch(agent, f"{activity.name} {activity.status}: {activity.preview}")
    elif activity.phase == "plan":
        _guarded(progress, "tool_progress_callback", "tool.progress", "agy/plan",
                 activity.preview, None, tool_call_id="agy_plan")
        _touch(agent, f"plan {activity.preview}")


__all__ = ["Activity", "Projector", "emit", "redact_secrets", "sanitize", "shape_tool_call"]
