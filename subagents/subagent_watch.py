"""Live bridge from AGY internal async subagents (``invoke_subagent``) to Hermes native ``subagent.*`` events.

AGY's ``invoke_subagent`` returns immediately (~1s) after spawning a background child conversation
under ``~/.gemini/antigravity-cli/brain/<child_uuid>/.system_generated/logs/transcript.jsonl``, and
does not relay child tool calls over the parent ACP stream.

This watcher:
1. Creates a real mirrored Hermes delegate child session in ``state.db`` (``_delegate_from`` +
   ``_subagent_id``) so clicking the subagent card opens Hermes's native watch/workflow window.
2. Registers a lightweight proxy in ``tools.delegate_tool_registry._active_subagents`` while
   running so Hermes Desktop's 5s ``subagent.list`` poll preserves the live row instead of pruning it.
3. Discovers each spawned child UUID from the parent's ``transcript.jsonl``, tails the child's
   ``transcript.jsonl`` at ~0.45s intervals, mirrors steps into the child SQLite session, emits
   Hermes's native ``subagent.start`` / ``subagent.tool`` / ``subagent.complete`` progress events
   (carrying ``child_session_id``), and backfills the settled result into ``recorded_tools`` so
   reloaded history matches too.
"""

from __future__ import annotations

from collections import deque
import contextvars
import json
import logging
import os
from pathlib import Path
import re
import secrets
import threading
import time
from typing import Any, Optional
import weakref

from ..features.activity import redact_secrets

logger = logging.getLogger(__name__)

_UUID_RE = re.compile(r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")
_SUBAGENT_CID_RE = re.compile(r'"conversationId"\s*:\s*"([0-9a-fA-F-]{36})"')
_SENDER_RE = re.compile(r"\bsender=([0-9a-fA-F-]{36})\b")
_MODEL_EFFORT_RE = re.compile(r"(?:-tiered)?-(?:low|medium|high|xhigh|extra-high|max|minimal)$", re.I)
_TIMESTAMP_LINE_RE = re.compile(r"^(?:Created At|Completed At):[^\n]*\n?", re.MULTILINE)
_EXIT_CODE_RE = re.compile(r"(?m)^Command exited with code\s+(-?\d+)\.?\s*$")
_FENCE_BACKTICKS_RE = re.compile(r"`{3,}[A-Za-z0-9_+-]*")

_POLL_INTERVAL_S = 0.45
_BIND_GRACE_S = 2.5
_MAX_MIRROR_TOOL_CHARS = 8000
_MAX_MIRROR_CONTENT_CHARS = 32_000
_MAX_MIRROR_REASONING_CHARS = 32_000
_MAX_EMIT_GOAL_CHARS = 1000
_MAX_EMIT_PREVIEW_CHARS = 240
_MAX_EMIT_SUMMARY_CHARS = 500
_MAX_JSONL_READ_BYTES = 4 * 1024 * 1024
VALID_SUBAGENT_MODES = ("acp", "hermes")
DEFAULT_SUBAGENT_MODE = "acp"
VALID_ACCOUNT_TIERS = ("", "free", "pro", "ultra")
_ACCOUNT_ID_RE = re.compile(r"^[0-9a-f]{32}$")
_PREFS_LOCK = threading.Lock()


def _prefs_path(profile_dir: str | Path) -> Path:
    return Path(profile_dir).resolve() / "cache" / "agy-prefs.json"


def _read_prefs_unlocked(path: Path) -> dict[str, Any]:
    if not path.is_file():
        return {}
    try:
        loaded = json.loads(path.read_text(encoding="utf-8"))
        return loaded if isinstance(loaded, dict) else {}
    except Exception:
        return {}


def _write_prefs_unlocked(path: Path, data: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.{threading.get_ident()}.tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    try:
        os.chmod(tmp, 0o600)
    except OSError:
        pass
    os.replace(tmp, path)


def get_subagent_mode(profile_dir: str | Path | None = None) -> str:
    """Read persisted subagent mode (``'acp'`` or ``'hermes'``); defaults to ``'acp'``."""
    try:
        if profile_dir is None:
            from hermes_constants import get_hermes_home
            profile_dir = get_hermes_home()
        raw = _read_prefs_unlocked(_prefs_path(profile_dir))
        val = str(raw.get("subagent_mode") or "").strip().lower()
        return val if val in VALID_SUBAGENT_MODES else DEFAULT_SUBAGENT_MODE
    except Exception:
        return DEFAULT_SUBAGENT_MODE


def set_subagent_mode(profile_dir: str | Path, mode: str) -> str:
    """Persist ``subagent_mode`` atomically under ``<profile>/cache/agy-prefs.json``."""
    val = str(mode or "").strip().lower()
    if val not in VALID_SUBAGENT_MODES:
        raise ValueError(f"invalid subagent_mode: {mode!r}")
    path = _prefs_path(profile_dir)
    with _PREFS_LOCK:
        data = _read_prefs_unlocked(path)
        data["subagent_mode"] = val
        _write_prefs_unlocked(path, data)
    return val


def get_account_tiers(profile_dir: str | Path | None = None) -> dict[str, str]:
    """Read persisted per-account membership badges (``'ultra'`` / ``'pro'`` / ``'free'``)."""
    try:
        if profile_dir is None:
            from hermes_constants import get_hermes_home
            profile_dir = get_hermes_home()
        raw = _read_prefs_unlocked(_prefs_path(profile_dir))
        tiers = raw.get("account_tiers")
        if not isinstance(tiers, dict):
            return {}
        out: dict[str, str] = {}
        for k, v in tiers.items():
            aid = str(k or "").strip()
            t = str(v or "").strip().lower()
            if (aid == "system" or _ACCOUNT_ID_RE.fullmatch(aid)) and t in VALID_ACCOUNT_TIERS and t:
                out[aid] = t
        return out
    except Exception:
        return {}


def set_account_tier(profile_dir: str | Path, account_id: str, tier: str) -> dict[str, str]:
    """Persist one account's local membership badge atomically under ``agy-prefs.json``."""
    aid = str(account_id or "").strip()
    if aid != "system" and not _ACCOUNT_ID_RE.fullmatch(aid):
        raise ValueError(f"invalid account_id: {account_id!r}")
    t = str(tier or "").strip().lower()
    if t not in VALID_ACCOUNT_TIERS:
        raise ValueError(f"invalid tier: {tier!r}")
    path = _prefs_path(profile_dir)
    with _PREFS_LOCK:
        data = _read_prefs_unlocked(path)
        raw_tiers = data.get("account_tiers")
        tiers = dict(raw_tiers) if isinstance(raw_tiers, dict) else {}
        if t:
            tiers[aid] = t
        else:
            tiers.pop(aid, None)
        data["account_tiers"] = tiers
        _write_prefs_unlocked(path, data)
    return get_account_tiers(profile_dir)


def _clean_model(raw: Any) -> str:
    s = str(raw or "").strip()
    if not s:
        return ""
    return _MODEL_EFFORT_RE.sub("", s)


def _basename(path_val: Any) -> str:
    s = str(path_val or "").strip()
    if not s:
        return ""
    return s.rstrip("/\\").rsplit("/", 1)[-1].rsplit("\\", 1)[-1]


def _safe_bounded_text(value: Any, limit: int) -> str:
    cleaned = redact_secrets(str(value or ""))
    if limit > 0 and len(cleaned) > limit:
        return cleaned[:limit].rstrip() + "\n… (truncated)"
    return cleaned


def _clean_one_line_summary(text: str, limit: int = 140) -> str:
    s = redact_secrets(_FENCE_BACKTICKS_RE.sub("", str(text or "")))
    s = s.replace("`", "")
    lines = [ln.strip() for ln in s.splitlines() if ln.strip()]
    if not lines:
        return ""
    merged = " ".join(lines)
    merged = re.sub(r"\s+", " ", merged).strip()
    if len(merged) > limit:
        return merged[: limit - 1].rstrip() + "…"
    return merged


def _tc_args(tc: dict[str, Any]) -> dict[str, Any]:
    # AGY transcript.jsonl writes `args`, while OpenAI-style records use `arguments`.
    raw = tc.get("args")
    if raw is None:
        raw = tc.get("arguments")
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except Exception:
            return {}
    return raw if isinstance(raw, dict) else {}


def _shape_child_tool(tc: dict[str, Any]) -> tuple[str, dict[str, Any], str]:
    """Return ``(native_tool_name, native_args, concise_chinese_preview)`` for one child tool_call."""
    raw_name = str(tc.get("name") or "").strip()
    low = raw_name.lower()
    args = _tc_args(tc)

    if "read_file" in low or "read_slices" in low or "quick_outline" in low:
        path = args.get("Path") or args.get("path") or ""
        if not path and isinstance(args.get("paths"), list) and args["paths"]:
            path = args["paths"][0]
        if not path and isinstance(args.get("slices"), list) and args["slices"] and isinstance(args["slices"][0], dict):
            path = args["slices"][0].get("path") or ""
        label = _basename(path) or "文件"
        native_args: dict[str, Any] = {"path": str(path)} if path else {}
        return "read_file", native_args, f"读取 {label}"

    if "run_command" in low or "run_checks" in low:
        summary = str(args.get("toolSummary") or "").strip()
        cmd_raw = args.get("CommandLine") or args.get("command") or ""
        if not cmd_raw and isinstance(args.get("commands"), list) and args["commands"]:
            first = args["commands"][0]
            cmd_raw = first.get("command") if isinstance(first, dict) else str(first)
        cmd = str(cmd_raw or "").strip().splitlines()[0] if cmd_raw else ""
        native_args = {"command": str(cmd_raw or summary or "command")[:500]}
        if summary:
            return "terminal", native_args, f"执行 · {summary[:40]}"
        return "terminal", native_args, f"执行 {cmd[:42]}" if cmd else "执行终端命令"

    if "batch_search" in low or "grep" in low or "find_by_name" in low or "codegraph" in low:
        summary = str(args.get("toolSummary") or "").strip()
        q = str(args.get("query") or args.get("Query") or args.get("Pattern") or "").strip()
        if not q and isinstance(args.get("queries"), list) and args["queries"]:
            first = args["queries"][0]
            if isinstance(first, dict):
                q = str(first.get("pattern") or "")
        native_args = {"pattern": q or summary or "*"}
        if summary:
            return "search_files", native_args, f"搜索 · {summary[:40]}"
        return "search_files", native_args, f"搜索 {q[:40]}" if q else "检索代码"

    if "edit_file" in low or "write_file" in low or "apply_edits" in low:
        path = args.get("Path") or args.get("path") or ""
        if not path and isinstance(args.get("edits"), list) and args["edits"] and isinstance(args["edits"][0], dict):
            path = args["edits"][0].get("path") or ""
        label = _basename(path) or "文件"
        tname = "write_file" if "write_file" in low else "patch"
        native_args = {"path": str(path)} if path else {}
        return tname, native_args, f"修改 {label}"

    if "search_web" in low:
        q = str(args.get("query") or "").strip()
        return "web_search", ({"query": q} if q else {}), (f"搜索网页 {q[:38]}" if q else "联网搜索")

    if "send_message" in low:
        return "send_message", {}, "向主代理回传分析结果"

    if "update_focus" in low:
        f = str(args.get("focus") or "").strip()
        return "update_focus", {}, (f[:48] if f else "")

    summary = str(args.get("toolSummary") or "").strip()
    if summary:
        return raw_name or "tool", dict(args), summary[:44]
    return raw_name or "tool", dict(args), raw_name or "执行步骤"


def _format_child_tool(tc: dict[str, Any]) -> tuple[str, str]:
    """Return ``(native_tool_name, concise_chinese_preview)`` for one child tool_call dict."""
    tname, _native_args, preview = _shape_child_tool(tc)
    if tname in ("send_message", "update_focus"):
        return "delegate_task", preview
    return tname, preview


def _brain_root(managed_home: Optional[Path]) -> Optional[Path]:
    try:
        base = Path(managed_home).expanduser() if managed_home is not None else Path.home()
        dot_gemini = base / ".gemini"
        agy_root = dot_gemini / "antigravity-cli"
        brain = agy_root / "brain"
        if managed_home is not None:
            if dot_gemini.is_symlink() or agy_root.is_symlink() or brain.is_symlink():
                return None
            base_resolved = base.resolve()
            brain_resolved = brain.resolve()
            brain_resolved.relative_to(base_resolved)
            return brain_resolved
        if agy_root.is_symlink() or brain.is_symlink():
            return None
        return brain.resolve()
    except Exception:
        return None


def _transcript_for(brain_root: Optional[Path], sid: str) -> Optional[Path]:
    if brain_root is None or brain_root.is_symlink():
        return None
    s = str(sid or "").strip()
    if not _UUID_RE.fullmatch(s):
        return None
    try:
        cand = (brain_root / s / ".system_generated" / "logs" / "transcript.jsonl").resolve()
        cand.relative_to(brain_root)
        return cand if cand.is_file() else None
    except Exception:
        return None


def _read_new_jsonl(path: Path, offset: int) -> tuple[int, list[dict[str, Any]]]:
    try:
        size = path.stat().st_size
    except OSError:
        return offset, []
    if size <= offset:
        return offset, []
    rows: list[dict[str, Any]] = []
    try:
        with path.open("rb") as fh:
            fh.seek(offset)
            chunk = fh.read(_MAX_JSONL_READ_BYTES)
            if not chunk:
                return offset, []
            # Only consume through the last complete newline so partial writes stay buffered.
            last_nl = chunk.rfind(b"\n")
            if last_nl < 0:
                if len(chunk) < _MAX_JSONL_READ_BYTES:
                    return offset, []
                # Oversized line (> _MAX_JSONL_READ_BYTES) without a newline: skip forward to next newline/EOF.
                new_offset = offset + len(chunk)
                while True:
                    more = fh.read(1024 * 1024)
                    if not more:
                        return new_offset, []
                    nl = more.find(b"\n")
                    if nl >= 0:
                        return new_offset + nl + 1, []
                    new_offset += len(more)
            consumed = chunk[: last_nl + 1]
            new_offset = offset + len(consumed)
        for raw_line in consumed.decode("utf-8", errors="replace").splitlines():
            raw_line = raw_line.strip()
            if not raw_line:
                continue
            try:
                obj = json.loads(raw_line)
            except (ValueError, RecursionError):
                continue
            if isinstance(obj, dict):
                rows.append(obj)
        return new_offset, rows
    except OSError:
        return offset, []


def _child_header_hint(path: Path) -> str:
    """Read the first few KB of a child transcript to match role/prompt when multiple children spawn."""
    try:
        with path.open("rb") as fh:
            head = fh.read(8192).decode("utf-8", errors="replace")
        return head.lower()
    except OSError:
        return ""


# ── Hermes SQLite child session mirror + live subagent registry bridge ─────────────────────────


def _db_create_child_session(
    db: Any,
    child_sid: str,
    *,
    parent_sid: str,
    subagent_id: str,
    title: str,
    model: str,
) -> bool:
    if db is None or not child_sid or not parent_sid:
        return False
    model_cfg = {
        "_delegate_from": parent_sid,
        "_subagent_id": subagent_id,
        "provider": "agy-acp",
    }
    try:
        lineage_kw: dict[str, Any] = {}
        try:
            from persistence.conversation.sessions import SessionLineageKind
            lineage_kw["lineage_kind"] = SessionLineageKind.DELEGATE
        except Exception:
            pass
        create = getattr(db, "create_session", None)
        if callable(create):
            create(
                child_sid,
                "subagent",
                model=model or None,
                model_config=model_cfg,
                parent_session_id=parent_sid,
                display_name=title[:120],
                **lineage_kw,
            )
            set_title = getattr(db, "set_session_title", None)
            if callable(set_title):
                try:
                    set_title(child_sid, title[:120])
                except Exception:
                    pass
            return True
        sessions = getattr(db, "sessions", None)
        if sessions is not None and callable(getattr(sessions, "create", None)):
            from persistence.conversation.sessions import NewSession
            sessions.create(
                NewSession(
                    session_id=child_sid,
                    source="subagent",
                    model=model or None,
                    model_config=model_cfg,
                    parent_session_id=parent_sid,
                    display_name=title[:120],
                    **lineage_kw,
                )
            )
            set_title = getattr(sessions, "set_title", None)
            if callable(set_title):
                try:
                    set_title(child_sid, title[:120])
                except Exception:
                    pass
            return True
    except Exception:
        logger.debug("agy subagent_watch: create child session %s failed", child_sid, exc_info=True)
    return False


def _redact_tool_calls(tool_calls: Any) -> Any:
    if not isinstance(tool_calls, list):
        return tool_calls
    out = []
    for item in tool_calls:
        if not isinstance(item, dict):
            continue
        copy_item = dict(item)
        if isinstance(copy_item.get("id"), str):
            clean_id = re.sub(r"_+", "_", re.sub(r"[^A-Za-z0-9_-]", "_", copy_item["id"].strip())).strip("_") or "agy_call"
            copy_item["id"] = clean_id[:64]
            copy_item.setdefault("call_id", copy_item["id"])
        fn = copy_item.get("function")
        if isinstance(fn, dict):
            copy_fn = dict(fn)
            if isinstance(copy_fn.get("name"), str):
                clean_name = re.sub(r"_+", "_", re.sub(r"[^A-Za-z0-9_-]", "_", copy_fn["name"].strip())).strip("_") or "agy_tool"
                copy_fn["name"] = clean_name[:64]
            if isinstance(copy_fn.get("arguments"), str):
                copy_fn["arguments"] = _safe_bounded_text(copy_fn["arguments"], _MAX_MIRROR_TOOL_CHARS)
            copy_item["function"] = copy_fn
        out.append(copy_item)
    return out


def _db_append_child_message(
    db: Any,
    child_sid: str,
    *,
    role: str,
    content: Any = None,
    reasoning: Optional[str] = None,
    tool_calls: Any = None,
    tool_call_id: Optional[str] = None,
    tool_name: Optional[str] = None,
) -> None:
    if db is None or not child_sid:
        return
    if role == "assistant" and content is None:
        content = ""
    if isinstance(content, str):
        content = _safe_bounded_text(content, _MAX_MIRROR_CONTENT_CHARS)
    if isinstance(reasoning, str):
        reasoning = _safe_bounded_text(reasoning, _MAX_MIRROR_REASONING_CHARS)
    if isinstance(tool_call_id, str) and tool_call_id:
        tool_call_id = (re.sub(r"_+", "_", re.sub(r"[^A-Za-z0-9_-]", "_", tool_call_id.strip())).strip("_") or "agy_call")[:64]
    if isinstance(tool_name, str) and tool_name:
        tool_name = (re.sub(r"_+", "_", re.sub(r"[^A-Za-z0-9_-]", "_", tool_name.strip())).strip("_") or "agy_tool")[:64]
    if tool_calls is not None:
        tool_calls = _redact_tool_calls(tool_calls)
    try:
        append = getattr(db, "append_message", None)
        if callable(append):
            append(
                child_sid,
                role,
                content=content,
                reasoning=reasoning,
                tool_calls=tool_calls,
                tool_call_id=tool_call_id,
                tool_name=tool_name,
            )
            return
        messages = getattr(db, "messages", None)
        if messages is not None and callable(getattr(messages, "append", None)):
            from persistence.conversation.messages import NewMessage
            live_row: dict[str, Any] = {
                "role": role,
                "content": content,
                "reasoning": reasoning,
                "tool_calls": tool_calls,
                "tool_call_id": tool_call_id,
                "tool_name": tool_name,
            }
            if reasoning:
                live_row["reasoning_content"] = reasoning
            messages.append(child_sid, NewMessage.from_live(live_row))
    except Exception:
        logger.debug("agy subagent_watch: append child message failed (%s)", child_sid, exc_info=True)


def _db_patch_child_model(db: Any, child_sid: str, model: str, agy_child_sid: str = "") -> None:
    if db is None or not child_sid or not (model or agy_child_sid):
        return
    try:
        if agy_child_sid:
            patch = getattr(db, "patch_session_model_config", None)
            if callable(patch):
                patch(child_sid, {"agy_child_conversation_id": agy_child_sid})
            else:
                sessions = getattr(db, "sessions", None)
                if sessions is not None and callable(getattr(sessions, "patch_model_config", None)):
                    sessions.patch_model_config(child_sid, {"agy_child_conversation_id": agy_child_sid})
    except Exception:
        logger.debug("agy subagent_watch: patch child config failed (%s)", child_sid, exc_info=True)


def _db_end_child_session(db: Any, child_sid: str, end_reason: str) -> None:
    if db is None or not child_sid:
        return
    try:
        end = getattr(db, "end_session", None)
        if callable(end):
            end(child_sid, end_reason)
            return
        sessions = getattr(db, "sessions", None)
        if sessions is not None and callable(getattr(sessions, "end", None)):
            sessions.end(child_sid, end_reason)
    except Exception:
        logger.debug("agy subagent_watch: end child session failed (%s)", child_sid, exc_info=True)


class _AgyChildProxyAgent:
    """Minimal agent-shaped proxy registered in ``tools.delegate_tool_registry`` while an ACP child runs.

    Satisfies ``gateway.session_ancillary.subagent_records`` / ``subagent_row`` so Desktop's 5s
    ``subagent.list`` poll keeps the live card mounted and exposes ``child_session_id`` for clicking.
    """

    def __init__(
        self,
        parent_agent: Any,
        *,
        child_session_id: str,
        parent_session_id: str,
        subagent_id: str,
        model: str = "",
    ) -> None:
        self.session_id = child_session_id
        self._parent_session_id = parent_session_id
        self._subagent_id = subagent_id
        self._delegation_id = subagent_id
        self._delegate_depth = 1
        self.model = model
        self._session_db = getattr(parent_agent, "_session_db", None)
        self.gateway_session_key = getattr(parent_agent, "gateway_session_key", None)
        try:
            self._delegate_parent_ref = weakref.ref(parent_agent) if parent_agent is not None else None
        except TypeError:
            self._delegate_parent_ref = lambda: parent_agent

    def steer(self, _text: str) -> bool:
        return False


def _registry_register(
    parent_agent: Any,
    proxy: _AgyChildProxyAgent,
    *,
    subagent_id: str,
    goal: str,
    model: str,
    parent_session_id: str,
) -> Optional[dict[str, Any]]:
    try:
        from tools import delegate_tool_registry as reg
    except Exception:
        return None
    owner_ui_sid = None
    try:
        from gateway.session_context import get_session_env
        owner_ui_sid = get_session_env("HERMES_UI_SESSION_ID", "") or None
    except Exception:
        owner_ui_sid = None
    record: dict[str, Any] = {
        "subagent_id": subagent_id,
        "parent_id": None,
        "depth": 0,
        "goal": goal,
        "delegation_id": subagent_id,
        "model": model or None,
        "started_at": time.time(),
        "status": "running",
        "tool_count": 0,
        "last_tool": "",
        "accepting_steer": False,
        "agent": proxy,
        "owner_agent_session_id": parent_session_id or None,
        "owner_session_id": owner_ui_sid,
        "owner_transport": None,
        "owner_session_record": None,
    }
    try:
        reg._register_subagent(record)
        return record
    except Exception:
        logger.debug("agy subagent_watch: registry register failed", exc_info=True)
        return None


def _registry_update(record: Optional[dict[str, Any]], **updates: Any) -> None:
    if record is None:
        return
    try:
        from tools import delegate_tool_registry as reg
        with reg._active_subagents_lock:
            for k, v in updates.items():
                if v is not None:
                    record[k] = v
    except Exception:
        pass


def _registry_unregister(subagent_id: str, proxy: Optional[_AgyChildProxyAgent]) -> None:
    if not subagent_id or proxy is None:
        return
    try:
        from tools import delegate_tool_registry as reg
        reg._unregister_subagent(subagent_id, agent=proxy)
    except Exception:
        logger.debug("agy subagent_watch: registry unregister failed", exc_info=True)


def _format_mirror_tool_output(tool_name: str, raw_content: str, *, failed: bool = False) -> str:
    raw = str(raw_content or "")
    cleaned = _TIMESTAMP_LINE_RE.sub("", raw).strip()
    cleaned = redact_secrets(cleaned)
    if len(cleaned) > _MAX_MIRROR_TOOL_CHARS:
        cleaned = cleaned[:_MAX_MIRROR_TOOL_CHARS].rstrip() + "\n… (truncated)"
    if tool_name == "read_file":
        return json.dumps({"content": cleaned or "(empty)"}, ensure_ascii=False)
    if tool_name == "terminal":
        m = _EXIT_CODE_RE.search(raw)
        if m:
            try:
                exit_code = int(m.group(1))
            except ValueError:
                exit_code = 1 if failed else 0
        else:
            exit_code = 1 if failed else 0
        return json.dumps({"output": cleaned, "exit_code": exit_code}, ensure_ascii=False)
    return json.dumps({"output": cleaned or "completed"}, ensure_ascii=False)


class _TrackedChild:
    __slots__ = (
        "call_id",
        "goal",
        "role",
        "started_at",
        "child_sid",
        "child_path",
        "child_offset",
        "model",
        "tool_count",
        "saw_send_message",
        "last_reply_text",
        "sent_report",
        "done",
        "emitted_steps",
        "hermes_child_sid",
        "db_ready",
        "proxy",
        "reg_record",
        "pending_tool_calls",
        "report_mirrored",
    )

    def __init__(self, call_id: str, goal: str, role: str, started_at: float) -> None:
        self.call_id = call_id
        self.goal = goal
        self.role = role
        self.started_at = started_at
        self.child_sid: str = ""
        self.child_path: Optional[Path] = None
        self.child_offset: int = 0
        self.model: str = ""
        self.tool_count: int = 0
        self.saw_send_message: bool = False
        self.last_reply_text: str = ""
        self.sent_report: str = ""
        self.done: bool = False
        self.emitted_steps: set[int] = set()
        self.hermes_child_sid: str = ""
        self.db_ready: bool = False
        self.proxy: Optional[_AgyChildProxyAgent] = None
        self.reg_record: Optional[dict[str, Any]] = None
        self.pending_tool_calls: deque[tuple[str, str]] = deque()
        self.report_mirrored: bool = False


class AgySubagentWatcher:
    """Turn-scoped watcher for AGY internal async subagents."""

    def __init__(
        self,
        agent: Any,
        *,
        parent_agy_sid: str = "",
        parent_hermes_sid: str = "",
        managed_home: Optional[Path] = None,
        recorded_tools: Optional[dict[str, dict[str, Any]]] = None,
    ) -> None:
        self._agent = agent
        self._db = getattr(agent, "_session_db", None)
        self._parent_hermes_sid = str(parent_hermes_sid or getattr(agent, "session_id", "") or "").strip()
        self._brain = _brain_root(managed_home)
        self._parent_sid = str(parent_agy_sid or "").strip()
        self._recorded_tools = recorded_tools
        self._turn_started_wall = time.time()
        self._emit_ctx = contextvars.copy_context()

        self._lock = threading.Lock()
        self._poll_lock = threading.Lock()
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._tracked: dict[str, _TrackedChild] = {}
        self._claimed_child_sids: set[str] = set()
        self._discovered_queue: list[str] = []
        self._discovered_first_seen: dict[str, float] = {}
        self._completed_by_parent: set[str] = set()
        self._all_finished_at: float = 0.0

        self._parent_path: Optional[Path] = _transcript_for(self._brain, self._parent_sid) if self._parent_sid else None
        self._parent_offset: int = 0
        if self._parent_path is not None:
            try:
                self._parent_offset = self._parent_path.stat().st_size
            except OSError:
                self._parent_offset = 0

    def set_parent_sid(self, sid: str) -> None:
        s = str(sid or "").strip()
        if not s or not _UUID_RE.fullmatch(s):
            return
        with self._lock:
            if s == self._parent_sid:
                return
            self._parent_sid = s
            self._parent_path = _transcript_for(self._brain, s)
            self._parent_offset = 0

    def _emit(self, event_type: str, name: Optional[str], preview: Optional[str], **kwargs: Any) -> None:
        progress = getattr(self._agent, "tool_progress_callback", None)
        if not callable(progress):
            return
        safe_preview = _safe_bounded_text(preview, _MAX_EMIT_PREVIEW_CHARS) if preview is not None else None
        safe_kwargs = dict(kwargs)
        if isinstance(safe_kwargs.get("goal"), str):
            safe_kwargs["goal"] = _safe_bounded_text(safe_kwargs["goal"], _MAX_EMIT_GOAL_CHARS)
        if isinstance(safe_kwargs.get("summary"), str):
            safe_kwargs["summary"] = _safe_bounded_text(safe_kwargs["summary"], _MAX_EMIT_SUMMARY_CHARS)
        try:
            self._emit_ctx.copy().run(progress, event_type, name, safe_preview, None, **safe_kwargs)
        except Exception:
            logger.debug("agy subagent_watch: emit %s failed", event_type, exc_info=True)

    def _set_recorded_result(self, child: _TrackedChild, *, status: str, summary: str, duration_s: float) -> None:
        if self._recorded_tools is None:
            return
        entry = self._recorded_tools.get(child.call_id)
        if not isinstance(entry, dict):
            return
        safe_summary = _safe_bounded_text(summary, _MAX_EMIT_SUMMARY_CHARS)
        row_status = "ok" if status == "completed" else ("incomplete" if status == "incomplete" else "error")
        res_row: dict[str, Any] = {
            "status": row_status,
            "summary": safe_summary,
            "duration_seconds": duration_s,
        }
        if child.model:
            res_row["model"] = child.model
        if child.hermes_child_sid:
            res_row["session_id"] = child.hermes_child_sid
        payload: dict[str, Any] = {
            "status": row_status,
            "delegation_id": child.call_id,
            "summary": safe_summary,
            "results": [res_row],
        }
        if child.hermes_child_sid:
            payload["child_session_id"] = child.hermes_child_sid
        entry["result"] = json.dumps(payload, ensure_ascii=False)
        entry["error"] = status != "completed"

    def _init_child_mirror(self, child: _TrackedChild) -> None:
        if child.hermes_child_sid:
            return
        child_sid = f"agy_sub_{secrets.token_hex(8)}"
        child.hermes_child_sid = child_sid
        parent_model = _clean_model(getattr(self._agent, "model", ""))
        safe_goal = _safe_bounded_text(child.goal, _MAX_EMIT_GOAL_CHARS)
        title = _safe_bounded_text(f"Subagent: {child.role or safe_goal[:48]}", 120)
        if self._db is not None and self._parent_hermes_sid:
            ok = _db_create_child_session(
                self._db,
                child_sid,
                parent_sid=self._parent_hermes_sid,
                subagent_id=child.call_id,
                title=title,
                model=child.model or parent_model,
            )
            child.db_ready = ok
            if ok:
                task_prompt = f"[{child.role}]\n\n{safe_goal}" if child.role and child.role not in safe_goal else safe_goal
                _db_append_child_message(self._db, child_sid, role="user", content=task_prompt)
        child.proxy = _AgyChildProxyAgent(
            self._agent,
            child_session_id=child_sid,
            parent_session_id=self._parent_hermes_sid,
            subagent_id=child.call_id,
            model=child.model or parent_model,
        )
        child.reg_record = _registry_register(
            self._agent,
            child.proxy,
            subagent_id=child.call_id,
            goal=safe_goal,
            model=child.model or parent_model,
            parent_session_id=self._parent_hermes_sid,
        )

    def register(
        self,
        call_id: str,
        *,
        goal: str,
        role: str = "",
        raw_output: str = "",
    ) -> None:
        """Start watching one ``invoke_subagent`` call and emit ``subagent.start`` immediately."""
        cid = str(call_id or "").strip()
        if not cid:
            return
        self._emit_ctx = contextvars.copy_context()
        goal_txt = str(goal or role or "Delegated task").strip()
        role_txt = str(role or "").strip()
        explicit_child = ""
        if raw_output:
            m = _SUBAGENT_CID_RE.search(str(raw_output))
            if m and _UUID_RE.fullmatch(m.group(1)):
                explicit_child = m.group(1)

        is_new = False
        child_ref: Optional[_TrackedChild] = None
        with self._lock:
            existing = self._tracked.get(cid)
            if existing is None:
                child = _TrackedChild(cid, goal_txt, role_txt, time.monotonic())
                if explicit_child and explicit_child not in self._claimed_child_sids:
                    child.child_sid = explicit_child
                    self._claimed_child_sids.add(explicit_child)
                self._tracked[cid] = child
                # A new subagent started in a later batch of the same turn invalidates any earlier
                # "All your subagents have finished" notice from previous batches.
                self._all_finished_at = 0.0
                child_ref = child
                is_new = True
            else:
                if goal_txt and not existing.goal:
                    existing.goal = goal_txt
                if role_txt and not existing.role:
                    existing.role = role_txt
                if explicit_child and not existing.child_sid and explicit_child not in self._claimed_child_sids:
                    existing.child_sid = explicit_child
                    self._claimed_child_sids.add(explicit_child)
                child_ref = existing
            need_thread = self._thread is None and not self._stop.is_set()
            if need_thread:
                self._thread = threading.Thread(target=self._run, daemon=True, name="agy-subagent-watch")

        if is_new and child_ref is not None:
            self._init_child_mirror(child_ref)
            if child_ref.child_sid and child_ref.db_ready:
                _db_patch_child_model(self._db, child_ref.hermes_child_sid, child_ref.model, child_ref.child_sid)
            start_note = f"启动子代理 · {role_txt}" if role_txt else "启动后台子代理…"
            self._emit(
                "subagent.start",
                "delegate_task",
                start_note,
                subagent_id=cid,
                delegation_id=cid,
                child_session_id=child_ref.hermes_child_sid or None,
                goal=goal_txt,
                model=child_ref.model or None,
                status="running",
                task_count=1,
                task_index=0,
            )
            if need_thread and self._thread is not None:
                self._thread.start()

    def _ensure_parent_path(self) -> Optional[Path]:
        if self._parent_path is not None and self._parent_path.is_file():
            return self._parent_path
        if self._parent_sid:
            self._parent_path = _transcript_for(self._brain, self._parent_sid)
            return self._parent_path
        return None

    def _poll_parent(self) -> None:
        ppath = self._ensure_parent_path()
        if ppath is None:
            return
        new_off, rows = _read_new_jsonl(ppath, self._parent_offset)
        self._parent_offset = new_off
        if not rows:
            return
        for obj in rows:
            t = obj.get("type")
            content = str(obj.get("content") or "")
            if t == "GENERIC" and "Created the following subagent" in content:
                for m in _SUBAGENT_CID_RE.finditer(content):
                    sid = m.group(1)
                    if _UUID_RE.fullmatch(sid) and sid not in self._claimed_child_sids and sid not in self._discovered_queue:
                        self._discovered_queue.append(sid)
                        self._discovered_first_seen.setdefault(sid, time.monotonic())
            elif t == "SYSTEM_MESSAGE":
                if (
                    "All your subagents and background tasks have finished" in content
                    and ("sender=system" in content or not _SENDER_RE.search(content))
                ):
                    self._all_finished_at = time.monotonic()

    def _bind_discovered_children(self) -> None:
        if not self._discovered_queue:
            return
        with self._lock:
            unbound = [c for c in self._tracked.values() if not c.done and not c.child_sid]
        if not unbound:
            return
        now = time.monotonic()
        remaining: list[str] = []
        for sid in self._discovered_queue:
            if sid in self._claimed_child_sids:
                self._discovered_first_seen.pop(sid, None)
                continue
            first_seen = self._discovered_first_seen.setdefault(sid, now)
            tp = _transcript_for(self._brain, sid)
            hint = _child_header_hint(tp) if tp is not None else ""
            chosen: Optional[_TrackedChild] = None
            if len(unbound) == 1:
                chosen = unbound[0]
            elif hint:
                for cand in unbound:
                    needle = (cand.role or cand.goal[:40]).strip().lower()
                    escaped = json.dumps(needle, ensure_ascii=False)[1:-1].lower() if needle else ""
                    if needle and (needle in hint or (escaped and escaped in hint)):
                        chosen = cand
                        break
            if chosen is None and unbound:
                if len(unbound) > 1 and (not hint or (now - first_seen) < _BIND_GRACE_S):
                    remaining.append(sid)
                    continue
                chosen = unbound[0]
            if chosen is not None:
                chosen.child_sid = sid
                chosen.child_path = tp
                self._claimed_child_sids.add(sid)
                self._discovered_first_seen.pop(sid, None)
                if chosen.db_ready:
                    _db_patch_child_model(self._db, chosen.hermes_child_sid, chosen.model, sid)
                unbound.remove(chosen)
            else:
                remaining.append(sid)
        self._discovered_queue = remaining

    def _complete_child(
        self,
        child: _TrackedChild,
        *,
        status: str = "completed",
        fallback_summary: str = "",
        end_reason: str = "",
    ) -> None:
        if child.done:
            return
        child.done = True
        duration_s = round(max(0.1, time.monotonic() - child.started_at), 1)
        summary = ""
        if status == "completed" and child.last_reply_text:
            summary = _clean_one_line_summary(child.last_reply_text, 120)
        if not summary:
            if fallback_summary:
                summary = fallback_summary
            elif status in ("interrupted", "cancelled"):
                summary = "已中断"
            elif status == "incomplete":
                summary = "主回合结束时未收到子任务完成回执"
            elif child.tool_count > 0:
                role_part = f"{child.role} · " if child.role else ""
                summary = f"{role_part}已完成（执行 {child.tool_count} 次工具调用）"
            else:
                role_part = f"{child.role} · " if child.role else ""
                summary = f"{role_part}已完成并回传主代理"

        # Finalize mirrored child session in state.db before unregistering.
        if child.db_ready and child.hermes_child_sid:
            pending_tool_outcome = "completed" if status == "completed" else status
            while child.pending_tool_calls:
                tc_id, tc_name = child.pending_tool_calls.popleft()
                _db_append_child_message(
                    self._db,
                    child.hermes_child_sid,
                    role="tool",
                    tool_call_id=tc_id,
                    tool_name=tc_name,
                    content=json.dumps({"output": pending_tool_outcome}, ensure_ascii=False),
                )
            if status == "completed" and child.sent_report and not child.report_mirrored:
                child.report_mirrored = True
                _db_append_child_message(
                    self._db,
                    child.hermes_child_sid,
                    role="assistant",
                    content=child.sent_report,
                )
            elif (status != "completed" or not child.last_reply_text) and not child.report_mirrored:
                child.report_mirrored = True
                _db_append_child_message(
                    self._db,
                    child.hermes_child_sid,
                    role="assistant",
                    content=summary,
                )
            _db_end_child_session(
                self._db,
                child.hermes_child_sid,
                end_reason or ("completed" if status == "completed" else status),
            )

        _registry_unregister(child.call_id, child.proxy)
        self._set_recorded_result(child, status=status, summary=summary, duration_s=duration_s)
        self._emit(
            "subagent.complete",
            None,
            None,
            subagent_id=child.call_id,
            delegation_id=child.call_id,
            child_session_id=child.hermes_child_sid or None,
            goal=child.goal,
            model=child.model or None,
            status=status,
            summary=summary,
            duration_seconds=duration_s,
            tool_count=child.tool_count,
            task_count=1,
            task_index=0,
        )

    def _all_finished_applies_to(self, child: _TrackedChild) -> bool:
        """Only honor an 'all finished' notice that arrived meaningfully after this child started."""
        return (
            self._all_finished_at > 0.0
            and self._all_finished_at > child.started_at + 1.5
            and (bool(child.child_sid) or (time.monotonic() - child.started_at) >= 3.0)
        )

    def _poll_child(self, child: _TrackedChild) -> None:
        if child.done:
            return
        if not child.child_sid:
            if self._all_finished_applies_to(child):
                self._complete_child(child)
            return
        if child.child_path is None:
            child.child_path = _transcript_for(self._brain, child.child_sid)
        if child.child_path is not None:
            new_off, rows = _read_new_jsonl(child.child_path, child.child_offset)
            child.child_offset = new_off
            for obj in rows:
                t = obj.get("type")
                step_idx = obj.get("step_index")
                if t == "PLANNER_RESPONSE":
                    m = _clean_model(obj.get("model"))
                    if m and m != child.model:
                        child.model = m
                        if child.proxy is not None:
                            child.proxy.model = m
                        _registry_update(child.reg_record, model=m)
                    thinking = _safe_bounded_text(str(obj.get("thinking") or "").strip(), _MAX_MIRROR_REASONING_CHARS)
                    content = _safe_bounded_text(str(obj.get("content") or "").strip(), _MAX_MIRROR_CONTENT_CHARS)
                    tcs = obj.get("tool_calls")
                    if isinstance(tcs, list) and tcs:
                        mirror_calls: list[dict[str, Any]] = []
                        emitted_events: list[tuple[str, str]] = []
                        step_has_send_message = False
                        step_has_other_tool = False
                        for tc in tcs:
                            if not isinstance(tc, dict):
                                continue
                            raw_tc_name = str(tc.get("name") or "").lower()
                            native_name, native_args, preview = _shape_child_tool(tc)
                            preview = _safe_bounded_text(preview, _MAX_EMIT_PREVIEW_CHARS)
                            if "send_message" in raw_tc_name:
                                step_has_send_message = True
                                msg_body = str(_tc_args(tc).get("Message") or _tc_args(tc).get("message") or "").strip()
                                if msg_body:
                                    child.sent_report = _safe_bounded_text(msg_body, _MAX_MIRROR_CONTENT_CHARS)
                            elif native_name != "update_focus":
                                step_has_other_tool = True
                            if preview:
                                child.tool_count += 1
                                tc_id = f"{child.call_id}_t{child.tool_count}"
                                emit_name = "delegate_task" if native_name in ("send_message", "update_focus") else native_name
                                emitted_events.append((emit_name, preview))
                                if native_name != "update_focus":
                                    mirror_calls.append(
                                        {
                                            "id": tc_id,
                                            "type": "function",
                                            "function": {
                                                "name": native_name,
                                                "arguments": _safe_bounded_text(
                                                    json.dumps(native_args, ensure_ascii=False),
                                                    _MAX_MIRROR_TOOL_CHARS,
                                                ),
                                            },
                                        }
                                    )
                                    child.pending_tool_calls.append((tc_id, native_name))
                        if step_has_other_tool:
                            child.saw_send_message = False
                        elif step_has_send_message:
                            child.saw_send_message = True
                        if child.db_ready and child.hermes_child_sid and (mirror_calls or thinking or content):
                            _db_append_child_message(
                                self._db,
                                child.hermes_child_sid,
                                role="assistant",
                                content=content or None,
                                reasoning=thinking or None,
                                tool_calls=mirror_calls or None,
                            )
                        for emit_name, preview in emitted_events:
                            _registry_update(
                                child.reg_record,
                                tool_count=child.tool_count,
                                last_tool=emit_name,
                                model=child.model or None,
                            )
                            self._emit(
                                "subagent.tool",
                                emit_name,
                                preview,
                                subagent_id=child.call_id,
                                delegation_id=child.call_id,
                                child_session_id=child.hermes_child_sid or None,
                                goal=child.goal,
                                model=child.model or None,
                                tool_count=child.tool_count,
                                task_count=1,
                                task_index=0,
                            )
                    else:
                        if content:
                            child.last_reply_text = content
                        if child.db_ready and child.hermes_child_sid and (content or thinking):
                            _db_append_child_message(
                                self._db,
                                child.hermes_child_sid,
                                role="assistant",
                                content=content or None,
                                reasoning=thinking or None,
                            )
                            if content and not child.sent_report:
                                child.report_mirrored = True
                        has_pending_work = any(tc_name != "send_message" for _tc_id, tc_name in child.pending_tool_calls)
                        if child.saw_send_message and not has_pending_work and str(obj.get("status") or "").upper() == "DONE":
                            self._complete_child(child)
                            return
                elif t == "GENERIC":
                    content = str(obj.get("content") or "")
                    failed = str(obj.get("status") or "").upper() in ("ERROR", "FAILED")
                    if child.pending_tool_calls:
                        tc_id, tc_name = child.pending_tool_calls.popleft()
                        if tc_name == "send_message" and "Message sent to" in content:
                            child.saw_send_message = True
                        if child.db_ready and child.hermes_child_sid:
                            _db_append_child_message(
                                self._db,
                                child.hermes_child_sid,
                                role="tool",
                                tool_call_id=tc_id,
                                tool_name=tc_name,
                                content=_format_mirror_tool_output(tc_name, content, failed=failed),
                            )
                    elif "Message sent to" in content:
                        child.saw_send_message = True
                if isinstance(step_idx, int):
                    child.emitted_steps.add(step_idx)

        if child.child_sid in self._completed_by_parent or self._all_finished_applies_to(child):
            self._complete_child(child)

    def _poll_once(self) -> None:
        with self._poll_lock:
            self._poll_parent()
            self._bind_discovered_children()
            with self._lock:
                active = [c for c in self._tracked.values() if not c.done]
            for child in active:
                self._poll_child(child)

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                self._poll_once()
            except Exception:
                logger.debug("agy subagent_watch poll error", exc_info=True)
            self._stop.wait(_POLL_INTERVAL_S)

    def finish_turn(self, *, cancelled: bool = False) -> None:
        """Stop background polling and settle any still-open subagent rows cleanly."""
        self._stop.set()
        t = self._thread
        if t is not None and t.is_alive():
            t.join(timeout=1.0)
        try:
            self._poll_once()
        except Exception:
            pass
        with self._lock:
            remaining = [c for c in self._tracked.values() if not c.done]
        for child in remaining:
            if cancelled:
                self._complete_child(
                    child,
                    status="interrupted",
                    fallback_summary="已随主回合中断",
                    end_reason="interrupted",
                )
            else:
                self._complete_child(
                    child,
                    status="incomplete",
                    fallback_summary="主回合结束时未收到子任务完成回执",
                    end_reason="parent_turn_ended_unconfirmed",
                )
