"""Upstream ACP context occupancy for the status bar (agy acp whole-turn provider).

The live ``agy acp`` CLI reports how full ITS context is via ACP ``usage_update`` session
updates — ``{"sessionId": …, "update": {"sessionUpdate": "usage_update", "used": N, "size": M}}``
— on session/new, prompt, resume and compact. These are CONTEXTUAL occupancy figures (the
upstream CLI's own window accounting, often estimates), never cumulative billed tokens.

The transport (``adapter.py``) matches the update to the session it belongs to and calls
:func:`record_native_usage` here; this module only records, persists and serves the figure.
The status bar (``gateway/session_usage.py`` → Desktop ``session.usage`` frames) reads the
latest view per ML AI Code session. Rules it promises:

* ``0`` is a valid reading (a fresh CLI session reports ``used: 0``) — never rewritten.
* An unparseable or missing number is UNKNOWN (``None``), never an invented value.
* Views are keyed by the ML AI Code session id, so two chats (or two profiles — the session
  store is per profile) can never see each other's numbers.
* The persisted view lives in its OWN ``sessions.model_config`` key, never the runtime
  handle key (``adapter.STATE_KEY``): a usage write can never clobber the ACP handle.
"""

from __future__ import annotations

import json
import logging
import os
from pathlib import Path
import re
import threading
import time
from typing import Any, Optional

logger = logging.getLogger(__name__)

#: ``sessions.model_config`` key holding the last usage view. Distinct from
#: ``adapter.STATE_KEY`` (the runtime handle) by design — see module docstring.
CONFIG_KEY = "agy_acp_usage"

#: Sessions kept in memory when the session DB is unavailable (mirrors adapter.py).
_MEMORY_LIMIT = 64

_lock = threading.Lock()
# (hermes home key, hermes session id) → last usage view. The home key scopes the slot per
# profile: one process may serve many profiles and their session stores are distinct.
_memory: dict[tuple[str, str], dict[str, Any]] = {}


def _coerce(value: Any) -> Optional[int]:
    """A non-negative int from the wire, or None (unknown). ``0`` passes; junk never becomes 0."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value if value >= 0 else None
    if isinstance(value, float) and value == value and value >= 0 and value.is_integer():
        return int(value)
    return None


def _view(used: Any, size: Any) -> dict[str, Any]:
    return {"provider": "agy-acp", "used": _coerce(used), "size": _coerce(size), "updated_at_ms": int(time.time() * 1000)}


def _clean_view(value: Any) -> Optional[dict[str, Any]]:
    """A persisted/mirrored dict back into a view, or None when it is not one."""
    if not isinstance(value, dict) or ("used" not in value and "size" not in value):
        return None
    updated = value.get("updated_at_ms")
    return {
        "used": _coerce(value.get("used")),
        "size": _coerce(value.get("size")),
        **({"updated_at_ms": updated} if isinstance(updated, int) and not isinstance(updated, bool) else {}),
    }


def _home_key() -> str:
    try:
        from hermes_constants import hermes_home_key

        key = hermes_home_key()
        if key:
            return str(key)
    except Exception:
        pass
    try:
        from hermes_constants import get_hermes_home

        return os.path.realpath(str(get_hermes_home()))
    except Exception:
        pass
    env_home = os.environ.get("HERMES_HOME", "").strip()
    if env_home:
        return os.path.realpath(os.path.expanduser(env_home))
    return os.path.realpath(str(Path.home() / ".hermes"))


def _session_id_of(hermes_session_id: Any) -> str:
    return str(hermes_session_id or "").strip()


# ── persistence (the same two session-store shapes adapter.py tolerates) ─────────────────────


def _db_reader(db: Any):
    sessions = getattr(db, "sessions", None)
    if callable(getattr(db, "get_session_model_config_value", None)):
        return lambda session_id: db.get_session_model_config_value(session_id, CONFIG_KEY)
    reader = getattr(sessions, "get_model_config_value", None)
    if callable(reader):
        return lambda session_id: reader(session_id, CONFIG_KEY)
    return None


def _db_writer(db: Any):
    if callable(getattr(db, "patch_session_model_config", None)):
        return lambda session_id, patch: db.patch_session_model_config(session_id, patch)
    sessions = getattr(db, "sessions", None)
    writer = getattr(sessions, "patch_model_config", None)
    if callable(writer):
        return lambda session_id, patch: writer(session_id, patch)
    return None


def _persist(agent: Any, session_id: str, view: dict[str, Any]) -> None:
    db = getattr(agent, "_session_db", None)
    if db is None or not session_id:
        return
    writer = _db_writer(db)
    if writer is None:
        return
    try:
        writer(session_id, {CONFIG_KEY: dict(view)})
    except Exception:
        # The turn already ran; a usage write may fail on a session without a stored row.
        logger.debug("agy acp: native usage write failed", exc_info=True)


# ── the contract the adapter calls ────────────────────────────────────────────────────────────


def record_native_usage(
    agent: Any, hermes_session_id: Any, used: Any, size: Any, *, persist: bool = True,
) -> Optional[dict[str, Any]]:
    """Record one upstream ``usage_update`` for *hermes_session_id*; the view, or None.

    When ``persist=False`` (used mid-stream on the ACP stdout reader thread), only the in-memory
    live agent mirror and process table are updated; the caller flushes SQLite once at turn end.
    """
    session_id = _session_id_of(hermes_session_id)
    if not session_id:
        return None
    view = _view(used, size)
    try:
        mirror = getattr(agent, "_agy_acp_native_usage", None)
        mirror = dict(mirror) if isinstance(mirror, dict) else {}
        mirror[session_id] = dict(view)
        try:
            agent._agy_acp_native_usage = mirror  # a dedicated attr: nothing else writes this name
        except AttributeError:  # a frozen/locked agent still gets the persisted copy
            pass
    except Exception:
        logger.debug("agy acp: native usage mirror failed", exc_info=True)
    with _lock:
        key = (_home_key(), session_id)
        if len(_memory) >= _MEMORY_LIMIT and key not in _memory:
            _memory.pop(next(iter(_memory)))
        _memory[key] = dict(view)
    if persist:
        _persist(agent, session_id, view)
    live_cb = getattr(agent, "_live_usage_callback", None)
    if callable(live_cb):
        try:
            live_cb(session_id)
        except Exception:
            logger.debug("agy acp: live usage callback failed", exc_info=True)
    return dict(view)


def read_native_usage(agent: Any, hermes_session_id: Any) -> Optional[dict[str, Any]]:
    """The latest view for *hermes_session_id*: the live mirror first, then the persisted one.

    Returns None when this session never reported usage — callers show an explicit unknown,
    never another session's figure and never a fabricated number.
    """
    session_id = _session_id_of(hermes_session_id)
    if not session_id:
        return None
    mirror = getattr(agent, "_agy_acp_native_usage", None)
    if isinstance(mirror, dict) and session_id in mirror:
        view = _clean_view(mirror.get(session_id))
        if view is not None:
            return view
    with _lock:
        view = _clean_view(_memory.get((_home_key(), session_id)))
    if view is not None:
        return view
    db = getattr(agent, "_session_db", None)
    reader = _db_reader(db) if db is not None else None
    if reader is None:
        return None
    try:
        return _clean_view(reader(session_id))
    except Exception:
        logger.debug("agy acp: native usage read failed", exc_info=True)
        return None


# ── AGY local session transcript accounting & context breakdown ──────────────────────────────

_UUID_RE = re.compile(r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")
_HERMES_CONTEXT_RE = re.compile(
    r"<(?:context-reference|hermes-context)\b[^>]*>.*?</(?:context-reference|hermes-context)>",
    re.DOTALL,
)


def transcript_path(agy_session_id: Any, managed_home: Any = None) -> Optional[Path]:
    """Path to ``agy``'s local ``transcript.jsonl`` for *agy_session_id*, or None if invalid/absent."""
    sid = str(agy_session_id or "").strip()
    if not _UUID_RE.fullmatch(sid):
        return None
    try:
        base = Path(managed_home).expanduser() if managed_home else Path.home()
        root = (base / ".gemini" / "antigravity-cli" / "brain").resolve()
        candidate = root / sid / ".system_generated" / "logs" / "transcript.jsonl"
        resolved = candidate.resolve()
        resolved.relative_to(root)
        if not resolved.is_file():
            return None
        return resolved
    except Exception:
        return None


def transcript_step_watermark(agy_session_id: Any, managed_home: Any = None) -> int:
    """Highest ``step_index`` currently on disk in ``transcript.jsonl``, or ``-1``."""
    path = transcript_path(agy_session_id, managed_home)
    if path is None:
        return -1
    try:
        size = path.stat().st_size
        if size <= 0:
            return -1
        with path.open("rb") as fh:
            window = 65536
            while True:
                from_start = size <= window
                if from_start:
                    fh.seek(0)
                else:
                    fh.seek(size - window)
                    fh.readline()  # discard partial leading line at the seek boundary
                tail = fh.read().decode("utf-8", errors="replace")
                highest = -1
                for raw_line in tail.splitlines():
                    raw_line = raw_line.strip()
                    if not raw_line:
                        continue
                    try:
                        obj = json.loads(raw_line)
                    except Exception:
                        continue
                    if not isinstance(obj, dict):
                        continue
                    idx = obj.get("step_index")
                    if isinstance(idx, int) and not isinstance(idx, bool) and idx > highest:
                        highest = idx
                if highest >= 0 or from_start:
                    return highest
                window *= 4
    except Exception:
        return -1


def estimate_text_tokens(text: Any) -> int:
    """Fast token estimate (~1 tok/CJK char, ~1 tok/4 ASCII chars)."""
    if not isinstance(text, str) or not text:
        return 0
    cjk = 0
    other = 0
    for ch in text:
        code = ord(ch)
        if 0x2E80 <= code <= 0x9FFF or 0xAC00 <= code <= 0xD7AF or 0xF900 <= code <= 0xFAFF:
            cjk += 1
        else:
            other += 1
    return cjk + (other + 3) // 4


_MAX_TRANSCRIPT_SCAN_LINES = 50_000
_MAX_TRANSCRIPT_LINE_BYTES = 4 * 1024 * 1024


def _read_transcript_steps(path: Path) -> list[dict[str, Any]]:
    steps: list[dict[str, Any]] = []
    try:
        with path.open("rb") as fh:
            for idx, raw_line in enumerate(fh):
                if idx >= _MAX_TRANSCRIPT_SCAN_LINES:
                    break
                if len(raw_line) > _MAX_TRANSCRIPT_LINE_BYTES:
                    continue
                line = raw_line.strip()
                if not line:
                    continue
                try:
                    obj = json.loads(line.decode("utf-8", errors="replace"))
                except Exception:
                    continue
                if isinstance(obj, dict):
                    steps.append(obj)
    except Exception:
        return []
    return steps


def _compact_planner_row(obj: dict[str, Any]) -> dict[str, Any]:
    """Keep only the minimal numeric/settlement fields needed for turn usage accounting."""
    tool_calls = obj.get("tool_calls")
    content = obj.get("content")
    output_tokens = _coerce(obj.get("output_tokens"))
    reasoning_tokens = _coerce(obj.get("reasoning_tokens"))
    reasoning_source = "transcript" if reasoning_tokens is not None else "unknown"
    if reasoning_tokens is None:
        thinking = obj.get("thinking")
        if isinstance(thinking, str) and thinking.strip():
            reasoning_tokens = estimate_text_tokens(thinking)
            if output_tokens is not None:
                reasoning_tokens = min(reasoning_tokens, max(0, output_tokens - estimate_text_tokens(content)))
            reasoning_source = "transcript_estimate"
    return {
        "type": "PLANNER_RESPONSE",
        "step_index": obj.get("step_index"),
        "input_tokens": _coerce(obj.get("input_tokens")),
        "cache_read_tokens": _coerce(obj.get("cache_read_tokens")),
        "cache_write_tokens": _coerce(obj.get("cache_write_tokens")),
        "output_tokens": output_tokens,
        "reasoning_tokens": reasoning_tokens,
        "reasoning_tokens_source": reasoning_source,
        "tool_calls": [None] * len(tool_calls) if isinstance(tool_calls, list) else None,
        "content": "1" if isinstance(content, str) and bool(content.strip()) else "",
    }


def _scan_transcript_incremental(
    path: Path,
    *,
    after_step: int,
    state: dict[str, Any],
) -> tuple[list[dict[str, Any]], Optional[str]]:
    """Incrementally scan only newly appended bytes of ``transcript.jsonl`` after *after_step*."""
    try:
        st = path.stat()
    except OSError:
        return state["planner_rows"], state["last_trailing_type"]

    size = st.st_size
    offset = state["offset"]
    if size == offset and st.st_mtime_ns == state["mtime_ns"]:
        return state["planner_rows"], state["last_trailing_type"]

    if size < offset:
        # File truncated/rotated: reset incremental cursor.
        offset = 0
        state["planner_rows"] = []
        state["last_trailing_type"] = None
        state["seen_steps"] = set()

    try:
        with path.open("rb") as fh:
            if offset == 0 and after_step >= 0 and size > 262_144:
                # Start from an expanding tail window so large historic transcripts are not reparsed.
                window = 262_144
                seek_pos = 0
                while True:
                    if size <= window:
                        seek_pos = 0
                        break
                    fh.seek(size - window)
                    fh.readline()  # align to next full line
                    candidate_pos = fh.tell()
                    found_boundary = False
                    for probe_idx in range(256):
                        raw = fh.readline(_MAX_TRANSCRIPT_LINE_BYTES + 1)
                        if not raw:
                            break
                        if len(raw) > _MAX_TRANSCRIPT_LINE_BYTES:
                            continue
                        if b'"step_index"' not in raw:
                            continue
                        try:
                            probe = json.loads(raw.decode("utf-8", errors="replace"))
                        except Exception:
                            continue
                        if isinstance(probe, dict):
                            pidx = probe.get("step_index")
                            if isinstance(pidx, int) and not isinstance(pidx, bool) and pidx <= after_step:
                                found_boundary = True
                            break
                    if found_boundary:
                        seek_pos = candidate_pos
                        break
                    window *= 4
                fh.seek(seek_pos)
            else:
                fh.seek(offset)

            lines_read = 0
            while lines_read < _MAX_TRANSCRIPT_SCAN_LINES:
                line_start = fh.tell()
                raw_line = fh.readline(_MAX_TRANSCRIPT_LINE_BYTES + 1)
                if not raw_line:
                    break
                if len(raw_line) > _MAX_TRANSCRIPT_LINE_BYTES:
                    # Drain rest of oversized line to stay aligned on newline boundary.
                    if not raw_line.endswith(b"\n"):
                        while True:
                            chunk = fh.readline(65536)
                            if not chunk or chunk.endswith(b"\n"):
                                break
                    lines_read += 1
                    continue
                if not raw_line.endswith(b"\n"):
                    # Wait for writer to finish flushing the trailing line unless it's valid JSON at EOF.
                    stripped_eof = raw_line.strip()
                    if not stripped_eof:
                        break
                    try:
                        obj = json.loads(stripped_eof.decode("utf-8", errors="replace"))
                    except Exception:
                        fh.seek(line_start)
                        break
                else:
                    stripped = raw_line.strip()
                    if not stripped:
                        lines_read += 1
                        continue
                    try:
                        obj = json.loads(stripped.decode("utf-8", errors="replace"))
                    except Exception:
                        lines_read += 1
                        continue
                lines_read += 1
                if not isinstance(obj, dict):
                    continue
                idx = obj.get("step_index")
                if not (isinstance(idx, int) and not isinstance(idx, bool) and idx > after_step):
                    continue
                rec_type = obj.get("type")
                state["last_trailing_type"] = rec_type
                if rec_type == "PLANNER_RESPONSE" and idx not in state["seen_steps"]:
                    state["seen_steps"].add(idx)
                    state["planner_rows"].append(_compact_planner_row(obj))
            state["offset"] = fh.tell()
            state["mtime_ns"] = st.st_mtime_ns
    except OSError:
        pass
    return state["planner_rows"], state["last_trailing_type"]


def _transcript_turn_settled(
    steps: list[dict[str, Any]],
    planner_rows: list[dict[str, Any]],
    *,
    after_step: int,
    thought_chars: int,
    text_chars: int,
    tool_calls: int,
    last_trailing_type: Optional[str] = None,
) -> bool:
    """True when ``transcript.jsonl`` appears caught up with this turn's streamed events."""
    if not (thought_chars or text_chars or tool_calls):
        return True
    if not planner_rows:
        return False
    if tool_calls > 0:
        tr_tools = sum(
            len(row.get("tool_calls"))
            for row in planner_rows
            if isinstance(row.get("tool_calls"), list)
        )
        if tr_tools < tool_calls:
            return False
    if text_chars > 0:
        has_content = any(isinstance(row.get("content"), str) and bool(row["content"].strip()) for row in planner_rows)
        if last_trailing_type is None and steps:
            trailing = [row for row in steps if isinstance(row.get("step_index"), int) and row["step_index"] > after_step]
            last_trailing_type = trailing[-1].get("type") if trailing else None
        if not has_content or (last_trailing_type is not None and last_trailing_type != "PLANNER_RESPONSE"):
            return False
    return True


def _turn_token_source(step_sources: set[str]) -> str:
    """Summarize provenance without implying that a known subtotal covers missing steps."""
    known = step_sources - {"unknown"}
    if not known:
        return "unknown"
    source = next(iter(known)) if len(known) == 1 else "mixed"
    return f"partial_{source}" if "unknown" in step_sources else source


def collect_turn_usage(
    agy_session_id: Any,
    *,
    after_step: int = -1,
    gen_seconds: float = 0.0,
    started_at: Optional[float] = None,
    ended_at: Optional[float] = None,
    first_chunk_at: Optional[float] = None,
    thought_chars: int = 0,
    text_chars: int = 0,
    completed_segments: int = 0,
    tool_calls: int = 0,
    managed_home: Any = None,
) -> Optional[dict[str, Any]]:
    """Collect real per-step token counts from ``transcript.jsonl`` (or estimate from streamed text)
    together with pure model generation duration for ``t/s`` and ``state.db`` accounting.

    Token amounts stay numeric for the host. The per-field sources distinguish a reported
    zero from unknown (numeric fallback zero) and a known subtotal from a complete count.
    """
    path = transcript_path(agy_session_id, managed_home)
    planner_rows: list[dict[str, Any]] = []
    if path is not None:
        scan_state: dict[str, Any] = {
            "offset": 0,
            "mtime_ns": -1,
            "planner_rows": [],
            "last_trailing_type": None,
            "seen_steps": set(),
        }
        settle_deadline = time.monotonic() + 0.30
        while True:
            planner_rows, last_trailing_type = _scan_transcript_incremental(
                path, after_step=after_step, state=scan_state
            )
            if _transcript_turn_settled(
                [],
                planner_rows,
                after_step=after_step,
                thought_chars=thought_chars,
                text_chars=text_chars,
                tool_calls=tool_calls,
                last_trailing_type=last_trailing_type,
            ) or time.monotonic() >= settle_deadline:
                break
            time.sleep(0.025)

    raw_gen = float(gen_seconds or 0.0)
    eff_gen = round(raw_gen, 4) if raw_gen > 0.0 else 0.0
    if planner_rows:
        input_tokens = 0
        cache_read_tokens = 0
        cache_write_tokens = 0
        output_tokens = 0
        reasoning_tokens = 0
        cache_write_sources: set[str] = set()
        reasoning_sources: set[str] = set()
        transcript_tools = 0
        last_prompt_tokens = 0
        for row in planner_rows:
            in_tok = row["input_tokens"] or 0
            cache_tok = row["cache_read_tokens"] or 0
            write_tok = row["cache_write_tokens"]
            out_tok = row["output_tokens"] or 0
            input_tokens += in_tok
            cache_read_tokens += cache_tok
            cache_write_tokens += write_tok or 0
            cache_write_sources.add("transcript" if write_tok is not None else "unknown")
            output_tokens += out_tok
            # Reasoning is a breakdown of output, not additional output or context.
            reasoning_tokens += row["reasoning_tokens"] or 0
            reasoning_sources.add(row["reasoning_tokens_source"])
            last_prompt_tokens = in_tok + cache_tok + (write_tok or 0) + out_tok
            tcs = row.get("tool_calls")
            if isinstance(tcs, list):
                transcript_tools += len(tcs)
        return {
            "api_calls": len(planner_rows),
            "input_tokens": input_tokens,
            "cache_read_tokens": cache_read_tokens,
            "cache_write_tokens": cache_write_tokens,
            "cache_write_tokens_source": _turn_token_source(cache_write_sources),
            "output_tokens": output_tokens,
            "reasoning_tokens": reasoning_tokens,
            "reasoning_tokens_source": _turn_token_source(reasoning_sources),
            "tool_calls": max(int(tool_calls or 0), transcript_tools),
            "last_prompt_tokens": last_prompt_tokens,
            "generation_seconds": eff_gen,
            "started_at": started_at,
            "ended_at": ended_at,
            "first_chunk_at": first_chunk_at,
            "usage_source": "transcript",
        }

    if thought_chars <= 0 and text_chars <= 0 and tool_calls <= 0:
        return None

    est_reasoning = max(0, (int(thought_chars) + 2) // 3)
    est_visible = max(1, (int(text_chars) + 2) // 3) if text_chars > 0 else max(1, int(tool_calls) * 8)
    est_output = max(1, est_reasoning + est_visible)
    return {
        "api_calls": max(1, int(completed_segments or 0) + 1),
        "input_tokens": 0,
        "cache_read_tokens": 0,
        "cache_write_tokens": 0,
        "cache_write_tokens_source": "unknown",
        "output_tokens": est_output,
        "reasoning_tokens": est_reasoning,
        "reasoning_tokens_source": "stream_estimate" if thought_chars > 0 else "unknown",
        "tool_calls": max(0, int(tool_calls or 0)),
        "last_prompt_tokens": 0,
        "generation_seconds": eff_gen,
        "started_at": started_at,
        "ended_at": ended_at,
        "first_chunk_at": first_chunk_at,
        "usage_source": "stream_estimate",
    }


def build_agy_context_breakdown(
    agy_session_id: Any,
    *,
    used: Optional[int] = None,
    size: Optional[int] = None,
    model: str = "",
    managed_home: Any = None,
) -> dict[str, Any]:
    """Build a ``session.context_breakdown`` payload for an ``agy-acp`` session from ``transcript.jsonl``
    and the latest ``agy_acp_usage`` reading."""
    eff_used = _coerce(used)
    eff_size = _coerce(size)
    path = transcript_path(agy_session_id, managed_home)
    steps = _read_transcript_steps(path) if path is not None else []

    # Slice after the most recent compaction checkpoint so post-compact figures reflect live window state.
    start_idx = 0
    for i, step in enumerate(steps):
        if step.get("type") == "CHECKPOINT" and step.get("status") == "DONE":
            start_idx = i + 1
    window_steps = steps[start_idx:]

    first_planner_prompt: Optional[int] = None
    last_planner_total: Optional[int] = None
    pre_first_planner_tokens = 0
    host_ctx_raw = 0
    tool_raw = 0
    conv_raw = 0
    tool_call_total = 0

    for step in window_steps:
        stype = step.get("type")
        if stype == "USER_INPUT":
            content = str(step.get("content") or "")
            ctx_blocks = _HERMES_CONTEXT_RE.findall(content)
            ctx_tok = sum(estimate_text_tokens(block) for block in ctx_blocks)
            prose = _HERMES_CONTEXT_RE.sub("", content).strip()
            prose_tok = estimate_text_tokens(prose)
            host_ctx_raw += ctx_tok
            conv_raw += prose_tok
            if first_planner_prompt is None:
                pre_first_planner_tokens += ctx_tok + prose_tok
        elif stype == "SYSTEM_MESSAGE":
            msg_tok = estimate_text_tokens(str(step.get("message") or step.get("content") or ""))
            host_ctx_raw += msg_tok
            if first_planner_prompt is None:
                pre_first_planner_tokens += msg_tok
        elif stype == "GENERIC":
            tool_raw += estimate_text_tokens(str(step.get("output") or step.get("content") or ""))
        elif stype == "PLANNER_RESPONSE":
            in_tok = _coerce(step.get("input_tokens")) or 0
            cache_tok = _coerce(step.get("cache_read_tokens")) or 0
            out_tok = _coerce(step.get("output_tokens")) or 0
            prompt_sum = in_tok + cache_tok
            if first_planner_prompt is None and prompt_sum > 0:
                first_planner_prompt = prompt_sum
            if prompt_sum > 0 or out_tok > 0:
                last_planner_total = prompt_sum + out_tok
            conv_raw += estimate_text_tokens(str(step.get("content") or ""))
            conv_raw += estimate_text_tokens(str(step.get("thinking") or ""))
            tcs = step.get("tool_calls")
            if isinstance(tcs, list) and tcs:
                tool_call_total += len(tcs)
                try:
                    tool_raw += estimate_text_tokens(json.dumps(tcs, ensure_ascii=False))
                except Exception:
                    pass

    if eff_used is None and last_planner_total is not None:
        eff_used = last_planner_total

    categories: list[dict[str, Any]] = []
    if window_steps and eff_used is not None and eff_used > 0:
        sys_tools_base = (
            max(0, first_planner_prompt - pre_first_planner_tokens)
            if first_planner_prompt is not None
            else 0
        )
        dynamic_raw = host_ctx_raw + tool_raw + conv_raw
        if sys_tools_base > 0 and eff_used > sys_tools_base and dynamic_raw > 0:
            rem = eff_used - sys_tools_base
            scaled_host = round(rem * host_ctx_raw / dynamic_raw) if host_ctx_raw > 0 else 0
            scaled_tools = round(rem * tool_raw / dynamic_raw) if tool_raw > 0 else 0
            scaled_conv = max(0, rem - scaled_host - scaled_tools)
            sys_tok = sys_tools_base
        else:
            total_raw = max(1, sys_tools_base + dynamic_raw)
            sys_tok = round(eff_used * sys_tools_base / total_raw) if sys_tools_base > 0 else 0
            scaled_host = round(eff_used * host_ctx_raw / total_raw) if host_ctx_raw > 0 else 0
            scaled_tools = round(eff_used * tool_raw / total_raw) if tool_raw > 0 else 0
            scaled_conv = max(0, eff_used - sys_tok - scaled_host - scaled_tools)

        tool_label = (
            f"AGY 工具与输出 ({tool_call_total} 次)"
            if tool_call_total > 0
            else "AGY 工具与输出"
        )
        for cid, label, tok, color in (
            ("agy_system_tools", "AGY 系统与内置工具", sys_tok, "var(--context-usage-system)"),
            ("agy_tool_outputs", tool_label, scaled_tools, "var(--context-usage-tools)"),
            ("agy_host_context", "Hermes 记忆与规则", scaled_host, "var(--context-usage-memory)"),
            ("agy_conversation", "对话与思考", scaled_conv, "var(--context-usage-conversation)"),
        ):
            if tok > 0 or cid == "agy_conversation":
                categories.append({"id": cid, "label": label, "tokens": int(tok), "color": color})
    elif eff_used is not None:
        categories.append({
            "id": "agy_conversation",
            "label": "AGY 会话上下文",
            "tokens": int(eff_used),
            "color": "var(--context-usage-conversation)",
        })

    clamped_used = (
        min(eff_used, eff_size)
        if (eff_used is not None and eff_size is not None and eff_size > 0)
        else (eff_used or 0)
    )
    pct = (
        max(0, min(100, round(clamped_used / eff_size * 100)))
        if (eff_used is not None and eff_size is not None and eff_size > 0)
        else 0
    )
    return {
        "categories": categories,
        "estimated_total": int(eff_used or 0),
        "context_used": int(clamped_used),
        "context_max": int(eff_size or 0),
        "context_percent": int(pct),
        "context_estimated": True,
        "context_source": "native_acp",
        "model": str(model or ""),
        "context_files": [],
    }
