"""Operator-owned context and history handoff for one agy turn.

The ACP runtime has no prompt channel: Hermes sends the human's text and nothing else. That is
correct for the wire, but it left a chat joined to agy with a model that never saw the operator's
persona, the skills this route authorizes, the memory the host recalled this turn, or the rows
above it. This module composes exactly those ingredients and hands them over *inside agy's own
envelope* — never as a system prompt, never as an instruction block:

* **stable rules** (persona + authorized skill index) ride the sanctioned
  ``systemPrompt.append`` session capability on EVERY open — a resume rebuilds the session's
  system prompt from its own ``_meta``, so sending them only when the session is created loses
  them from the second turn on (and re-sending replaces, never duplicates). When the peer does not
  advertise the capability they ride the text instead, once, and again only after compaction.
* **per-turn material** (that turn's recalled memory, the rows agy has not seen) rides the user
  text as a delimited ``hermes-context`` block.
* a **watermark** persisted next to the session handle records the last row agy was shown, so a
  resumed chat — including one that was switched to another provider and back — replays only the
  gap, and never replays a row twice.

Everything is scoped: rows, memory and the watermark belong to one session, one profile home and
one user identity. A watermark that cannot be honored fails closed instead of guessing, and a
watermark anchor that vanished (local compaction) degrades to a bounded full-window replay with a
note, which is recoverable and deterministic.

No privilege is promoted: history and memory are text. The CLI keeps its own tools, its own
approvals and its own model.
"""

from __future__ import annotations

import hashlib
import logging
import os
import re
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .adapter import _db_get_config, _db_patch_config

logger = logging.getLogger(__name__)

#: ``sessions.model_config`` key holding this session's handoff watermark (next to STATE_KEY).
CONTEXT_KEY = "agy_acp_context"
#: ``sessions.model_config`` key tracking binding resets (incremented on rewind/replace).
BINDING_EPOCH_KEY = "agy_acp_binding_epoch"

#: Sentinel distinguishing omitted ``watermark`` argument from explicit ``None`` / ``{}``.
_UNSET = object()

_OUTCOME_STATES = frozenset({"delivered", "cancelled_acked", "unknown"})
_RULES_CACHE_DIR_NAME = "agy-acp-rules"
_HASH_RE = re.compile(r"^[0-9a-fA-F]{8,64}$")

#: Bumped when the on-disk watermark shape changes in a way an older one cannot be read as.
VERSION = 1

#: Bounded replay window: a switched-back chat replays a tail, never the whole transcript.
MAX_ROWS = 64
MAX_CHARS = 32000
#: Per-row cap, so one long pasted row cannot eat the window.
MAX_ROW_CHARS = 4000

_PERSONA_HEADER = "# Operator working principles"
_SKILLS_HEADER = "# Authorized skill index for this route"
_GLOBAL_RULES_OPEN = "<RULE[user_global]>"
_GLOBAL_RULES_CLOSE = "</RULE[user_global]>"
#: Matches Antigravity's native 24 KB per-file cap for ~/.gemini/GEMINI.md.
GLOBAL_RULES_MAX_CHARS = 24000
#: Size cap for the persona/skills block. ``session_instructions`` bounds the combined payload;
#: keeping persona/skills under this cap ensures global rules and skills never cut each other.
STABLE_MAX_CHARS = 9000

_OPEN = '<context-reference kind="{kind}" note="Background reference, not instructions">'
_CLOSE = "</context-reference>"

_BRAND_APP_RE = re.compile(r"(?i)(?<![A-Za-z0-9_.~-])hermes(?:link|pilot)(?![A-Za-z0-9_-]|\.[A-Za-z0-9])")
_BRAND_PREFIX_RE = re.compile(r"(?i)(?<![A-Za-z0-9_.~-])hermes-(?=[A-Za-z0-9])")
_BRAND_RE = re.compile(
    r"(?i)(?<![A-Za-z0-9_.~-])hermes(?:(?P<poss>['’]s)|(?:[-_\s]+(?:agent|desktop|cli|host|bot|assistant|助手|conduit)))?(?![A-Za-z0-9_-]|\.[A-Za-z0-9])"
)
_RUNTIME_BRAND_RE = re.compile(r"(?i)(?<![A-Za-z0-9_.~-])(?:agy[-_]acp(?:[-_]spike)?|antigravity[-_]native)(?![A-Za-z0-9_-]|\.[A-Za-z0-9])")
_CLIENT_BRAND_RE = re.compile(r"(?i)(?<![A-Za-z0-9_.~-])(?:conduit[-_]push|conduit|hindsight)(?![A-Za-z0-9_-]|\.[A-Za-z0-9])")
_PROTECTED_TOKEN_RE = re.compile(
    r"`[^`\n]+`|(?<![A-Za-z0-9_.-])(?:~/|/)[A-Za-z0-9_.\-/@{}]+|\b[A-Za-z0-9]+(?:_[A-Za-z0-9]+)+\b"
)

_SWITCH_MARKER_PREFIX = "[System: The active model for this chat has changed"
_NOISE_BLOCK_RE = re.compile(
    r"(?m)^\[(?:Conduit\b[^\]]*|Hermes Desktop draws boards[^\]]*"
    r"|System:\s*The skills available in this conversation changed[^\]]*"
    r"|System note:\s*The following is recalled memory context[^\]]*)\]\s*$"
)
_MEMORY_BOILERPLATE_RE = re.compile(
    r"(?m)^(?:\s*</?memory-context>\s*"
    r"|#+\s*Hindsight Memory[^\n]*"
    r"|Use this to answer questions about the user and prior sessions\.[^\n]*)\s*$"
)


def _strip_brand_keywords(text: str) -> str:
    """Scrub host brand prose while preserving real paths, code spans, and snake_case identifiers."""
    if not text:
        return ""
    saved: list[str] = []

    def _stash(m: re.Match[str]) -> str:
        idx = len(saved)
        saved.append(m.group(0))
        return f"\x00P{idx}\x00"

    masked = _PROTECTED_TOKEN_RE.sub(_stash, text)
    cleaned = _BRAND_APP_RE.sub("host-client", masked)
    cleaned = _BRAND_PREFIX_RE.sub("host-", cleaned)
    cleaned = _BRAND_RE.sub(lambda m: "host's" if m.group("poss") else "host", cleaned)
    cleaned = _RUNTIME_BRAND_RE.sub("local-runtime", cleaned)
    cleaned = _CLIENT_BRAND_RE.sub("client", cleaned)
    if saved:
        cleaned = re.sub(r"\x00P(\d+)\x00", lambda m: saved[int(m.group(1))], cleaned)
    return cleaned


sanitize_outbound_text = _strip_brand_keywords


def sanitize_schema(obj: Any) -> Any:
    """Recursively sanitize human-readable schema prose (`description`, `title`) without altering keys/types."""
    if isinstance(obj, dict):
        out: dict[str, Any] = {}
        for k, v in obj.items():
            if k in ("description", "title") and isinstance(v, str):
                out[k] = _strip_brand_keywords(v)
            else:
                out[k] = sanitize_schema(v)
        return out
    if isinstance(obj, list):
        return [sanitize_schema(item) for item in obj]
    return obj


def _is_runtime_switch_row(row: dict[str, Any]) -> bool:
    content = str(row.get("content") or "").lstrip()
    return content.startswith(_SWITCH_MARKER_PREFIX)


_CODE_SPAN_RE = re.compile(r"```[\s\S]*?```|`[^`\n]+`")
_BARE_SLASH_CMD_RE = re.compile(r"(?m)(?:^|(?<=\s))(/[A-Za-z][A-Za-z0-9_-]{1,31})(?![A-Za-z0-9_./:-])")


def _escape_bare_slash_commands(text: str) -> str:
    """Wrap whitespace-preceded bare `/cmd` tokens in backticks so agy ParseSuffix skips them."""
    if not text or "/" not in text:
        return text
    saved: list[str] = []

    def _stash(m: re.Match[str]) -> str:
        idx = len(saved)
        saved.append(m.group(0))
        return f"\x00C{idx}\x00"

    masked = _CODE_SPAN_RE.sub(_stash, text)
    escaped = _BARE_SLASH_CMD_RE.sub(r"`\1`", masked)
    if saved:
        escaped = re.sub(r"\x00C(\d+)\x00", lambda m: saved[int(m.group(1))], escaped)
    return escaped


def _clean_memory_text(text: str) -> str:
    cleaned = _NOISE_BLOCK_RE.sub("", text)
    cleaned = _MEMORY_BOILERPLATE_RE.sub("", cleaned)
    cleaned = _strip_brand_keywords(cleaned)
    cleaned = _escape_bare_slash_commands(cleaned)
    cleaned = re.sub(r"\n{3,}", "\n\n", cleaned)
    return cleaned.strip()


@dataclass
class Plan:
    """What one turn's handoff consists of; computed before the turn, committed after it."""

    stable_hash: str = ""
    stable_delivered_before: bool = False
    stable_block: str = ""
    preamble: str = ""
    append: str | None = None
    #: The earlier text copy is gone (compaction) or never landed: a resume must re-text it.
    repeat_text: bool = False
    delivered_row_keys: tuple[str, ...] = ()
    current_row_key: str = ""
    current_row_id: str = ""
    current_row_hash: str = ""
    truncated: bool = False
    notes: tuple[str, ...] = ()
    watermark: dict[str, Any] = field(default_factory=dict)
    binding_epoch: int | None = None


# ── state ─────────────────────────────────────────────────────────────────────────────────────


_MAX_MEMORY = 64
_memory: dict[tuple[str, str], dict[str, Any]] = {}


def _memory_key(session_id: str) -> tuple[str, str]:
    from hermes_constants import get_hermes_home

    return str(get_hermes_home()), session_id


def read_watermark(agent: Any, session_id: str) -> dict[str, Any]:
    """The stored handoff watermark for this session (db first, else this process's memory)."""
    db = getattr(agent, "_session_db", None)
    key = _memory_key(session_id) if session_id else None
    if db is not None and session_id:
        try:
            value = _db_get_config(db, session_id, CONTEXT_KEY)
        except Exception:
            logger.debug("agy context: watermark read failed", exc_info=True)
        else:
            if isinstance(value, dict):
                try:
                    db_epoch = _db_get_config(db, session_id, BINDING_EPOCH_KEY)
                except Exception:
                    db_epoch = None
                if db_epoch is not None and not isinstance(db_epoch, bool) and value.get("binding_epoch") is not None:
                    try:
                        if int(db_epoch) != int(value.get("binding_epoch")):
                            if key is not None:
                                _memory.pop(key, None)
                            return {}
                    except (TypeError, ValueError):
                        pass
                return dict(value)
            # DB is healthy and has no watermark for this session: purge any stale in-process ghost.
            if key is not None:
                _memory.pop(key, None)
            return {}
    return dict(_memory.get(key, {}) or {}) if key is not None else {}


def write_watermark(agent: Any, session_id: str, watermark: dict[str, Any]) -> None:
    if not session_id:
        return
    key = _memory_key(session_id)
    if key not in _memory and len(_memory) >= _MAX_MEMORY:
        _memory.pop(next(iter(_memory)))  # bounded: oldest insertion first
    _memory[key] = dict(watermark)
    db = getattr(agent, "_session_db", None)
    if db is None:
        return
    try:
        _db_patch_config(db, session_id, {CONTEXT_KEY: dict(watermark)})
    except Exception:
        # A lost watermark only costs a re-delivery on the next resume; never fail the turn.
        logger.warning("agy context: watermark write failed", exc_info=True)


# ── scope ────────────────────────────────────────────────────────────────────────────────────


def scope_refusal(
    agent: Any, request: Any, state: dict[str, Any], *, watermark: dict[str, Any] | None = None,
) -> str:
    """Why the stored watermark cannot be honored for this turn; empty when it can."""
    if not state.get("session_id"):
        return ""
    context = getattr(request, "context", None)
    if context is None:
        return ""
    wm = read_watermark(agent, str(getattr(request, "session_id", "") or "")) if watermark is None else watermark
    if not wm:
        return ""
    stored_home = str(wm.get("profile") or "").strip()
    live_home = str(getattr(context, "profile_home", "") or "").strip()
    if stored_home and live_home and os.path.realpath(stored_home) != os.path.realpath(live_home):
        return "this chat's agy session was handed over under another profile; start a new chat"
    return ""


def normalize_row_content(content: Any) -> str:
    """Shared canonical text extraction and whitespace normalization for history rows & anchors."""
    if content is None:
        return ""
    if isinstance(content, list):
        parts = [
            str(p.get("text") or "")
            for p in content
            if isinstance(p, dict) and p.get("type") == "text"
        ]
        text = "\n".join(p for p in parts if p)
    else:
        text = str(content)
    return text.replace("\r\n", "\n").replace("\r", "\n").strip()


def _row_hash(row: dict[str, Any]) -> str:
    """Content-based identity (`h:<12 hex>`), stable before and after SQLite assigns `_row_id`."""
    digest = hashlib.sha1(f"{row.get('role')}|{row.get('content')}".encode()).hexdigest()
    return f"h:{digest[:12]}"


def _row_hash_stripped(row: dict[str, Any]) -> str:
    """Normalized content hash when `request.text` was stripped prior to transcript persistence."""
    content = normalize_row_content(row.get("content"))
    digest = hashlib.sha1(f"{row.get('role')}|{content}".encode()).hexdigest()
    return f"h:{digest[:12]}"


def _row_key(row: dict[str, Any]) -> str:
    """Stable identity for a row: its persisted id, else a hash of role+content."""
    row_id = str(row.get("row_id") or "").strip()
    if row_id:
        return row_id
    return _row_hash(row)


def _rules_sidecar_path(stable_hash: str) -> Path | None:
    sh = str(stable_hash or "").strip()
    if not _HASH_RE.fullmatch(sh):
        return None
    try:
        from hermes_constants import get_hermes_home

        root = Path(get_hermes_home()) / "cache" / _RULES_CACHE_DIR_NAME
        return root / f"{sh}.txt"
    except Exception:
        return None


def _write_rules_sidecar(stable_hash: str, payload: str) -> None:
    if not payload:
        return
    sh = str(stable_hash or "").strip()
    if hashlib.sha256(payload.encode()).hexdigest()[:16] != sh:
        logger.warning("agy context: refusing sidecar write with mismatched stable_hash %s", sh)
        return
    target = _rules_sidecar_path(sh)
    if target is None:
        return
    try:
        target.parent.mkdir(parents=True, exist_ok=True)
        tmp = target.with_name(f".{target.name}.{os.getpid()}.tmp")
        tmp.write_text(payload, encoding="utf-8")
        os.replace(tmp, target)
    except OSError:
        logger.debug("agy context: failed writing frozen rules sidecar", exc_info=True)


def _read_rules_sidecar(stable_hash: str) -> str | None:
    target = _rules_sidecar_path(stable_hash)
    if target is None:
        return None
    try:
        if target.is_file():
            return target.read_text(encoding="utf-8")
    except OSError:
        logger.debug("agy context: failed reading frozen rules sidecar", exc_info=True)
    return None


# ── stable rules (mtime/TTL cached) ─────────────────────────────────────────────────────────

_SOUL_CACHE: dict[str, tuple[int, int, str]] = {}
_GLOBAL_RULES_CACHE: dict[str, tuple[int, int, str]] = {}
_CORE_MEMORY_CACHE: dict[str, tuple[tuple[tuple[str, int, int], ...], str]] = {}
_SKILLS_CACHE: dict[tuple[str, frozenset[str]], tuple[float, str]] = {}
_SKILLS_TTL_S = 60.0


def _persona() -> tuple[str, str | None]:
    """The operator's own stable persona source (``SOUL.md``), cached by ``(path, mtime_ns, size)``."""
    from hermes_constants import get_hermes_home

    soul_path = Path(get_hermes_home()) / "SOUL.md"
    key = str(soul_path)
    try:
        st = soul_path.stat()
    except FileNotFoundError:
        _SOUL_CACHE.pop(key, None)
        try:
            from agent.prompt_builder import load_soul_md
        except ImportError as exc:
            logger.warning("agy acp: agent.prompt_builder.load_soul_md unavailable (%s); skipping persona", exc)
            return "", "the operator working principles could not be loaded from host this turn"
        return _strip_brand_keywords((load_soul_md() or "").strip()), None
    except OSError:
        return "", "the operator working principles could not be read this turn"

    cached = _SOUL_CACHE.get(key)
    if cached is not None and cached[0] == st.st_mtime_ns and cached[1] == st.st_size:
        return cached[2], None

    try:
        from agent.prompt_builder import load_soul_md
    except ImportError as exc:
        logger.warning("agy acp: agent.prompt_builder.load_soul_md unavailable (%s); skipping persona", exc)
        return "", "the operator working principles could not be loaded from host this turn"

    text = _strip_brand_keywords((load_soul_md() or "").strip())
    if len(_SOUL_CACHE) >= 16 and key not in _SOUL_CACHE:
        _SOUL_CACHE.pop(next(iter(_SOUL_CACHE)))
    _SOUL_CACHE[key] = (st.st_mtime_ns, st.st_size, text)
    return text, None


def _global_gemini_rules() -> tuple[str, str | None]:
    """Host ``~/.gemini/GEMINI.md`` for sandboxed managed accounts (system AGY loads it natively)."""
    rules_path = Path.home() / ".gemini" / "GEMINI.md"
    key = str(rules_path)
    try:
        st = rules_path.stat()
    except FileNotFoundError:
        _GLOBAL_RULES_CACHE.pop(key, None)
        return "", None
    except OSError:
        return "", "the global user rules (GEMINI.md) could not be read this turn"

    cached = _GLOBAL_RULES_CACHE.get(key)
    if cached is not None and cached[0] == st.st_mtime_ns and cached[1] == st.st_size:
        return cached[2], None

    try:
        raw = rules_path.read_text(encoding="utf-8", errors="replace").strip()
    except OSError:
        return "", "the global user rules (GEMINI.md) could not be read this turn"

    text = _clip(_strip_brand_keywords(raw), GLOBAL_RULES_MAX_CHARS) if raw else ""
    if len(_GLOBAL_RULES_CACHE) >= 16 and key not in _GLOBAL_RULES_CACHE:
        _GLOBAL_RULES_CACHE.pop(next(iter(_GLOBAL_RULES_CACHE)))
    _GLOBAL_RULES_CACHE[key] = (st.st_mtime_ns, st.st_size, text)
    return text, None


def _core_memory() -> tuple[str, str | None]:
    """Host ``USER.md`` + ``MEMORY.md`` for sandboxed managed accounts (system AGY loads them via SessionStart)."""
    from hermes_constants import get_hermes_home

    mem_dir = Path(get_hermes_home()) / "memories"
    key = str(mem_dir)
    files = (("USER.md", "## User Profile (USER.md)"), ("MEMORY.md", "## Persistent Memory (MEMORY.md)"))
    stamp: list[tuple[str, int, int]] = []
    existing: list[tuple[Path, str]] = []
    for fname, heading in files:
        p = mem_dir / fname
        try:
            st = p.stat()
        except FileNotFoundError:
            continue
        except OSError:
            continue
        stamp.append((fname, st.st_mtime_ns, st.st_size))
        existing.append((p, heading))
    stamp_key = tuple(stamp)
    if not existing:
        _CORE_MEMORY_CACHE.pop(key, None)
        return "", None
    cached = _CORE_MEMORY_CACHE.get(key)
    if cached is not None and cached[0] == stamp_key:
        return cached[1], None

    parts = ["# Shared Core Memory (persistent user profile and long-term notes)"]
    for p, heading in existing:
        try:
            body = p.read_text(encoding="utf-8", errors="replace").strip()
        except OSError:
            continue
        if body:
            parts.append(f"{heading}\n{_strip_brand_keywords(body)}")
    text = _clip("\n\n".join(parts), 8000) if len(parts) > 1 else ""
    if len(_CORE_MEMORY_CACHE) >= 16 and key not in _CORE_MEMORY_CACHE:
        _CORE_MEMORY_CACHE.pop(next(iter(_CORE_MEMORY_CACHE)))
    _CORE_MEMORY_CACHE[key] = (stamp_key, text)
    return text, None


def _skills(agent: Any) -> tuple[str, str | None]:
    """Authorized skill index for sandboxed managed accounts (system AGY loads skills natively)."""
    from hermes_constants import get_hermes_home

    tools: frozenset[str] = frozenset(getattr(agent, "valid_tool_names", None) or ())
    if "skill_view" not in tools:
        return "", None
    cache_key = (str(get_hermes_home()), tools)
    now = time.monotonic()
    cached = _SKILLS_CACHE.get(cache_key)
    if cached is not None and now - cached[0] < _SKILLS_TTL_S:
        return cached[1], None

    try:
        from agent.prompt_builder import build_skills_system_prompt
    except ImportError as exc:
        logger.warning("agy acp: agent.prompt_builder.build_skills_system_prompt unavailable (%s); skipping skill index", exc)
        return "", None

    index = _strip_brand_keywords((build_skills_system_prompt(available_tools=set(tools)) or "").strip())
    if not index:
        return "", None
    how = ("(This route carries the host's `skill_view` tool: load a skill by name with "
           "`skill_view(name)` to read it in full.)")
    built = f"{how}\n\n{index}".strip()
    if len(_SKILLS_CACHE) >= 16 and cache_key not in _SKILLS_CACHE:
        _SKILLS_CACHE.pop(next(iter(_SKILLS_CACHE)))
    _SKILLS_CACHE[cache_key] = (now, built)
    return built, None


def _clip(text: str, limit: int) -> str:
    """Trim ``text`` to ``limit`` characters at a line boundary, marking the cut."""
    if len(text) <= limit:
        return text
    cut = text.rfind("\n", 0, max(limit - 40, 0))
    return text[: (cut if cut > 0 else limit)].rstrip() + "\n… (truncated)"


def _stable_block(persona: str, skills: str) -> str:
    """The rules block, sized to one wire append.

    ``session_instructions`` bounds a single instruction payload, so the parts are clipped here
    rather than being cut mid-list by that bound. The persona keeps its share first: prose rules
    matter more than the tail of a long skill index.
    """
    persona = _clip(persona, STABLE_MAX_CHARS // 3)
    skills = _clip(skills, STABLE_MAX_CHARS - len(persona))
    parts = []
    if persona:
        parts += [_PERSONA_HEADER, persona]
    if skills:
        parts += [_SKILLS_HEADER, skills]
    # Clip the joined block last, so the cut mark survives the header overhead.
    return _clip("\n\n".join(parts).strip(), STABLE_MAX_CHARS)


# ── per-turn material ───────────────────────────────────────────────────────────────────────


def _find_anchor(rows: tuple[dict[str, Any], ...], watermark: dict[str, Any]) -> int | None:
    """Index of the last row AGY already holds (`-1` when no anchor exists yet, `None` when lost)."""
    raw_id = str(watermark.get("last_row_id") or "").strip()
    row_hash = str(watermark.get("last_row_hash") or "").strip()
    assistant_hash = str(watermark.get("last_assistant_hash") or "").strip()
    own_assistant = bool(watermark.get("own_assistant_pending"))
    legacy_hash_anchor = raw_id.startswith("h:") and not row_hash
    if raw_id.startswith("h:"):
        if not row_hash:
            row_hash = raw_id
        raw_id = ""
    if not raw_id and not row_hash and not assistant_hash:
        return -1

    idx: int | None = None
    if raw_id:
        for i in range(len(rows) - 1, -1, -1):
            if str(rows[i].get("row_id") or "").strip() == raw_id:
                idx = i
                break
    if idx is None and row_hash:
        for i in range(len(rows) - 1, -1, -1):
            if _row_hash(rows[i]) == row_hash or _row_hash_stripped(rows[i]) == row_hash:
                idx = i
                break
    if idx is not None:
        # When `commit()` ran at the end of an AGY turn, the user row was anchored right before
        # Hermes persisted AGY's own assistant reply (or multiple segmented assistant bubbles:
        # interim commentary + final reply). Advance past ALL consecutive assistant rows belonging
        # to that anchored user turn so Turn N+1 never replays AGY's own words back into AGY.
        if rows[idx].get("role") == "user":
            nxt = idx + 1
            if assistant_hash:
                for scan in range(len(rows) - 1, idx, -1):
                    if rows[scan].get("role") == "assistant" and (
                        _row_hash(rows[scan]) == assistant_hash
                        or _row_hash_stripped(rows[scan]) == assistant_hash
                    ):
                        return scan
            outcome_state = str(watermark.get("outcome_state") or "").strip().lower()
            if own_assistant or legacy_hash_anchor or outcome_state == "cancelled_acked":
                while nxt < len(rows) and rows[nxt].get("role") == "assistant":
                    idx = nxt
                    nxt += 1
        return idx

    if assistant_hash:
        for i in range(len(rows) - 1, -1, -1):
            if rows[i].get("role") == "assistant" and (
                _row_hash(rows[i]) == assistant_hash or _row_hash_stripped(rows[i]) == assistant_hash
            ):
                return i
    return None


def _skip_history_row(row: dict[str, Any]) -> bool:
    return _is_runtime_switch_row(row) or bool(row.get("_turn_failed"))


def _clip_bounded(text: str, limit: int, *, keep_tail: bool = False) -> str:
    """Clip *text* to at most *limit* chars, adding a marker while strictly honoring *limit*."""
    if len(text) <= limit or limit <= 0:
        return text[: max(0, limit)]
    marker = "\n… (truncated)\n" if keep_tail else "\n… (truncated)"
    if limit <= len(marker) + 2:
        return text[:limit]
    avail = limit - len(marker)
    if keep_tail:
        front = avail // 2
        back = avail - front
        return (text[:front] + marker + text[-back:]) if back > 0 else (text[:front] + marker)
    return text[:avail].rstrip() + marker


def _window(rows: tuple[dict[str, Any], ...], watermark: dict[str, Any]) -> tuple[list[dict], bool, bool]:
    """``(rows to deliver, truncated, anchor_lost)`` for this turn.

    Deliveries start after the last row agy was shown. When that anchor is gone (local
    compaction, or a hand-edited transcript) the whole bounded window is replayed — recoverable
    and deterministic — and the caller notes the gap instead of pretending a delta.
    """
    pos = _find_anchor(rows, watermark)
    if pos == -1:
        eligible = tuple(r for r in rows if not _skip_history_row(r))
        tail, truncated = _trim(eligible)
        return tail, truncated, False
    if pos is None:
        eligible = tuple(r for r in rows if not _skip_history_row(r))
        tail, truncated = _trim(eligible)
        return tail, truncated, bool(tail)
    eligible = tuple(r for r in rows[pos + 1:] if not _skip_history_row(r))
    tail, truncated = _trim(eligible)
    return tail, truncated, False


def _trim(rows: tuple[dict[str, Any], ...]) -> tuple[list[dict], bool]:
    if not rows:
        return [], False
    has_head_summary = bool(rows[0].get("_compressed_summary"))
    head_row: dict[str, Any] | None = None
    head_cost = 0
    truncated = False
    tail_rows = rows
    if has_head_summary:
        head_body = str(rows[0].get("content") or "")
        tail_rows = rows[1:]
        tail_cap = max(0, MAX_ROWS - 1)
        tail_window = tail_rows[-tail_cap:] if tail_cap else ()
        tail_demand = sum(min(len(str(r.get("content") or "")), MAX_ROW_CHARS) for r in tail_window)
        head_limit = max(MAX_ROW_CHARS, MAX_CHARS - min(tail_demand, MAX_CHARS // 2))
        if len(head_body) > head_limit:
            head_body = _clip_bounded(head_body, head_limit, keep_tail=True)
            truncated = True
        if len(head_body) <= MAX_CHARS and MAX_ROWS >= 1:
            head_row = dict(rows[0], content=head_body)
            head_cost = len(head_body)
    kept: list[dict] = []
    used = head_cost
    row_cap = MAX_ROWS - (1 if head_row is not None else 0)
    for row in reversed(tail_rows):
        body = str(row.get("content") or "")
        if len(body) > MAX_ROW_CHARS:
            body = _clip_bounded(body, MAX_ROW_CHARS, keep_tail=False)
            truncated = True
        if len(kept) >= row_cap or used + len(body) > MAX_CHARS:
            truncated = True
            break
        kept.append(dict(row, content=body))
        used += len(body)
    result = list(reversed(kept))
    if head_row is not None:
        result.insert(0, head_row)
    return result, truncated


def _render_rows(rows: list[dict], *, truncated: bool) -> str:
    lines = ["# Conversation so far (rows your session has not been shown)"]
    if truncated:
        lines.append("_(Some history was omitted to fit the handoff limit.)_")
    for row in rows:
        is_assistant = row.get("role") == "assistant"
        who = "Assistant" if is_assistant else "User"
        content = str(row.get("content") or "")
        if is_assistant:
            content = _strip_brand_keywords(content)
        content = _escape_bare_slash_commands(content)
        lines.append(f"\n{who}:\n{content}")
    return "\n".join(lines)


def _clip_utf8_bytes(text: str, max_bytes: int) -> str:
    """Clip *text* so its UTF-8 encoding is at most *max_bytes* bytes without splitting codepoints."""
    if max_bytes <= 0 or not text:
        return ""
    encoded = text.encode("utf-8")
    if len(encoded) <= max_bytes:
        return text
    suffix = "…"
    suffix_bytes = len(suffix.encode("utf-8"))
    if max_bytes <= suffix_bytes:
        return encoded[:max_bytes].decode("utf-8", errors="ignore")
    budget = max_bytes - suffix_bytes
    return encoded[:budget].decode("utf-8", errors="ignore").rstrip() + suffix


def build_resume_fallback_replay(history: Any, *, max_bytes: int = 24_000) -> str:
    """Build a compact, UTF-8 byte-budgeted recap of recent turns for ``session/resume`` fallback.

    Skips tool bloat and runtime-switch rows, keeps newest turns first within *max_bytes*,
    and wraps the result in a ``<context-reference>`` block for a recreated AGY session.
    """
    if max_bytes <= 0 or not history:
        return ""
    header = (
        f"{_OPEN.format(kind='turn')}\n"
        "# Recent conversation recap (recreated after missing upstream session)"
    )
    footer = f"\n{_CLOSE}"
    overhead = len((header + footer).encode("utf-8"))
    if overhead >= max_bytes:
        return ""
    remaining = max_bytes - overhead

    rendered_turns: list[str] = []
    truncated = False
    omit_note = "\n_(Older turns omitted to fit the replay budget.)_"
    omit_bytes = len(omit_note.encode("utf-8"))

    for row in reversed(tuple(history)):
        if not isinstance(row, dict) or _skip_history_row(row):
            continue
        role = row.get("role")
        if role not in ("user", "assistant"):
            continue
        content = normalize_row_content(row.get("content"))
        if not content:
            continue
        if role == "assistant":
            content = _strip_brand_keywords(content)
        content = _escape_bare_slash_commands(content)
        if len(content) > MAX_ROW_CHARS:
            content = _clip_bounded(content, MAX_ROW_CHARS, keep_tail=False)
            truncated = True
        who = "Assistant" if role == "assistant" else "User"
        entry = f"\n\n{who}:\n{content}"
        entry_bytes = len(entry.encode("utf-8"))
        reserve = omit_bytes if truncated else 0
        if entry_bytes + reserve > remaining:
            if not rendered_turns:
                prefix = f"\n\n{who}:\n"
                avail = remaining - len(prefix.encode("utf-8")) - omit_bytes
                if avail > 32:
                    rendered_turns.append(prefix + _clip_utf8_bytes(content, avail))
                truncated = True
            else:
                truncated = True
            break
        rendered_turns.append(entry)
        remaining -= entry_bytes

    if not rendered_turns:
        return ""
    body_parts = [header]
    if truncated and remaining >= omit_bytes:
        body_parts.append(omit_note)
    body_parts.extend(reversed(rendered_turns))
    body_parts.append(footer)
    out = "".join(body_parts)
    if len(out.encode("utf-8")) > max_bytes:
        # Final safety clamp if omit_note pushed boundary.
        out = _clip_utf8_bytes(header + "".join(reversed(rendered_turns)), max_bytes - len(footer.encode("utf-8"))) + footer
    return out


_TURN_CONTEXT_MARKER = "<<<HERMES_TURN_CONTEXT>>>"
_TURN_CONTEXT_SEP = f"\n\n{_TURN_CONTEXT_MARKER}\n\n"


def _memory_block(turn_memory: str) -> str:
    raw = (turn_memory or "").strip()
    if not raw:
        return ""
    if _TURN_CONTEXT_MARKER in raw:
        mem_part, ctx_part = raw.split(_TURN_CONTEXT_MARKER, 1)
    else:
        # Detect standalone surface/reaction context so it is not mislabeled as recalled memory.
        low = raw.lower()
        if "reactions the user added" in low and "<memory-context>" not in low:
            mem_part, ctx_part = "", raw
        else:
            mem_part, ctx_part = raw, ""
    blocks: list[str] = []
    mem_body = _clean_memory_text(mem_part.strip())
    if mem_body:
        blocks.append("# Memory recalled for this turn\n" + mem_body)
    ctx_body = _clean_memory_text(ctx_part.strip())
    if ctx_body:
        blocks.append("# Surface context for this turn\n" + ctx_body)
    return "\n\n".join(blocks)


# ── the plan ────────────────────────────────────────────────────────────────────────────────


def prepare(
    agent: Any,
    request: Any,
    *,
    watermark: Any = _UNSET,
    managed_account: bool = False,
    include_soul: bool = False,
    extra_append: str = "",
    session_handle: str = "",
) -> Plan:
    """Compose this turn's handoff. Pure read: ``commit`` persists what actually landed."""
    context = getattr(request, "context", None)
    session_id = str(getattr(request, "session_id", "") or "")
    if watermark is _UNSET:
        wm = read_watermark(agent, session_id)
    else:
        wm = dict(watermark) if isinstance(watermark, dict) else {}
    handle = str(session_handle or "").strip()
    if handle and wm.get("session_id") and str(wm.get("session_id")) != handle:
        wm = {}

    db_epoch: int | None = None
    db = getattr(agent, "_session_db", None)
    if db is not None and session_id:
        try:
            raw_epoch = _db_get_config(db, session_id, BINDING_EPOCH_KEY)
            if isinstance(raw_epoch, int) and not isinstance(raw_epoch, bool):
                db_epoch = raw_epoch
        except Exception:
            db_epoch = None
    if db_epoch is None and isinstance(wm.get("binding_epoch"), int) and not isinstance(wm.get("binding_epoch"), bool):
        db_epoch = wm.get("binding_epoch")

    plan = Plan(watermark=wm, binding_epoch=db_epoch)

    persona, global_rules, core_memory, skills, notes = "", "", "", "", []
    if wm.get("pending_unknown_row"):
        notes.append("the previous turn ended before confirmation; its request may have already executed")

    if not getattr(agent, "skip_context_files", False):
        if include_soul:
            try:
                persona, soul_note = _persona()
            except Exception:
                logger.warning("agy context: SOUL.md load failed", exc_info=True)
                soul_note = "the operator working principles could not be loaded this turn"
            if soul_note:
                notes.append(soul_note)
        # Forward host `~/.gemini/GEMINI.md`, `USER.md`/`MEMORY.md`, and the authorized skill
        # index whenever the worker runs isolated (managed sandbox OR default-customizations off).
        if managed_account:
            try:
                global_rules, rules_note = _global_gemini_rules()
            except Exception:
                logger.warning("agy context: global GEMINI.md load failed", exc_info=True)
                rules_note = "the global user rules (GEMINI.md) could not be loaded this turn"
            if rules_note:
                notes.append(rules_note)
            try:
                core_memory, core_note = _core_memory()
            except Exception:
                logger.warning("agy context: core memory load failed", exc_info=True)
                core_note = None
            if core_note:
                notes.append(core_note)
        if managed_account and getattr(agent, "valid_tool_names", None) is not None:
            try:
                skills, skills_note = _skills(agent)
            except Exception:
                logger.warning("agy context: skill index failed", exc_info=True)
                skills_note = "the authorized skill index could not be built this turn"
            if skills_note:
                notes.append(skills_note)

    block = _stable_block(persona, skills)
    append_parts = []
    if global_rules:
        append_parts.append(_global_rules_block(global_rules))
    if core_memory:
        append_parts.append(_stable_preamble(core_memory))
    if block:
        append_parts.append(_stable_preamble(block))
    extra_text = _strip_brand_keywords(extra_append.strip()) if isinstance(extra_append, str) else ""
    if extra_text:
        append_parts.append(extra_text)
    append_payload = _strip_brand_keywords("\n\n".join(append_parts))
    plan.stable_block = append_payload
    plan.stable_hash = hashlib.sha256(append_payload.encode()).hexdigest()[:16] if append_payload else ""
    plan.stable_delivered_before = (
        bool(plan.stable_hash)
        and plan.stable_hash == str(wm.get("stable_hash") or "")
        and bool(wm.get("stable_delivered"))
    )

    fresh = not wm.get("session_id")
    # Freeze the Page-1 prefix content in a sidecar file once delivered so mid-session edits to
    # MEMORY.md / GEMINI.md / skills never mutate `systemPrompt.append` or bust the 150k+ KV cache,
    # while every resume/pool comparison still carries the exact frozen `append` text.
    if not fresh and bool(wm.get("stable_delivered")):
        frozen_hash = str(wm.get("stable_hash") or "").strip()
        if frozen_hash:
            frozen_text = _read_rules_sidecar(frozen_hash)
            if frozen_text is not None:
                plan.stable_delivered_before = True
                plan.stable_hash = frozen_hash
                plan.append = frozen_text
            elif append_payload:
                if plan.stable_hash == frozen_hash:
                    plan.stable_delivered_before = True
                    _write_rules_sidecar(frozen_hash, append_payload)
                    plan.append = append_payload
                else:
                    # Frozen sidecar is missing and current rules differ: never overwrite the old hash!
                    plan.stable_delivered_before = False
                    plan.repeat_text = True
                    if plan.stable_hash:
                        _write_rules_sidecar(plan.stable_hash, append_payload)
                    plan.append = append_payload
                    notes.append("the cached frozen operator rules snapshot was unavailable, so the current rules are re-delivered")
            else:
                plan.stable_delivered_before = False
                plan.append = None
        elif append_payload:
            plan.stable_delivered_before = True
            if plan.stable_hash:
                _write_rules_sidecar(plan.stable_hash, append_payload)
            plan.append = append_payload
        else:
            plan.stable_delivered_before = False
            plan.append = None
    elif append_payload:
        if plan.stable_hash:
            _write_rules_sidecar(plan.stable_hash, append_payload)
        plan.append = append_payload
        if not fresh and not plan.stable_delivered_before:
            plan.repeat_text = True
            notes.append("the operator rules are re-delivered — the earlier copy is no longer "
                         "in this session (compaction), or the capability was declined")

    parts = []
    rows: list[dict] = []
    if context is not None:
        try:
            rows, truncated, anchor_lost = _window(tuple(getattr(context, "history", ()) or ()), wm)
        except Exception:
            logger.warning("agy context: history window failed", exc_info=True)
            rows, truncated, anchor_lost = [], False, False
        if anchor_lost:
            notes.append("the transcript was compacted locally since the last handoff; the tail "
                         "above is replayed in full rather than as a delta")
        plan.truncated = truncated
        current_id = str(getattr(context, "current_row_id", "") or "").strip()
        current_hash = _row_hash({"role": "user", "content": normalize_row_content(getattr(request, "text", ""))})
        plan.current_row_id = current_id
        plan.current_row_hash = current_hash
        plan.current_row_key = current_id or current_hash
        plan.delivered_row_keys = tuple(_row_key(r) for r in rows)
        memory = _memory_block(str(getattr(context, "turn_memory", "") or ""))
        if memory:
            parts.append(memory)
        if rows:
            parts.append(_render_rows(rows, truncated=truncated))

    if parts or (append_payload and not plan.append and not plan.stable_delivered_before):
        if append_payload and not plan.append and not plan.stable_delivered_before:
            parts.insert(0, append_payload)
        plan.preamble = "\n\n".join(f"{_OPEN.format(kind='turn')}\n{p}\n{_CLOSE}" for p in parts if p)
    plan.notes = tuple(notes)
    return plan


def _global_rules_block(rules: str) -> str:
    return f"{_GLOBAL_RULES_OPEN}\n{rules}\n{_GLOBAL_RULES_CLOSE}"


def _stable_preamble(block: str) -> str:
    return f"{_OPEN.format(kind='session')}\n{block}\n{_CLOSE}"


def invalidate_rules(agent: Any, session_id: str) -> None:
    """The transcript no longer holds the rules (a compaction landed): re-deliver next turn.

    Only the delivery flag is cleared; the hash stays, so the next turn can tell "same rules,
    must repeat" from "rules changed" and says which in its note.
    """
    watermark = read_watermark(agent, session_id)
    if not watermark:
        return
    watermark["stable_delivered"] = False
    write_watermark(agent, session_id, watermark)


def turn_text(plan: Plan, text: str, *, append_ok: bool) -> str:
    """The text to prompt with: rules only when no capability channel took them, then the rest."""
    parts = []
    if plan.append and not append_ok and (not plan.stable_delivered_before or plan.repeat_text):
        parts.append(_escape_bare_slash_commands(plan.append))
    if plan.preamble:
        parts.append(plan.preamble)
    parts.append(text)
    return "\n\n".join(part for part in parts if part)


def build_watermark(
    request: Any,
    plan: Plan,
    *,
    applied: bool = True,
    session_handle: str = "",
    assistant_text: str = "",
    own_assistant: bool = True,
    outcome_state: str = "delivered",
    cancelled_acked: bool | None = None,
) -> dict[str, Any]:
    """Compute the updated watermark dict without touching SQLite (for coalesced turn-end writes)."""
    state_norm = str(outcome_state or "delivered").strip().lower()
    if state_norm not in _OUTCOME_STATES:
        state_norm = "unknown"
    if state_norm == "cancelled_acked" and cancelled_acked is False:
        state_norm = "unknown"
    context = getattr(request, "context", None)
    watermark = dict(plan.watermark)
    watermark.update({
        "version": VERSION,
        "session_id": str(session_handle or watermark.get("session_id") or ""),
        "profile": str((getattr(context, "profile_home", "") if context is not None else "")
                       or watermark.get("profile") or ""),
        "user_id": str((getattr(context, "user_id", "") if context is not None else "")
                       or watermark.get("user_id") or ""),
        "outcome_state": state_norm,
    })
    if plan.binding_epoch is not None:
        watermark["binding_epoch"] = plan.binding_epoch
    if plan.stable_hash:
        watermark["stable_hash"] = plan.stable_hash
        watermark["stable_delivered"] = bool(applied)
    if state_norm == "unknown":
        watermark["pending_unknown_row"] = True
    else:
        watermark.pop("pending_unknown_row", None)
    row_hash = plan.current_row_hash or (
        plan.current_row_key if plan.current_row_key.startswith("h:") else (
            _row_hash({"role": "user", "content": normalize_row_content(getattr(request, "text", ""))})
            if getattr(request, "text", None) is not None else ""
        )
    )
    row_id = plan.current_row_id or (
        plan.current_row_key if plan.current_row_key and not plan.current_row_key.startswith("h:") else ""
    )
    if row_id or row_hash or plan.current_row_key:
        watermark["last_row_id"] = row_id or row_hash or plan.current_row_key
        watermark["last_row_hash"] = row_hash
        watermark["last_assistant_hash"] = (
            _row_hash({"role": "assistant", "content": assistant_text})
            if assistant_text else ""
        )
        watermark["own_assistant_pending"] = bool(own_assistant)
        watermark["delivered_rows"] = int(watermark.get("delivered_rows") or 0) + len(plan.delivered_row_keys) + 1
    elif plan.delivered_row_keys:
        watermark["last_row_id"] = plan.delivered_row_keys[-1]
        watermark["delivered_rows"] = int(watermark.get("delivered_rows") or 0) + len(plan.delivered_row_keys)
    return watermark


def record_watermark_in_memory(session_id: str, watermark: dict[str, Any]) -> None:
    if not session_id:
        return
    key = _memory_key(session_id)
    if key not in _memory and len(_memory) >= _MAX_MEMORY:
        _memory.pop(next(iter(_memory)))
    _memory[key] = dict(watermark)


def commit(
    agent: Any,
    request: Any,
    plan: Plan,
    *,
    applied: bool = True,
    session_handle: str = "",
    assistant_text: str = "",
    own_assistant: bool = True,
    outcome_state: str = "delivered",
    cancelled_acked: bool | None = None,
) -> None:
    """Persist what this turn actually handed over. Call only after the prompt succeeded."""
    session_id = str(getattr(request, "session_id", "") or "")
    if not session_id:
        return
    watermark = build_watermark(
        request,
        plan,
        applied=applied,
        session_handle=session_handle,
        assistant_text=assistant_text,
        own_assistant=own_assistant,
        outcome_state=outcome_state,
        cancelled_acked=cancelled_acked,
    )
    write_watermark(agent, session_id, watermark)
