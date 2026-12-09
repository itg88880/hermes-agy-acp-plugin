"""Operator session rules for the AGY ACP provider — negotiated, idempotent on every open.

``agy acp`` can append text to the *session* system prompt. It is an extension, not part of ACP
core, so it is used only when the agent says so itself::

    initialize.result.agentCapabilities._meta.antigravity.systemPrompt.append === true

and the sanctioned wire shape is the same extension on ``session/new`` and ``session/resume``::

    params._meta = {"antigravity": {"systemPrompt": {"append": "<rules>"}}}

Three measured facts of agy 1.5.19 shape this module (deterministic offline probes, fresh
processes, one sentinel question per probe, no other inference):

* the append **rides the opening call** — ``session/new`` and ``session/resume`` alike. A resume
  without it rebuilds the session's system prompt *empty*: the model answered "None" to a
  sentinel question while the conversation store still held the first turn's text. So rules
  sent only on ``session/new`` are present on turn 1 and silently gone from turn 2 on. Every
  reopen must carry them, which is also what the reference hosts do (T3 sends its
  ``sessionMeta`` on new/load/resume/fork; Orca sets ``sessionMetaOnReopen``).
* re-sending is **idempotent**: the fresh text replaces the old append (the model answered with
  the newly sent sentinel; the store is not rewritten). A resumed session therefore never
  accumulates copies of the same rules.
* the **text fallback is durable in the transcript** — a rule token sent as leading text on turn 1
  was still recalled after a restart+resume. It is repeated only when the host says the earlier
  copy can no longer be in context (local compaction), so a normal resume adds no duplicate.

Absent capability is the only fallback case: when rules exist and the agent did not advertise the
append, they ride as a leading text block (once, or again after compaction). The user can see
exactly what the model was told. Without rules nothing is added at all, so a plain agy chat keeps
its exact previous wire payload.
"""

from __future__ import annotations

import re
from typing import Any, Optional

#: Bounded to accommodate full native GEMINI.md global rules (up to 24 KB) plus authorized skills.
MAX_INSTRUCTIONS_CHARS = 32000
NOTE_LIMIT = 200

EMPTY_MODE = "none"
META_MODE = "meta"
TEXT_MODE = "text"

_BLANK_RUN = re.compile(r"\n{3,}")
_CONTROL = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]")

FALLBACK_OPEN = ("[Operator instructions for this AGY session. The CLI did not advertise a "
                 "system-prompt append, so they travel as text with this message.]")
FALLBACK_CLOSE = "[End of operator instructions.]"

#: Deterministic, frozen-prefix hint advising AGY to offload heavy/long tasks via delegation_bridge.
DELEGATION_ROUTING_HINT = (
    "Offload heavy/long tasks (>45s builds, full test suites, broad multi-file sweeps, "
    "second-opinion reviews) via `delegate_launch` + `delegate_result` to free/low-cost "
    "worker routes so this main session stays slim and preserves KV cache."
)


def normalize(instructions: Any) -> str:
    """Plain text of the rules: control-stripped, blank runs collapsed, bounded.

    ``""`` when there is nothing usable, so every other helper can treat it as absent.
    """
    if instructions is None:
        return ""
    text = _CONTROL.sub(" ", str(instructions)).replace("\r\n", "\n").replace("\r", "\n")
    text = _BLANK_RUN.sub("\n\n", text).strip()
    if not text:
        return ""
    return text if len(text) <= MAX_INSTRUCTIONS_CHARS else text[: MAX_INSTRUCTIONS_CHARS - 1] + "…"


def supported(hello: Any) -> bool:
    """Whether this agent advertised ``_meta.antigravity.systemPrompt.append`` (literal true)."""
    capabilities = hello.get("agentCapabilities") if isinstance(hello, dict) else None
    extension = capabilities.get("_meta") if isinstance(capabilities, dict) else None
    antigravity = extension.get("antigravity") if isinstance(extension, dict) else None
    prompt = antigravity.get("systemPrompt") if isinstance(antigravity, dict) else None
    return isinstance(prompt, dict) and prompt.get("append") is True


def mode(hello: Any, instructions: Any, *, resuming: bool, repeat_text: bool = False) -> str:
    """``meta`` | ``text`` | ``none`` for THIS session open (never raises).

    ``repeat_text`` is the host's verdict that the copy already in the transcript is gone (local
    compaction) or never landed. It only matters on a resume, and only without the capability.
    """
    if not normalize(instructions):
        return EMPTY_MODE
    if supported(hello):
        return META_MODE
    return TEXT_MODE if (not resuming or repeat_text) else EMPTY_MODE


def session_meta(instructions: Any) -> Optional[dict[str, Any]]:
    """The sanctioned ``session/new``/``session/resume`` ``_meta`` payload, or ``None``."""
    text = normalize(instructions)
    return {"antigravity": {"systemPrompt": {"append": text}}} if text else None


def fallback_text(instructions: Any) -> Optional[str]:
    """Leading text block content for the unsupported-capability fallback, or ``None``."""
    text = normalize(instructions)
    if not text:
        return None
    return f"{FALLBACK_OPEN}\n\n{text}\n\n{FALLBACK_CLOSE}"


def delegation_routing_hint() -> str:
    """Return the frozen-prefix cost-aware delegation routing hint for AGY sessions."""
    return DELEGATION_ROUTING_HINT


__all__ = ["DELEGATION_ROUTING_HINT", "EMPTY_MODE", "META_MODE", "TEXT_MODE",
           "delegation_routing_hint", "fallback_text", "mode", "normalize",
           "session_meta", "supported"]
