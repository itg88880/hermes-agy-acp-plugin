"""Native ``/compact``: hand a human ``/compress`` to the SAME ``agy acp`` session.

Agy's conversation lives in its own ACP session (resumed by handle, never replayed), so
compaction belongs to the CLI: an ML AI Code summary of the transcript mirror would be a
duplicate of a thread core cannot see, persisted as if it were history. This compactor routes
one human ``/compress`` to ``acp_client.compact_session`` against the stored session handle —
never a new upstream session, never a local or auxiliary summary, and an outcome the user can
trust: ``compacted``, agy's own ``skipped``, an honest ``unconfirmed``, or ``cancelled``.
Errors propagate (the surface's failure path shows them); unknown statuses raise.

No transcript row, snapshot, lease or session key is touched: the mirror is exactly the rows
the user can already read. Usage, when a later child ships it, flows through ``native_usage``.
"""

from __future__ import annotations

import logging
from typing import Any, Callable, Optional

logger = logging.getLogger(__name__)


def _adapter():
    from . import adapter

    return adapter


def _cancelled(agent: Any) -> Callable[[], bool]:
    """The user's stop button, the same signal the turn runner watches."""
    return lambda: bool(getattr(agent, "_interrupt_requested", False))


def _full_access(agent: Any) -> bool:
    """The host's verified desktop/local-foreground effective-approval verdict (adapter-owned).
    Absent helper ⇒ fail closed: the compact runs with the gate off, never silently wide."""
    from . import adapter

    fn = getattr(adapter, "full_access", None)
    return bool(fn(agent)) if callable(fn) else False


def _usage_sink(agent: Any, hermes_session_id: str) -> Optional[Callable[[int, int], None]]:
    """``on_usage`` forwarder to the plugin's native_usage recorder, when that child exists.

    Absent module ⇒ ``None``: the compact simply reports no usage, never an invented figure.
    """
    try:
        from .native_usage import record_native_usage
    except Exception:
        return None

    def on_usage(used: int, size: int) -> None:
        try:
            record_native_usage(agent, hermes_session_id, used, size)
        except Exception:
            logger.debug("agy acp: native usage record failed", exc_info=True)

    return on_usage


def _reply(status: str, detail: str) -> str:
    """One honest user-facing line per status (``detail`` is agy's own compact reply, if any).

    agy's text reply is NOT its confirmation: a native compact can end as a silent end_turn and
    land later as a SYSTEM/CHECKPOINT/DONE entry in agy's own transcript. ``compacted`` is only
    rendered when compact_session confirmed it that way; ``unconfirmed`` must never read as
    success and must not invite an immediate retry — the operation may still be running, and a
    second one on the same thread is exactly what this must not start.
    """
    if status == "compacted":
        line = ("🗜️ agy compacted its conversation (confirmed by its compaction checkpoint). "
                "The chat rows here are unchanged.")
    elif status == "skipped":
        line = "Nothing to compress: agy skipped the compaction."
    elif status == "unconfirmed":
        line = ("⚠️ agy did not confirm a completed compaction (no compaction checkpoint) — nothing "
                "is recorded as changed. Its compaction may still be running: wait for the "
                "SYSTEM/CHECKPOINT/DONE entry in agy's transcript before running /compress again.")
    elif status == "cancelled":
        line = "Compress was cancelled."
    else:  # unreachable via compact_session's contract; guarded again by the host renderer
        raise RuntimeError(f"native compaction returned unknown status {status!r}")
    return f"{line}\n{detail}" if detail else line


def compact(agent: Any, hermes_session_id: str, request: Any = None) -> dict[str, str]:
    """The native compactor registered for ``acp_agent`` (see ``agent.turn_runtime_registry``).

    Returns ``{"status", "text"}``; raises on error. Never starts an agy session: without this
    chat's stored handle there is nothing to compact, and that is reported, not papered over.
    """
    hermes_session_id = str(hermes_session_id or "")
    if bool(getattr(request, "preview", False)):
        return {
            "status": "preview",
            "text": "Preview — no changes made. Native Antigravity /compact was not run.",
        }
    if _cancelled(agent)():
        return {"status": "cancelled", "text": "Compress was cancelled."}  # stopped before it began
    state = _adapter()._read_state(agent, hermes_session_id)
    session_id = str(state.get("session_id") or "")
    if not session_id:
        return {"status": "skipped", "text": (
            "Nothing to compress yet: this chat has no agy conversation to compact — send a "
            "message first. A compress never starts one.")}

    from .acp_client import compact_session

    # The session's OWN cwd: a resumed ACP conversation must join the workspace it was started
    # in (the adapter refuses a mismatch), so the stored value wins over anything current.
    cwd = str(state.get("cwd") or "") or str(getattr(agent, "session_cwd", "") or "") or None
    from ..accounts.account_runtime import route_for_turn
    _, home = route_for_turn(state)
    try:
        result = compact_session(
            cwd=cwd,
            session_id=session_id,
            full_access=_full_access(agent),
            on_usage=_usage_sink(agent, hermes_session_id),
            cancelled=_cancelled(agent),
            **({"managed_home": home} if home is not None else {}),
        )
    except InterruptedError as exc:
        if getattr(exc, "cancel_acked", None) is False and "before send" not in str(exc).lower():
            return {"status": "unconfirmed", "text": _reply("unconfirmed", "")}
        return {"status": "cancelled", "text": "Compress was cancelled."}

    status = str(result.get("status") or "")
    detail = str(result.get("text") or "").strip()
    if status not in {"compacted", "skipped", "unconfirmed", "cancelled"}:
        raise RuntimeError(f"native compaction returned unknown status {status!r}")
    if status == "compacted":
        # The summary replaced the rows the operator rules rode in as text: re-deliver them on the
        # next turn instead of trusting a copy the compaction dropped.
        from . import host_context

        host_context.invalidate_rules(agent, hermes_session_id)
    return {"status": status, "text": _reply(status, detail)}
