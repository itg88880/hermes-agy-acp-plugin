"""The finite budget for a foreground human confirmation inside one ACP exchange.

When agy asks ``session/request_permission`` the whole prompt blocks on that reply, and the host
approval gate blocks the reading thread while the real human decides. That wait is not upstream
work, so it must not be billed to the turn's ACP deadline — otherwise a turn dies at 90 s only
because nobody clicked yet.

It is still bounded, and the bound is *cumulative over the exchange*, twice over:

* the gate's own ``approvals.timeout`` (default 300 s) is what all the waits together may use up —
  a later card never gets a fresh window, it gets what an earlier one left;
* :data:`MAX_CREDIT_S` caps a validly huge configured window.

So the absolute lifetime ceiling is the prompt's timeout plus one allowance, whatever happens.

Nothing here decides or fakes an approval. It measures a wait and says whether the answer can
still be used; a refusal is decided by the caller at the moment it writes the answer.

The allowance bounds *when a positive answer may still be written*, not wall time: the approval
callback is synchronous on the reading thread, so nothing can force a card to return when the hard
cap is reached. What the cap does is refuse the answer that arrives after it, which is why the
refusal — unlike a wait — is never extended and never reopened.
"""

#: Used only when ``approvals.timeout`` cannot be read (and for ``0``/negative values).
FALLBACK_WINDOW_S = 300.0
#: Hard ceiling on all credited wait in one exchange, whatever the configured gate window says.
MAX_CREDIT_S = 900.0
#: Reading window for the agent's own receipt after an answer that had to be refused as too late.
LATE_GRACE_S = 3.0


def window() -> float:
    """The approval gate's own timeout, in seconds — its silence ends a real wait."""
    try:
        from tools.approval_context import _get_approval_timeout

        value = float(_get_approval_timeout())
    except Exception:
        return FALLBACK_WINDOW_S
    return value if value > 0 else FALLBACK_WINDOW_S


class Permits:
    """One exchange's permission and upstream-activity budget.

    When ``max_timeout`` is omitted, ``deadline`` is a fixed wall-clock bound shifted only by
    verified human approval waits. When ``max_timeout`` is provided, ``timeout`` acts as an idle
    window that slides forward on :meth:`touch` whenever upstream emits progress frames, bounded by
    ``hard_deadline`` (``start + max(max_timeout, timeout)`` plus any credited human waits).
    """

    def __init__(
        self,
        timeout: float,
        *,
        now,
        allowance: float | None = None,
        max_timeout: float | None = None,
    ):
        self._now = now
        self.idle_window = float(timeout)
        started_at = now()
        self.deadline = started_at + self.idle_window
        self._sliding = max_timeout is not None
        self.hard_deadline = (
            started_at + max(float(max_timeout), self.idle_window)
            if self._sliding
            else self.deadline
        )
        self.allowance = min(window(), MAX_CREDIT_S) if allowance is None else allowance
        self.spent = 0.0
        self.waiting_since: float | None = None
        self.late = False

    def touch(self) -> None:
        """Slide the idle deadline forward on live upstream progress, up to ``hard_deadline``."""
        if not self._sliding or self.late or self.waiting_since is not None:
            return
        current = self._now()
        if current < self.hard_deadline:
            self.deadline = min(self.hard_deadline, max(self.deadline, current + self.idle_window))

    def waiting(self) -> None:
        """Mark that a card is now with the human."""
        self.waiting_since = self._now()
        self.late = False

    def settle(self, *, stopped: bool = False) -> bool:
        """End the open wait; ``True`` only when a positive answer may still be written.

        Idempotent per wait, so a handler that settles at its send boundary and the dispatcher
        that settles afterwards cannot double-credit. Too late — or the human pressed Stop while
        the card was open — flips :attr:`late` and leaves a short one-shot grace instead of the
        deadline, because the answer the agent then gets is a refusal and its own receipt should
        still be readable. :attr:`late` is terminal for the exchange: a later card is refused
        without a human and without touching the deadline, so the readiness window is never
        reopened.
        """
        started, self.waiting_since = self.waiting_since, None
        if started is None:
            return True
        answered = self._now()
        credit = min(max(0.0, answered - started), max(0.0, self.allowance - self.spent))
        self.spent += credit
        self.deadline += credit
        self.hard_deadline += credit
        if not stopped and answered < self.deadline:
            if self._sliding and answered < self.hard_deadline:
                self.deadline = min(self.hard_deadline, max(self.deadline, answered + self.idle_window))
            return True
        self.late = True
        self.deadline = max(self.deadline, answered + LATE_GRACE_S)
        return False
