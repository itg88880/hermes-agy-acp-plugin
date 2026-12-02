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

from __future__ import annotations

from contextlib import contextmanager
import contextvars
import math
import threading

#: Used only when ``approvals.timeout`` cannot be read (and for ``0``/negative values).
FALLBACK_WINDOW_S = 300.0
#: Hard ceiling on all credited wait in one exchange, whatever the configured gate window says.
MAX_CREDIT_S = 900.0
#: Reading window for the agent's own receipt after an answer that had to be refused as too late.
LATE_GRACE_S = 3.0

_HOST_WAIT_SCOPE: contextvars.ContextVar[str] = contextvars.ContextVar("agy_host_wait_scope", default="")
_HOST_WAIT_LOCK = threading.Lock()
_HOST_WAIT_COUNTS: dict[str, int] = {}
_HOST_WAIT_TOTAL = 0


def current_host_wait_scope() -> str:
    return _HOST_WAIT_SCOPE.get()


@contextmanager
def host_wait_scope(scope_key: str):
    token = _HOST_WAIT_SCOPE.set(str(scope_key or ""))
    try:
        yield
    finally:
        _HOST_WAIT_SCOPE.reset(token)


def begin_host_wait(scope_key: str = "") -> None:
    global _HOST_WAIT_TOTAL
    key = str(scope_key or "")
    with _HOST_WAIT_LOCK:
        _HOST_WAIT_TOTAL += 1
        _HOST_WAIT_COUNTS[key] = _HOST_WAIT_COUNTS.get(key, 0) + 1


def end_host_wait(scope_key: str = "") -> None:
    global _HOST_WAIT_TOTAL
    key = str(scope_key or "")
    with _HOST_WAIT_LOCK:
        _HOST_WAIT_TOTAL = max(0, _HOST_WAIT_TOTAL - 1)
        count = _HOST_WAIT_COUNTS.get(key, 0)
        if count <= 1:
            _HOST_WAIT_COUNTS.pop(key, None)
        else:
            _HOST_WAIT_COUNTS[key] = count - 1


def host_wait_active(scope_key: str = "") -> bool:
    key = str(scope_key or "")
    with _HOST_WAIT_LOCK:
        if key:
            return _HOST_WAIT_COUNTS.get(key, 0) > 0
        return _HOST_WAIT_TOTAL > 0


@contextmanager
def host_wait(scope_key: str = ""):
    begin_host_wait(scope_key)
    try:
        yield
    finally:
        end_host_wait(scope_key)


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
        timeout: float | None = None,
        *,
        now,
        allowance: float | None = None,
        max_timeout: float | None = None,
        host_wait_key: str | None = None,
        host_wait_probe=None,
        tool_idle_window: float | None = None,
        active_tool_probe=None,
    ):
        self._lock = threading.RLock()
        self._now = now
        idle_val: float | None = None
        if timeout is not None:
            t_f = float(timeout)
            if math.isfinite(t_f) and t_f > 0:
                idle_val = t_f
        self.idle_window = idle_val

        hard_val: float | None = None
        if max_timeout is not None:
            m_f = float(max_timeout)
            hard_val = m_f if (math.isfinite(m_f) and m_f > 0) else math.inf

        started_at = now()
        self._last_progress_at = started_at
        if self.idle_window is None:
            self._sliding = False
            self.tool_idle_window: float | None = None
            self.hard_deadline = (
                started_at + hard_val
                if (hard_val is not None and math.isfinite(hard_val))
                else math.inf
            )
            self.deadline = self.hard_deadline
        else:
            self.deadline = started_at + self.idle_window
            if hard_val is None:
                self._sliding = False
                self.hard_deadline = self.deadline
                self.tool_idle_window = self.idle_window
            else:
                self._sliding = True
                self.hard_deadline = (
                    started_at + max(hard_val, self.idle_window)
                    if math.isfinite(hard_val)
                    else math.inf
                )
                if tool_idle_window is not None:
                    ti_f = float(tool_idle_window)
                    self.tool_idle_window = (
                        max(self.idle_window, ti_f)
                        if (math.isfinite(ti_f) and ti_f > 0)
                        else self.idle_window
                    )
                else:
                    self.tool_idle_window = self.idle_window
        self.allowance = min(window(), MAX_CREDIT_S) if allowance is None else allowance
        self.spent = 0.0
        self.waiting_since: float | None = None
        self.late = False
        self._sealed = False
        self._active_tool_extended = False
        self._host_wait_key = str(
            current_host_wait_scope() if host_wait_key is None else host_wait_key
        )
        self._host_wait_probe = host_wait_probe
        self._active_tool_probe = active_tool_probe

    def is_tool_active(self) -> bool:
        if callable(self._active_tool_probe):
            try:
                return bool(self._active_tool_probe())
            except Exception:
                return False
        return False

    def touch(self) -> None:
        """Slide the idle deadline forward on live upstream progress, up to ``hard_deadline``."""
        with self._lock:
            if (
                not self._sliding
                or self.idle_window is None
                or self.late
                or self._sealed
                or self.waiting_since is not None
            ):
                return
            current = self._now()
            self._last_progress_at = current
            if current < self.hard_deadline:
                if (
                    self.tool_idle_window is not None
                    and self.tool_idle_window > self.idle_window
                    and self.is_tool_active()
                ):
                    self._active_tool_extended = True
                    self.deadline = min(
                        self.hard_deadline,
                        max(self.deadline, current + self.tool_idle_window),
                    )
                else:
                    self._active_tool_extended = False
                    self.deadline = min(self.hard_deadline, current + self.idle_window)

    def is_host_wait_active(self) -> bool:
        if callable(self._host_wait_probe):
            try:
                return bool(self._host_wait_probe())
            except Exception:
                return False
        return host_wait_active(self._host_wait_key)

    def suspend_idle(self) -> bool:
        """Keep the idle window alive while a host tool or active ACP tool call is executing, capped by ``hard_deadline``."""
        with self._lock:
            if (
                self.late
                or self._sealed
                or self.waiting_since is not None
                or self.idle_window is None
            ):
                return False
            if self.is_host_wait_active():
                if self._sliding:
                    current = self._now()
                    if current < self.hard_deadline:
                        self._last_progress_at = current
                        self.deadline = min(self.hard_deadline, max(self.deadline, current + self.idle_window))
                return True
            if (
                self._sliding
                and self.tool_idle_window is not None
                and self.tool_idle_window > self.idle_window
                and self.is_tool_active()
            ):
                self._active_tool_extended = True
                target = min(self.hard_deadline, self._last_progress_at + self.tool_idle_window)
                if target > self.deadline:
                    self.deadline = target
                return True
            return False

    def seal_primary(self, grace_s: float = 3.0) -> None:
        """Seal the primary turn deadline once the primary reply has arrived."""
        with self._lock:
            self._sealed = True
            self.deadline = min(self.deadline, self._now() + max(0.0, float(grace_s)))

    def waiting(self) -> None:
        """Mark that a card is now with the human."""
        with self._lock:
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
        with self._lock:
            started, self.waiting_since = self.waiting_since, None
            if started is None:
                return True
            answered = self._now()
            waited = max(0.0, answered - started)
            remaining = max(0.0, self.allowance - self.spent)
            within_allowance = waited <= remaining
            credit = min(waited, remaining)
            self.spent += credit
            if self._sealed:
                return (not stopped) and within_allowance and answered < self.deadline
            self.deadline += credit
            self.hard_deadline += credit
            if not stopped and within_allowance and answered < self.deadline:
                self._last_progress_at = answered
                if self._sliding and self.idle_window is not None and answered < self.hard_deadline:
                    win = (
                        self.tool_idle_window
                        if (
                            self.tool_idle_window is not None
                            and self.tool_idle_window > self.idle_window
                            and self.is_tool_active()
                        )
                        else self.idle_window
                    )
                    self.deadline = min(self.hard_deadline, max(self.deadline, answered + win))
                return True
            self.late = True
            self.deadline = max(self.deadline, answered + LATE_GRACE_S)
            return False
