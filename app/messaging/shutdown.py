"""Stop a long-running service cleanly when it receives SIGTERM.

``docker stop`` sends SIGTERM to PID 1, and PID 1 ignores a signal that has no
handler. Without one a service is killed by SIGKILL after the grace period, and
its ``finally`` blocks never run.
"""

import logging
import signal
from collections.abc import Callable
from threading import current_thread, main_thread
from typing import TypeVar

logger = logging.getLogger(__name__)
T = TypeVar("T")


class _Interrupted(BaseException):
    """Breaks out of a wait; not an ``Exception``, so nothing else catches it."""


class GracefulShutdown:
    """Remember a SIGTERM so that a service loop can finish its work and return.

    The signal never interrupts the handling of a message: the loop checks
    :attr:`requested` between messages. Only calls made through
    :meth:`run_interruptible` are cut short.

    Call :meth:`install` and :meth:`restore`, or use it as a context manager.
    Outside the main thread, where Python cannot install handlers, it does
    nothing.
    """

    def __init__(self) -> None:
        self.requested = False
        self._interruptible = False
        self._installed = False
        self._previous = None

    def install(self) -> "GracefulShutdown":
        """Start handling SIGTERM.

        Returns:
            This object.
        """
        if current_thread() is main_thread():
            self._previous = signal.signal(signal.SIGTERM, self._handle)
            self._installed = True
        return self

    def restore(self) -> None:
        """Put the previous SIGTERM handler back."""
        if self._installed:
            signal.signal(signal.SIGTERM, self._previous or signal.SIG_DFL)
            self._installed = False
        if self.requested:
            logger.info("Stopped after SIGTERM")

    def __enter__(self) -> "GracefulShutdown":
        return self.install()

    def __exit__(self, *_exc_info) -> None:
        self.restore()

    def run_interruptible(self, wait: Callable[[], T]) -> T | None:
        """Run a blocking call that SIGTERM may abort.

        Args:
            wait: A call that is safe to abandon, such as a sleep. It is skipped
                when the shutdown has already been requested.

        Returns:
            What the call returned, or ``None`` when it was skipped or aborted.
        """
        try:
            self._interruptible = True
            if not self.requested:
                return wait()
        except _Interrupted:
            pass
        finally:
            self._interruptible = False
        return None

    def _handle(self, _signum, _frame) -> None:
        # No logging here: a signal can arrive while a log record is written.
        self.requested = True
        if self._interruptible:
            self._interruptible = False
            raise _Interrupted
