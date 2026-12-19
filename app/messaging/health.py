"""Heartbeat publishing helpers for long-running Kafka services."""

from datetime import datetime, timezone
import logging
from threading import Event, Lock, Thread
import time

from realclimate_contracts import Envelope
from realclimate_contracts.topics import HEALTH_HEARTBEATS

from app.messaging.process_metrics import ProcessMetrics

logger = logging.getLogger(__name__)


def publish_heartbeat(
    bus,
    service: str,
    busy_seconds: float = 0.0,
    *,
    cpu_percent: float | None = None,
    memory_mb: float | None = None,
) -> None:
    """Publish a timestamped liveness heartbeat for one service.

    A heartbeat proves the process is alive, not that it is making progress, so
    it also reports how long the service has been busy with its current message.
    The health monitor uses that to spot a worker that is alive but stuck.

    Args:
        bus: Kafka bus used to publish the heartbeat.
        service: Stable service name recognized by the health monitor.
        busy_seconds: How long the service has been handling its current
            message; 0 while idle.
        cpu_percent: Share of one CPU core the process used since the previous
            heartbeat; left out of the message when unknown.
        memory_mb: Resident memory of the process in megabytes; left out of the
            message when unknown.
    """
    sent_at = datetime.now(timezone.utc).timestamp()
    payload = {
        "service": service,
        "sent_at": sent_at,
        "busy_seconds": round(max(0.0, busy_seconds), 1),
    }
    if cpu_percent is not None:
        payload["cpu_percent"] = round(max(0.0, cpu_percent), 1)
    if memory_mb is not None:
        payload["memory_mb"] = round(max(0.0, memory_mb), 1)
    bus.publish(
        HEALTH_HEARTBEATS,
        Envelope.create("heartbeat", payload),
        key=service,
    )


class HeartbeatReporter:
    """Publish liveness messages periodically on a daemon thread.

    Args:
        bus: Kafka bus shared with the worker process.
        service: Stable service name used in monitoring alerts.
        interval_seconds: Delay between heartbeats; the first is sent at start.
        metrics: Source of the process CPU and memory figures sent with every
            heartbeat; a new one is created when omitted.
    """

    def __init__(
        self,
        bus,
        service: str,
        interval_seconds: float = 30,
        metrics: ProcessMetrics | None = None,
    ) -> None:
        self.bus = bus
        self.service = service
        self.interval_seconds = interval_seconds
        self.metrics = metrics or ProcessMetrics()
        self._stop_event = Event()
        self._thread: Thread | None = None
        self._busy_since: float | None = None
        self._busy_lock = Lock()

    def mark_busy(self) -> None:
        """Record that the worker started handling a message."""
        with self._busy_lock:
            self._busy_since = time.monotonic()

    def mark_idle(self) -> None:
        """Record that the worker finished handling its message."""
        with self._busy_lock:
            self._busy_since = None

    def busy_seconds(self) -> float:
        """Return how long the current message has been in progress.

        Returns:
            Seconds since ``mark_busy``, or 0 when the worker is idle.
        """
        with self._busy_lock:
            if self._busy_since is None:
                return 0.0
            return time.monotonic() - self._busy_since

    def start(self) -> None:
        """Start the background heartbeat loop once."""
        if self._thread and self._thread.is_alive():
            return
        self._stop_event.clear()
        self._thread = Thread(
            target=self._publish_until_stopped,
            name=f"{self.service}-heartbeat",
            daemon=True,
        )
        self._thread.start()

    def stop(self, timeout_seconds: float = 2) -> None:
        """Request shutdown and wait briefly for the reporting thread.

        Args:
            timeout_seconds: Maximum time to wait for the daemon thread.
        """
        self._stop_event.set()
        if self._thread:
            self._thread.join(timeout_seconds)

    def _publish_until_stopped(self) -> None:
        """Send an immediate heartbeat and continue until stopped."""
        while not self._stop_event.is_set():
            try:
                sample = self.metrics.sample()
                publish_heartbeat(
                    self.bus,
                    self.service,
                    self.busy_seconds(),
                    cpu_percent=sample.cpu_percent,
                    memory_mb=sample.memory_mb,
                )
            except Exception:
                logger.exception("Could not publish heartbeat for %s", self.service)
            if self._stop_event.wait(self.interval_seconds):
                return
