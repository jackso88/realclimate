"""The monitor must keep accepting heartbeats that carry load figures."""

from realclimate_contracts import Envelope

from app.health_monitor.tests.test_health_monitor_heartbeat_contract import (
    RecordingBus,
    make_tracker,
)
from app.messaging.health import publish_heartbeat


def test_a_heartbeat_with_load_figures_is_still_accepted_by_the_monitor():
    tracker = make_tracker()
    bus = RecordingBus()
    publish_heartbeat(bus, "core", cpu_percent=42.5, memory_mb=120.0)
    received = Envelope.decode(bus.messages[0].encode())

    accepted = tracker.record(
        received, now_monotonic=100.0, now_epoch=received.payload["sent_at"]
    )

    assert accepted is True
