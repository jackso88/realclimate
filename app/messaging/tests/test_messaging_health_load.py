"""Tests for the process load figures that heartbeats carry."""

from types import SimpleNamespace

from app.messaging.health import HeartbeatReporter, publish_heartbeat
from app.messaging.tests.test_messaging_health import RecordingBus


def test_heartbeat_leaves_out_unknown_load_figures():
    bus = RecordingBus()

    publish_heartbeat(bus, "core")

    payload = bus.published[0][1].payload
    assert "cpu_percent" not in payload
    assert "memory_mb" not in payload


def test_heartbeat_reports_rounded_load_figures():
    bus = RecordingBus()

    publish_heartbeat(bus, "core", cpu_percent=12.345, memory_mb=85.26)

    payload = bus.published[0][1].payload
    assert payload["cpu_percent"] == 12.3
    assert payload["memory_mb"] == 85.3


def test_heartbeat_keeps_a_zero_figure_and_never_reports_negative_ones():
    bus = RecordingBus()

    publish_heartbeat(bus, "core", cpu_percent=0.0, memory_mb=-4)

    payload = bus.published[0][1].payload
    assert payload["cpu_percent"] == 0.0
    assert payload["memory_mb"] == 0.0


def test_reporter_sends_the_process_load_with_every_heartbeat():
    holder = {}
    readings = iter([(None, 80.0), (12.5, 81.0)])

    class FakeMetrics:
        def sample(self):
            cpu, memory = next(readings)
            return SimpleNamespace(cpu_percent=cpu, memory_mb=memory)

    def stop_after_two(count):
        if count == 2:
            holder["reporter"]._stop_event.set()

    bus = RecordingBus(on_publish=stop_after_two)
    holder["reporter"] = HeartbeatReporter(
        bus, "core", interval_seconds=0, metrics=FakeMetrics()
    )

    holder["reporter"]._publish_until_stopped()

    first, second = (message.payload for _, message, _ in bus.published)
    assert "cpu_percent" not in first and first["memory_mb"] == 80.0
    assert second["cpu_percent"] == 12.5 and second["memory_mb"] == 81.0


def test_reporter_measures_this_process_by_default():
    reporter = HeartbeatReporter(RecordingBus(), "core")

    assert reporter.metrics.sample().cpu_percent is None
