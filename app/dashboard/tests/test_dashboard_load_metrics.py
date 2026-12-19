"""Tests for the CPU and memory figures on the dashboard's heartbeat board."""

from types import SimpleNamespace

import pytest
from realclimate_contracts import Envelope

from app.dashboard.tests.test_dashboard_monitoring import NOW, heartbeat, make_board


def test_load_figures_of_a_live_service_are_reported():
    board = make_board()
    board.record(heartbeat(sent_at=NOW - 1, cpu_percent=12.5, memory_mb=85.3))

    status = board.snapshot()[0]

    assert (status.cpu_percent, status.memory_mb) == (12.5, 85.3)


def test_a_zero_load_figure_is_kept():
    board = make_board()
    board.record(heartbeat(sent_at=NOW - 1, cpu_percent=0, memory_mb=0))

    status = board.snapshot()[0]

    assert (status.cpu_percent, status.memory_mb) == (0.0, 0.0)


def test_heartbeats_from_older_workers_have_no_load_figures():
    board = make_board()
    board.record(heartbeat(sent_at=NOW - 1))

    status = board.snapshot()[0]

    assert (status.cpu_percent, status.memory_mb) == (None, None)


@pytest.mark.parametrize("value", ["12", True, -1, float("nan"), float("inf"), None])
def test_invalid_load_figures_count_as_unknown(value):
    board = make_board()

    assert board.record(heartbeat(sent_at=NOW - 1, cpu_percent=value, memory_mb=value))

    status = board.snapshot()[0]
    assert (status.cpu_percent, status.memory_mb) == (None, None)


def test_the_load_of_a_service_that_stopped_is_not_shown():
    board = make_board()
    board.record(heartbeat(sent_at=NOW - 500, cpu_percent=99.0, memory_mb=300.0))

    status = board.snapshot()[0]

    assert status.state == "down"
    assert (status.cpu_percent, status.memory_mb) == (None, None)


def test_a_stuck_service_still_shows_its_load():
    board = make_board()
    board.record(
        heartbeat(sent_at=NOW - 1, busy=601, cpu_percent=100.0, memory_mb=500.0)
    )

    status = board.snapshot()[0]

    assert status.state == "stuck"
    assert (status.cpu_percent, status.memory_mb) == (100.0, 500.0)


def test_what_a_worker_publishes_is_what_the_dashboard_reads():
    from app.messaging.health import publish_heartbeat

    sent = []
    bus = SimpleNamespace(publish=lambda topic, message, key=None: sent.append(message))
    publish_heartbeat(bus, "core", 3.0, cpu_percent=7.5, memory_mb=64.0)
    received = Envelope.decode(sent[0].encode())
    board = make_board(clock=lambda: received.payload["sent_at"] + 1)

    assert board.record(received)

    status = board.snapshot()[0]
    assert (status.state, status.cpu_percent, status.memory_mb) == ("ok", 7.5, 64.0)
