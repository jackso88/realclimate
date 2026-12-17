"""Tests for heartbeat states, the heartbeat listener and consumer lag."""

from queue import Empty, Queue
from time import monotonic, sleep
from types import SimpleNamespace

import pytest
from realclimate_contracts import Envelope

from app.dashboard.monitoring import (
    HeartbeatBoard,
    HeartbeatListener,
    LagReader,
    MonitoringService,
)
from app.messaging.exceptions import MessagingError
from app.messaging.tests.fixtures.fixtures_kafka import FakeMessage

SERVICES = ("core", "uploader")
NOW = 10_000.0


def heartbeat(service="core", sent_at=NOW, busy=0.0, command="heartbeat", **extra):
    payload = {"service": service, "sent_at": sent_at, "busy_seconds": busy}
    payload.update(extra)
    return Envelope.create(command, payload)


def make_board(**overrides):
    settings = {
        "services": SERVICES,
        "timeout_seconds": 120,
        "max_busy_seconds": 600,
        "busy_limits": {"uploader": 30},
        "clock": lambda: NOW,
    }
    settings.update(overrides)
    return HeartbeatBoard(**settings)


def states(board):
    return {status.service: status.state for status in board.snapshot()}


def test_services_without_a_heartbeat_are_unknown():
    board = make_board()

    assert states(board) == {"core": "unknown", "uploader": "unknown"}
    assert board.snapshot()[0].age_seconds is None


def test_fresh_idle_heartbeat_is_ok_and_reports_its_age():
    board = make_board()

    assert board.record(heartbeat(sent_at=NOW - 12.34))

    status = board.snapshot()[0]
    assert status.state == "ok"
    assert status.age_seconds == 12.3
    assert status.busy_limit_seconds == 600


def test_old_heartbeat_means_the_service_is_down():
    board = make_board()
    board.record(heartbeat(sent_at=NOW - 121))

    assert states(board)["core"] == "down"


def test_long_busy_time_means_stuck_using_the_service_limit():
    board = make_board()
    board.record(heartbeat("core", sent_at=NOW - 1, busy=601))
    board.record(heartbeat("uploader", sent_at=NOW - 1, busy=31))

    assert states(board) == {"core": "stuck", "uploader": "stuck"}
    assert board.snapshot()[1].busy_limit_seconds == 30


def test_busy_time_below_the_limit_is_ok():
    board = make_board()
    board.record(heartbeat("core", sent_at=NOW - 1, busy=599))

    assert states(board)["core"] == "ok"


def test_a_down_service_is_not_reported_as_stuck():
    board = make_board()
    board.record(heartbeat(sent_at=NOW - 500, busy=9999))

    assert states(board)["core"] == "down"


def test_future_heartbeat_has_zero_age():
    board = make_board()
    board.record(heartbeat(sent_at=NOW + 3))

    assert board.snapshot()[0].age_seconds == 0.0


@pytest.mark.parametrize(
    "message",
    [
        heartbeat(command="other"),
        heartbeat(service="unknown-service"),
        Envelope.create("heartbeat", {"service": 5, "sent_at": NOW}),
        Envelope.create("heartbeat", {"service": "core", "sent_at": "now"}),
        Envelope.create("heartbeat", {"service": "core", "sent_at": True}),
        Envelope.create("heartbeat", {"service": "core", "sent_at": float("inf")}),
        Envelope.create("heartbeat", {"service": "core"}),
    ],
)
def test_invalid_heartbeats_are_rejected(message):
    board = make_board()

    assert not board.record(message)
    assert states(board)["core"] == "unknown"


def test_older_or_repeated_heartbeat_does_not_replace_the_newest():
    board = make_board()
    board.record(heartbeat(sent_at=NOW - 10, busy=1))

    assert not board.record(heartbeat(sent_at=NOW - 10, busy=500))
    assert not board.record(heartbeat(sent_at=NOW - 20, busy=500))
    assert board.snapshot()[0].busy_seconds == 1.0
    assert board.record(heartbeat(sent_at=NOW - 5, busy=2))


@pytest.mark.parametrize("busy", ["long", True, -1, float("nan"), None])
def test_malformed_busy_time_counts_as_idle(busy):
    board = make_board()
    message = Envelope.create(
        "heartbeat", {"service": "core", "sent_at": NOW - 1, "busy_seconds": busy}
    )

    assert board.record(message)
    assert board.snapshot()[0].busy_seconds == 0.0


def test_heartbeat_without_busy_time_is_accepted():
    board = make_board()
    message = Envelope.create("heartbeat", {"service": "core", "sent_at": NOW - 1})

    assert board.record(message)
    assert states(board)["core"] == "ok"


class FakeTailConsumer:
    """Block on a queue like ``poll`` does and record lifecycle calls."""

    def __init__(self, topic_known=True):
        self.topic_known = topic_known
        self.records = Queue()
        self.config = None
        self.assigned = None
        self.closed = False

    def list_topics(self, topic, timeout):
        topics = {}
        if self.topic_known:
            topics[topic] = SimpleNamespace(
                error=None, partitions={0: object(), 1: object()}
            )
        return SimpleNamespace(topics=topics)

    def get_watermark_offsets(self, topic_partition, timeout):
        return (0, 5 + topic_partition.partition)

    def assign(self, partitions):
        self.assigned = list(partitions)

    def poll(self, timeout):
        try:
            item = self.records.get(timeout=timeout)
        except Empty:
            return None
        if isinstance(item, BaseException):
            raise item
        return item

    def close(self):
        self.closed = True


class FakeError:
    def __init__(self, message, code):
        self.message = message
        self._code = code

    def str(self):
        return self.message

    def code(self):
        return self._code


def wait_until(condition, timeout=5.0):
    deadline = monotonic() + timeout
    while not condition():
        assert monotonic() < deadline, "condition was not met in time"
        sleep(0.01)


@pytest.fixture
def tail():
    consumer = FakeTailConsumer()
    board = make_board(clock=lambda: NOW)

    def factory(config):
        consumer.config = config
        return consumer

    listener = HeartbeatListener(
        {"bootstrap.servers": "broker:9093"},
        board,
        consumer_factory=factory,
        poll_timeout=0.01,
    )
    listener.start()
    yield listener, board, consumer
    listener.stop()


def test_listener_starts_at_the_end_of_every_partition(tail):
    listener, _, consumer = tail

    assert [(p.partition, p.offset) for p in consumer.assigned] == [(0, 5), (1, 6)]
    assert consumer.config["bootstrap.servers"] == "broker:9093"
    assert consumer.config["group.id"].startswith("dashboard-heartbeats-")
    assert listener.is_running


def test_listener_feeds_the_board_and_skips_bad_records(tail):
    _, board, consumer = tail

    consumer.records.put(FakeMessage(error=FakeError("end", -191)))
    consumer.records.put(FakeMessage(error=FakeError("broker failure", 1)))
    consumer.records.put(FakeMessage(b"not an envelope"))
    consumer.records.put(FakeMessage(heartbeat(sent_at=NOW - 1).encode()))

    wait_until(lambda: states(board)["core"] == "ok")


def test_starting_twice_keeps_the_running_listener(tail):
    listener, _, consumer = tail
    assigned = consumer.assigned

    listener.start()

    assert consumer.assigned is assigned


def test_start_fails_and_closes_the_consumer_when_the_topic_is_missing():
    consumer = FakeTailConsumer(topic_known=False)
    listener = HeartbeatListener(
        {}, make_board(), consumer_factory=lambda config: consumer
    )

    with pytest.raises(MessagingError, match="is not available"):
        listener.start()

    assert consumer.closed
    assert not listener.is_running


def test_stop_closes_the_consumer(tail):
    listener, _, consumer = tail

    listener.stop()

    assert consumer.closed
    assert not listener.is_running


def test_unexpected_failure_ends_the_listener_and_closes_the_consumer(tail):
    listener, _, consumer = tail

    consumer.records.put(RuntimeError("poll failed"))

    wait_until(lambda: not listener.is_running)
    assert consumer.closed


class FakeFuture:
    def __init__(self, result=None, error=None):
        self._result = result
        self._error = error

    def result(self, timeout=None):
        if self._error:
            raise self._error
        return self._result


class FakeAdmin:
    def __init__(self, groups):
        self.groups = groups

    def list_consumer_group_offsets(self, requests):
        group = requests[0].group_id
        return {group: self.groups[group]}


class FakeLagConsumer:
    def __init__(self, ends):
        self.ends = ends
        self.closed = False
        self.config = None

    def get_watermark_offsets(self, topic_partition, timeout):
        return (0, self.ends[(topic_partition.topic, topic_partition.partition)])

    def close(self):
        self.closed = True


def committed(*positions):
    return FakeFuture(
        SimpleNamespace(
            topic_partitions=[
                SimpleNamespace(topic=topic, partition=partition, offset=offset)
                for topic, partition, offset in positions
            ]
        )
    )


def test_lag_is_the_distance_between_committed_and_end_offsets():
    consumer = FakeLagConsumer({("a", 0): 10, ("a", 1): 7, ("b", 0): 3})
    admin = FakeAdmin(
        {
            "g1": committed(("a", 0, 4), ("a", 1, 7), ("b", 0, 5)),
            "g2": committed(),
        }
    )
    reader = LagReader(
        {"bootstrap.servers": "broker"},
        ("g1", "g2"),
        admin_factory=lambda config: admin,
        consumer_factory=lambda config: consumer,
    )

    first, second = reader.read()

    assert first.model_dump() == {
        "group": "g1",
        "total_lag": 6,
        "topics": {"a": 6, "b": 0},
        "error": None,
    }
    assert (second.total_lag, second.topics) == (0, {})
    assert consumer.closed


def test_partitions_without_a_committed_offset_are_skipped():
    consumer = FakeLagConsumer({("a", 0): 10})
    admin = FakeAdmin({"g": committed(("a", 0, -1001))})
    reader = LagReader(
        {},
        ("g",),
        admin_factory=lambda config: admin,
        consumer_factory=lambda config: consumer,
    )

    assert reader.read()[0].topics == {}


def test_a_failing_group_gets_an_error_and_does_not_hide_the_others():
    consumer = FakeLagConsumer({("a", 0): 10})
    admin = FakeAdmin(
        {
            "bad": FakeFuture(error=RuntimeError("access=secret denied")),
            "good": committed(("a", 0, 9)),
        }
    )
    reader = LagReader(
        {},
        ("bad", "good"),
        admin_factory=lambda config: admin,
        consumer_factory=lambda config: consumer,
    )

    bad, good = reader.read()

    assert bad.total_lag is None
    assert "access=<redacted>" in bad.error
    assert good.total_lag == 1


class CountingLagReader:
    def __init__(self):
        self.reads = 0

    def read(self):
        self.reads += 1
        return [SimpleNamespace(group="g", reads=self.reads)]


def test_lag_reading_is_reused_until_the_cache_expires():
    clock = SimpleNamespace(now=100.0)
    reader = CountingLagReader()
    board = make_board()
    listener = SimpleNamespace(is_running=True)
    service = MonitoringService(
        board,
        listener,
        reader,
        lag_cache_seconds=15,
        clock=lambda: clock.now,
        wall_clock=lambda: 123.0,
    )

    service._current_lag()
    clock.now += 14
    service._current_lag()
    assert reader.reads == 1

    clock.now += 1
    service._current_lag()
    assert reader.reads == 2


def test_report_combines_states_lag_and_listener_status():
    board = make_board()
    board.record(heartbeat(sent_at=NOW - 1))
    listener = SimpleNamespace(is_running=False)
    lag = LagReader.__new__(LagReader)
    lag.read = lambda: []
    service = MonitoringService(board, listener, lag, wall_clock=lambda: 55.0)

    report = service.report()

    assert report.generated_at == 55.0
    assert report.heartbeats_listening is False
    assert [item.state for item in report.services] == ["ok", "unknown"]
    assert report.lag == []
