"""Unit tests for the shared reply router using a fake consumer and bus."""

from concurrent.futures import ThreadPoolExecutor
from queue import Empty, Queue
from threading import Thread
from time import monotonic, sleep
from types import SimpleNamespace

import pytest
from realclimate_contracts import Envelope

from app.messaging.exceptions import (
    MessagingError,
    RemoteServiceError,
    RequestTimeoutError,
)
from app.messaging.reply_router import ReplyRouter
from app.messaging.tests.fixtures.fixtures_kafka import FakeMessage

RESPONSES = "responses"


class FakeError:
    """Represent a Kafka error returned by a fake message."""

    def __init__(self, message="broker failure", code=1):
        self.message = message
        self._code = code

    def str(self):
        return self.message

    def code(self):
        return self._code


class FakeReplyConsumer:
    """Block on a queue like ``poll`` does and record lifecycle calls."""

    def __init__(self, partitions=(0,), high=7, topic_known=True):
        self.config = None
        self.partitions = partitions
        self.high = high
        self.topic_known = topic_known
        self.records = Queue()
        self.assigned = None
        self.closed = False

    def list_topics(self, topic, timeout):
        topics = {}
        if self.topic_known:
            topics[topic] = SimpleNamespace(
                error=None, partitions={number: object() for number in self.partitions}
            )
        return SimpleNamespace(topics=topics)

    def get_watermark_offsets(self, topic_partition, timeout):
        return (0, self.high + topic_partition.partition)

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


class FakeBus:
    """Record published requests and optionally react to each one."""

    def __init__(self):
        self.client_configuration = {"bootstrap.servers": "broker:9093"}
        self.published = []
        self.on_publish = None

    def publish(self, topic, message, key=None):
        self.published.append((topic, message, key))
        if self.on_publish:
            self.on_publish(message)


def reply(correlation_id, payload=None, error=None):
    """Build a reply record as the consumer would return it."""
    envelope = Envelope.create(
        "response", payload, correlation_id=correlation_id, error=error
    )
    return FakeMessage(envelope.encode())


def wait_until(condition, timeout=5.0):
    """Poll until a condition holds, failing the test when it never does."""
    deadline = monotonic() + timeout
    while not condition():
        assert monotonic() < deadline, "condition was not met in time"
        sleep(0.01)


@pytest.fixture
def consumer():
    return FakeReplyConsumer()


@pytest.fixture
def bus():
    return FakeBus()


@pytest.fixture
def router(bus, consumer):
    def factory(config):
        consumer.config = config
        return consumer

    reply_router = ReplyRouter(
        bus, RESPONSES, consumer_factory=factory, poll_timeout=0.01
    )
    reply_router.start()
    yield reply_router
    reply_router.stop()


def test_start_assigns_every_partition_at_its_current_end(bus):
    consumer = FakeReplyConsumer(partitions=(0, 1, 2), high=10)
    reply_router = ReplyRouter(
        bus, RESPONSES, consumer_factory=lambda config: consumer, poll_timeout=0.01
    )

    reply_router.start()
    try:
        assert [(p.topic, p.partition, p.offset) for p in consumer.assigned] == [
            (RESPONSES, 0, 10),
            (RESPONSES, 1, 11),
            (RESPONSES, 2, 12),
        ]
    finally:
        reply_router.stop()


def test_start_uses_bus_settings_and_a_unique_group(router, consumer):
    assert consumer.config["bootstrap.servers"] == "broker:9093"
    assert consumer.config["group.id"].startswith("reply-router-")
    assert consumer.config["enable.auto.commit"] is False


def test_start_twice_keeps_the_running_listener(router, consumer):
    assigned = consumer.assigned

    router.start()

    assert consumer.assigned is assigned
    assert router.is_running


def test_start_fails_and_closes_consumer_when_topic_is_missing(bus):
    consumer = FakeReplyConsumer(topic_known=False)
    reply_router = ReplyRouter(
        bus, RESPONSES, consumer_factory=lambda config: consumer, poll_timeout=0.01
    )

    with pytest.raises(MessagingError, match="is not available"):
        reply_router.start()

    assert consumer.closed
    assert not reply_router.is_running


def test_request_returns_the_reply_with_its_correlation_id(router, bus, consumer):
    bus.on_publish = lambda message: consumer.records.put(
        reply(message.correlation_id, {"ok": True})
    )

    response = router.request(
        "requests", RESPONSES, "run", {"n": 1}, timeout=5, response_group="ignored"
    )

    topic, message, key = bus.published[0]
    assert response.payload == {"ok": True}
    assert topic == "requests"
    assert message.command == "run"
    assert message.payload == {"n": 1}
    assert message.reply_to == RESPONSES
    assert key == message.correlation_id == response.correlation_id


def test_request_ignores_replies_meant_for_others(router, bus, consumer):
    def answer(message):
        consumer.records.put(reply("someone-else", {"stale": True}))
        consumer.records.put(reply(message.correlation_id, {"ok": True}))

    bus.on_publish = answer

    response = router.request("requests", RESPONSES, "run", {}, timeout=5)

    assert response.payload == {"ok": True}


def test_parallel_requests_each_receive_their_own_reply(router, bus, consumer):
    bus.on_publish = lambda message: consumer.records.put(
        reply(message.correlation_id, message.payload)
    )

    def call(number):
        response = router.request(
            "requests", RESPONSES, "run", {"n": number}, timeout=5
        )
        return response.payload

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(call, range(30)))

    assert results == [{"n": number} for number in range(30)]


def test_request_raises_remote_error_with_redacted_text(router, bus, consumer):
    bus.on_publish = lambda message: consumer.records.put(
        reply(message.correlation_id, error="access=secret denied")
    )

    with pytest.raises(RemoteServiceError, match="access=<redacted>"):
        router.request("requests", RESPONSES, "run", {}, timeout=5)


def test_request_times_out_and_forgets_the_waiting_caller(router):
    with pytest.raises(RequestTimeoutError, match="Timed out waiting"):
        router.request("requests", RESPONSES, "run", {}, timeout=0.05)

    assert router._pending == {}


def test_request_rejects_a_different_reply_topic(router):
    with pytest.raises(ValueError, match="listens to responses"):
        router.request("requests", "other", "run", {})


def test_request_requires_a_running_router(bus, consumer):
    reply_router = ReplyRouter(
        bus,
        RESPONSES,
        consumer_factory=lambda config: consumer,
    )

    with pytest.raises(MessagingError, match="not running"):
        reply_router.request("requests", RESPONSES, "run", {})

    assert bus.published == []


def test_listener_skips_kafka_errors_and_undecodable_records(router, bus, consumer):
    def answer(message):
        consumer.records.put(FakeMessage(error=FakeError("end of partition", -191)))
        consumer.records.put(FakeMessage(error=FakeError("broker failure")))
        consumer.records.put(FakeMessage(b"not an envelope"))
        consumer.records.put(reply(message.correlation_id, {"ok": True}))

    bus.on_publish = answer

    response = router.request("requests", RESPONSES, "run", {}, timeout=5)

    assert response.payload == {"ok": True}


def test_late_reply_after_timeout_is_dropped(router, bus, consumer):
    with pytest.raises(RequestTimeoutError):
        router.request("requests", RESPONSES, "run", {}, timeout=0.05)
    late_id = bus.published[0][1].correlation_id

    consumer.records.put(reply(late_id, {"late": True}))
    bus.on_publish = lambda message: consumer.records.put(
        reply(message.correlation_id, {"ok": True})
    )

    response = router.request("requests", RESPONSES, "run", {}, timeout=5)

    assert response.payload == {"ok": True}


def test_stop_closes_consumer_and_fails_waiting_callers(router, bus, consumer):
    errors = []

    def call():
        try:
            router.request("requests", RESPONSES, "run", {}, timeout=30)
        except MessagingError as error:
            errors.append(error)

    caller = Thread(target=call)
    caller.start()
    wait_until(lambda: bus.published)

    router.stop()
    caller.join(5)

    messages = [str(error) for error in errors]
    assert messages == ["The reply router was stopped"]
    assert consumer.closed
    assert not router.is_running


def test_listener_failure_fails_waiting_callers_and_stops(router, bus, consumer):
    errors = []

    def call():
        try:
            router.request("requests", RESPONSES, "run", {}, timeout=30)
        except MessagingError as error:
            errors.append(error)

    caller = Thread(target=call)
    caller.start()
    wait_until(lambda: bus.published)

    consumer.records.put(RuntimeError("poll failed"))
    caller.join(5)
    wait_until(lambda: not router.is_running)

    messages = [str(error) for error in errors]
    assert messages == ["The reply router stopped unexpectedly"]
    assert consumer.closed
    with pytest.raises(MessagingError, match="not running"):
        router.request("requests", RESPONSES, "run", {}, timeout=1)
