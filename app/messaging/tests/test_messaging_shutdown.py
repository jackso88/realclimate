"""SIGTERM stops service loops without cutting a message short."""

import signal
import time
from threading import Thread

from realclimate_contracts import Envelope

from app.messaging import kafka
from app.messaging.exceptions import RetryableMessageError
from app.messaging.shutdown import GracefulShutdown

from app.messaging.tests.fixtures.fixtures_kafka import FakeMessage
from app.messaging.tests.test_messaging_kafka_workers import ScriptedConsumer


def send_sigterm():
    signal.raise_signal(signal.SIGTERM)


def test_the_previous_handler_is_restored():
    previous = signal.getsignal(signal.SIGTERM)

    with GracefulShutdown() as shutdown:
        assert signal.getsignal(signal.SIGTERM) != previous
        send_sigterm()

    assert shutdown.requested
    assert signal.getsignal(signal.SIGTERM) == previous


def test_an_interruptible_wait_is_aborted_and_later_ones_are_skipped():
    with GracefulShutdown() as shutdown:
        started = time.monotonic()
        shutdown.run_interruptible(lambda: (send_sigterm(), time.sleep(30)))
        shutdown.run_interruptible(lambda: time.sleep(30))

    assert time.monotonic() - started < 5


def test_no_handler_is_installed_outside_the_main_thread():
    previous = signal.getsignal(signal.SIGTERM)
    seen = []

    def work():
        with GracefulShutdown():
            seen.append(signal.getsignal(signal.SIGTERM))

    thread = Thread(target=work)
    thread.start()
    thread.join()

    assert seen == [previous]


def test_the_record_in_progress_is_committed_before_the_consumer_stops(fake_kafka):
    message = FakeMessage(Envelope.create("change").encode())
    consumer = fake_kafka.consumer = ScriptedConsumer(
        [message, message], fake_kafka.events
    )
    finished = []

    def handler(envelope, _bus):
        send_sigterm()
        finished.append(envelope)

    kafka.run_consumer("kafka:9092", "jobs", "group", handler)

    assert len(finished) == 1
    assert len(consumer.commits) == 1
    assert consumer.closed


def test_a_record_polled_after_sigterm_is_left_uncommitted(fake_kafka):
    def poll_during_shutdown():
        send_sigterm()
        return FakeMessage(Envelope.create("change").encode())

    consumer = fake_kafka.consumer = ScriptedConsumer(
        [poll_during_shutdown], fake_kafka.events
    )
    handled = []

    kafka.run_consumer("kafka:9092", "jobs", "group", lambda *a: handled.append(a))

    assert handled == []
    assert consumer.commits == []
    assert consumer.closed


def test_sigterm_cuts_the_retry_backoff_short(monkeypatch, fake_kafka):
    message = FakeMessage(Envelope.create("change").encode())
    consumer = fake_kafka.consumer = ScriptedConsumer([message], fake_kafka.events)
    monkeypatch.setattr(kafka, "sleep", lambda _seconds: send_sigterm())

    def handler(_envelope, _bus):
        raise RetryableMessageError("later")

    kafka.run_consumer("kafka:9092", "jobs", "group", handler)

    assert consumer.commits == []
    assert consumer.closed
