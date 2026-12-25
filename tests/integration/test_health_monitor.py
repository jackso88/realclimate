"""Missing heartbeats, stuck workers and the delivery of health alerts."""

import uuid
from threading import Event, Thread

import pytest
from realclimate_contracts import Envelope, topics

from app.messaging.health import publish_heartbeat
from tests.integration.kafka_support import ensure_topics, skip_to_end
from tests.integration.support import wait_until


class Beater:
    """Publish heartbeats of pretended workers, like their reporter threads do.

    Args:
        bus: Kafka bus of the test.
    """

    def __init__(self, bus) -> None:
        self.bus = bus
        self.busy: dict[str, float] = {}
        self._stop = Event()
        self._thread = Thread(target=self._run, daemon=True)
        self._thread.start()

    def _run(self) -> None:
        while not self._stop.wait(0.5):
            for service, seconds in list(self.busy.items()):
                publish_heartbeat(self.bus, service, seconds)

    def stop(self) -> None:
        self._stop.set()
        self._thread.join(15)


@pytest.fixture
def beater(bus):
    worker = Beater(bus)
    yield worker
    worker.stop()


@pytest.fixture
def start_monitor(start_service, start_telegram_limiter, telegram):
    """Start the real health monitor with short thresholds."""

    def factory(services: list[str], **env: str):
        start_telegram_limiter()
        skip_to_end("health-monitor", topics.HEALTH_HEARTBEATS)
        monitor = start_service(
            "app.health_monitor.main",
            {
                **telegram.env,
                "HEALTH_MONITORED_SERVICES": ",".join(services),
                "HEALTH_HEARTBEAT_TIMEOUT_SECONDS": "5",
                "HEALTH_STARTUP_GRACE_SECONDS": "8",
                "HEALTH_CHECK_INTERVAL_SECONDS": "1",
                **env,
            },
            telegram.command("app.health_monitor.main"),
        )
        monitor.wait_for("Health monitor started")
        return monitor

    return factory


def _names(*roles: str) -> list[str]:
    suffix = uuid.uuid4().hex[:6]
    return [f"{role}-{suffix}" for role in roles]


def _alerts(telegram, count: int, timeout: float = 60) -> list[str]:
    wait_until(
        lambda: len(telegram.messages) >= count,
        timeout,
        f"Expected {count} alerts, got {telegram.messages}",
    )
    return telegram.messages


def test_a_silent_service_is_reported_and_so_is_its_recovery(
    start_monitor, telegram, beater
):
    healthy, silent = _names("healthy", "silent")
    beater.busy[healthy] = 0
    start_monitor([healthy, silent])

    assert f"«{silent}» недоступен" in _alerts(telegram, 1)[0]

    beater.busy[silent] = 0
    assert f"«{silent}» восстановил связь" in _alerts(telegram, 2)[1]

    del beater.busy[silent]
    assert f"«{silent}» недоступен" in _alerts(telegram, 3)[2]
    assert not any(healthy in text for text in telegram.messages)


def test_a_stuck_service_is_reported_until_it_finishes(start_monitor, telegram, beater):
    strict, patient = _names("strict", "patient")
    beater.busy.update({strict: 0, patient: 0})
    start_monitor([strict, patient], HEALTH_MAX_BUSY_OVERRIDES=f"{strict}=10")

    beater.busy.update({strict: 600, patient: 600})
    stuck = _alerts(telegram, 1)[0]
    assert f"«{strict}»" in stuck and "возможно, завис" in stuck

    beater.busy[strict] = 0
    assert f"«{strict}» завершил обработку" in _alerts(telegram, 2)[1]
    # The other service is within the default limit.
    assert not any(patient in text for text in telegram.messages)


def test_an_alert_is_repeated_until_telegram_accepts_it(start_monitor, telegram):
    [silent] = _names("silent")
    telegram.fail(400, 400)
    monitor = start_monitor([silent])

    [alert] = _alerts(telegram, 1)

    assert telegram.attempts == [alert] * 3
    assert "Could not send Telegram health alert" in monitor.output()


def test_a_hanging_email_service_is_reported_as_stuck(
    start_monitor, start_service, telegram, smtp, bus
):
    # The reporter beats every 30 s, so this test takes about a minute.
    ensure_topics(topics.CORE_NOTIFICATIONS)
    start_monitor(
        ["notifications_email"],
        HEALTH_HEARTBEAT_TIMEOUT_SECONDS="90",
        HEALTH_STARTUP_GRACE_SECONDS="90",
        HEALTH_MAX_BUSY_SECONDS="5",
    )
    skip_to_end("email-notifications", topics.CORE_NOTIFICATIONS)
    smtp.released.clear()
    email = start_service("app.notifications.email.consumer", smtp.env)
    email.wait_for("Kafka consumer subscribed")
    bus.publish(
        topics.CORE_NOTIFICATIONS,
        Envelope.create("detailed_changes", {"changes": ["A-1: price"]}),
    )
    assert smtp.receiving.wait(30), email.output()

    assert "возможно, завис" in _alerts(telegram, 1, 75)[0]

    smtp.released.set()
    assert "завершил обработку" in _alerts(telegram, 2, 75)[1]
    assert len(smtp.emails) == 1
