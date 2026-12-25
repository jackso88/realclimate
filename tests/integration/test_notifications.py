"""Routing and retries of the Telegram bot and the email service."""

import uuid

import pytest
from realclimate_contracts import Envelope, topics

from tests.integration.kafka_support import (
    ensure_topics,
    skip_to_end,
    wait_until_consumed,
)
from tests.integration.smtp_fake import PASSWORD, RECIPIENTS, SENDER

BOT_GROUP = "telegram-notifications"
EMAIL_GROUP = "email-notifications"


@pytest.fixture
def notify(bus):
    """Publish a notification and return its correlation ID."""
    ensure_topics(topics.CORE_NOTIFICATIONS)
    skip_to_end(BOT_GROUP, topics.CORE_NOTIFICATIONS)
    skip_to_end(EMAIL_GROUP, topics.CORE_NOTIFICATIONS)

    def publish(command: str, payload: dict) -> str:
        run = f"it-{uuid.uuid4().hex}"
        event = Envelope.create(command, payload, correlation_id=run)
        # One key: one partition, so the services read in publishing order.
        bus.publish(topics.CORE_NOTIFICATIONS, event, key="it")
        return run

    return publish


@pytest.fixture
def bot(notify, start_service, start_telegram_limiter, telegram):
    start_telegram_limiter()
    service = start_service(
        "app.notifications.bot.consumer",
        telegram.env,
        telegram.command("app.notifications.bot.consumer"),
    )
    service.wait_for("Kafka consumer subscribed")
    return service


@pytest.fixture
def email(notify, start_service, smtp):
    service = start_service("app.notifications.email.consumer", smtp.env)
    service.wait_for("Kafka consumer subscribed")
    return service


def _consumed(group: str) -> None:
    wait_until_consumed(group, topics.CORE_NOTIFICATIONS)


def test_each_notification_reaches_the_right_channel(
    bot, email, notify, telegram, smtp
):
    failure = notify(
        "failure",
        {"service": "uploader", "error_type": "ValueError", "error": "bad row"},
    )
    changes = ["A-1: price 10 -> 12", "B-2: quantity 3 -> 0"]
    report = notify("detailed_changes", {"changes": changes})
    notify("detailed_changes", {"changes": []})
    notify("something_else", {"changes": ["must not be sent"]})

    _consumed(BOT_GROUP)
    _consumed(EMAIL_GROUP)

    assert telegram.messages == [
        f"Ошибка сервиса uploader (ValueError): bad row [correlation_id={failure}]",
        "Изменения каталога:\n" + "\n".join(changes),
    ]
    [(message, recipients)] = smtp.emails
    assert recipients == RECIPIENTS
    assert message["From"] == SENDER
    assert message["Subject"] == "Catalogue changes detected: 2"
    assert message["X-Correlation-ID"] == report
    body = message.get_content()
    assert body.splitlines() == ["Catalogue changes (2):", "", *changes]
    assert report not in body and report not in message["Subject"]


@pytest.mark.parametrize(
    "failures",
    [
        ["temporary_data", "temporary_data"],
        ["bad_credentials"],
        ["dropped"],
    ],
)
def test_email_is_retried_after_a_temporary_failure(email, notify, smtp, failures):
    smtp.fail(*failures)
    first = notify("detailed_changes", {"changes": ["first"]})
    second = notify("detailed_changes", {"changes": ["second"]})

    _consumed(EMAIL_GROUP)

    assert [m["X-Correlation-ID"] for m, _ in smtp.emails] == [first, second]
    assert smtp.connections == len(failures) + 2
    assert "Retrying Kafka record" in email.output()
    assert PASSWORD not in email.output()


@pytest.mark.parametrize("failure", ["permanent_data", "refused_recipient"])
def test_a_permanently_refused_email_does_not_block_the_next(
    email, notify, smtp, failure
):
    # A refused recipient is answered for every RCPT of the connection.
    smtp.fail(failure)
    notify("detailed_changes", {"changes": ["refused"]})
    accepted = notify("detailed_changes", {"changes": ["accepted"]})

    _consumed(EMAIL_GROUP)

    assert [m["X-Correlation-ID"] for m, _ in smtp.emails] == [accepted]
    assert smtp.connections == 2
    assert "Retrying Kafka record" not in email.output()


def test_telegram_server_error_is_retried(bot, notify, telegram):
    telegram.fail(503, 502)
    notify("detailed_changes", {"changes": ["A-1"]})

    _consumed(BOT_GROUP)

    assert len(telegram.messages) == 1
    assert len(telegram.attempts) == 3


@pytest.mark.parametrize("status", [429, 503])
def test_a_notification_survives_a_telegram_outage(bot, notify, telegram, status):
    # More errors than the transport retries of one delivery attempt.
    telegram.fail(*[status] * 5)
    notify("detailed_changes", {"changes": ["A-1"]})

    _consumed(BOT_GROUP)

    assert telegram.messages == ["Изменения каталога:\nA-1"]
    assert "Retrying Kafka record" in bot.output()


def test_a_retried_report_does_not_repeat_delivered_parts(bot, notify, telegram):
    changes = [letter * 3000 for letter in "abc"]
    # The first part is accepted, the second one fails once.
    telegram.fail(200, 429)
    notify("detailed_changes", {"changes": changes})

    _consumed(BOT_GROUP)

    assert [text.split("\n", 1)[0] for text in telegram.messages] == [
        "[1/3]",
        "[2/3]",
        "[3/3]",
    ]
    assert len(telegram.attempts) == 4


def test_a_rejected_notification_does_not_block_the_next(bot, notify, telegram):
    telegram.fail(400)
    notify("detailed_changes", {"changes": ["rejected"]})
    notify("detailed_changes", {"changes": ["accepted"]})

    _consumed(BOT_GROUP)

    assert telegram.messages == ["Изменения каталога:\naccepted"]
    assert len(telegram.attempts) == 2
    assert "Retrying Kafka record" not in bot.output()
