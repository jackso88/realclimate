"""Which Telegram failures are retried and where a retry resumes."""

from unittest.mock import Mock

import pytest
import requests
from realclimate_contracts import Envelope

from app.messaging.exceptions import RetryableMessageError
from app.notifications.bot import consumer, telegram
from app.notifications.bot.exceptions import (
    TelegramDeliveryError,
    TelegramTemporaryError,
)


def http_error(status: int) -> requests.HTTPError:
    return requests.HTTPError(f"{status} Error", response=Mock(status_code=status))


@pytest.mark.parametrize(
    "failure",
    [
        requests.ConnectionError("down"),
        requests.Timeout("slow"),
        http_error(429),
        http_error(503),
    ],
)
def test_temporary_failures_are_retryable(post, failure):
    post.side_effect = failure

    with pytest.raises(TelegramTemporaryError) as error:
        telegram.send_telegram_message("hello")

    assert isinstance(error.value, RetryableMessageError)


@pytest.mark.parametrize("status", [400, 401, 403, 404])
def test_rejections_are_not_retryable(post, status):
    post.side_effect = http_error(status)

    with pytest.raises(TelegramDeliveryError) as error:
        telegram.send_telegram_message("hello")

    assert not isinstance(error.value, RetryableMessageError)


def test_a_retry_starts_at_the_part_that_failed(post, pauses):
    message = Envelope.create("detailed_changes", {"changes": ["x" * 3000] * 3})
    accepted = post.response
    post.side_effect = [accepted, http_error(429), http_error(503), accepted, accepted]

    for _ in range(2):
        with pytest.raises(RetryableMessageError):
            consumer.handle_notification(message, None)
    consumer.handle_notification(message, None)

    labels = [c.kwargs["json"]["text"].split("\n")[0] for c in post.call_args_list]
    assert labels == ["[1/3]", "[2/3]", "[2/3]", "[2/3]", "[3/3]"]
    assert message.message_id not in consumer._delivered_parts
