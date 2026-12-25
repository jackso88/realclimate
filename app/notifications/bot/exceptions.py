"""Exceptions raised by the notification service."""

from app.messaging.exceptions import RetryableMessageError


class TelegramDeliveryError(RuntimeError):
    """Raised when Telegram does not accept a notification.

    The message never contains the bot token: request errors from ``requests``
    embed the full API URL (``.../bot<TOKEN>/sendMessage``), so it is redacted
    before the exception is created.
    """


class TelegramTemporaryError(TelegramDeliveryError, RetryableMessageError):
    """Raised when delivery failed for a reason that may go away on its own.

    Examples are a network failure, a time-out, a 429 or a 5xx answer. The
    Kafka consumer keeps the record uncommitted and retries it later.
    """
