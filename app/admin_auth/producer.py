"""Kafka client helper for requesting CMS sessions from admin_auth."""

import logging
from collections.abc import Callable
from typing import Any

import requests

from app.admin_auth.models import SessionSnapshot
from app.messaging.exceptions import RemoteServiceError, RetryableMessageError
from app.messaging.kafka import KafkaBus
from realclimate_contracts.topics import ADMIN_AUTH_REQUESTS

logger = logging.getLogger(__name__)
# Marks an error reply for a failure that is likely to clear by itself.
TRANSIENT_ERROR_PREFIX = "Transient CMS failure: "


def request_session(
    bus: KafkaBus,
    response_topic: str,
    response_group: str,
    timeout: float = 60,
    refresh: bool = False,
):
    """Request an authenticated session snapshot over Kafka.

    Args:
        bus: Kafka bus used to send the request and receive its response.
        response_topic: Topic subscribed to for this request's reply.
        response_group: Consumer group used to receive the reply.
        timeout: Maximum number of seconds to wait for the auth service.
        refresh: Log in again instead of using the cached session.

    Returns:
        A local ``requests.Session`` restored from the returned cookies and
        headers.

    Raises:
        RemoteServiceError: If the auth service reports a failure.
        RetryableMessageError: If the reported failure is temporary.
        RequestTimeoutError: If no matching response arrives in time.
    """
    try:
        response = bus.request(
            ADMIN_AUTH_REQUESTS,
            response_topic,
            "create_session",
            {"refresh": True} if refresh else {},
            timeout=timeout,
            response_group=response_group,
        )
    except RemoteServiceError as error:
        if str(error).startswith(TRANSIENT_ERROR_PREFIX):
            raise RetryableMessageError(str(error)) from error
        raise
    return SessionSnapshot.from_payload(response.payload).create_session()


def open_checked_session(
    connect: Callable[..., requests.Session],
    check: Callable[[requests.Session], Any],
    bad_answer: type[Exception],
) -> tuple[requests.Session, Any]:
    """Get a session the CMS still accepts, logging in again if it does not.

    Args:
        connect: Returns a ready session; with ``refresh=True`` the auth
            service has to log in again instead of using its cache.
        check: A read-only CMS request made with the session.
        bad_answer: Error ``check`` raises when the CMS answers with something
            else than expected, such as a login page.

    Returns:
        The session and the result of ``check``.

    Raises:
        requests.RequestException: If the check fails for another reason.
        RemoteServiceError: If the auth service reports a failure.
        RetryableMessageError: If the reported failure is temporary.
    """
    session = connect()
    try:
        return session, check(session)
    except requests.HTTPError as error:
        if error.response is None or error.response.status_code not in {401, 403}:
            raise
    except bad_answer:
        pass
    logger.warning("The CMS did not accept the cached session; logging in again")
    session = connect(refresh=True)
    return session, check(session)
