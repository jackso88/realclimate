"""Tests for the database service client."""

import pytest
from pydantic import ValidationError
from realclimate_contracts import Envelope
from realclimate_contracts.db import (
    ABSENT_ARTICLES_GET,
    ABSENT_ARTICLES_IMPORT_LEGACY,
    ABSENT_ARTICLES_REPLACE,
    REFERENCE_SNAPSHOT_GET,
    REFERENCE_SNAPSHOT_SET,
)
from realclimate_contracts.topics import DB_REQUESTS, DB_RESPONSES

from app.messaging.db_client import DATABASE_UNAVAILABLE, DbClient
from app.messaging.exceptions import (
    RemoteServiceError,
    RequestTimeoutError,
    RetryableMessageError,
)

DIGEST = "a" * 64


class FakeBus:
    """Record request/reply exchanges and answer them from canned data."""

    def __init__(self, payload=None, error=None):
        self.payload = payload or {}
        self.error = error
        self.requests = []

    def request(
        self,
        request_topic,
        response_topic,
        command,
        payload,
        *,
        timeout,
        response_group,
    ):
        self.requests.append(
            {
                "request_topic": request_topic,
                "response_topic": response_topic,
                "command": command,
                "payload": payload,
                "timeout": timeout,
                "response_group": response_group,
            }
        )
        if self.error is not None:
            raise self.error
        return Envelope.create("response", self.payload)


def make_client(bus, **kwargs):
    return DbClient(bus, response_group="test-group", **kwargs)


def test_commands_use_the_database_topics_group_and_timeout():
    bus = FakeBus({"articles": [], "legacy_import_done": True})

    make_client(bus, timeout=12.5).get_absent_articles()

    (request,) = bus.requests
    assert request["request_topic"] == DB_REQUESTS
    assert request["response_topic"] == DB_RESPONSES
    assert request["command"] == ABSENT_ARTICLES_GET
    assert request["payload"] == {}
    assert request["response_group"] == "test-group"
    assert request["timeout"] == 12.5


def test_the_state_of_absent_articles_is_parsed():
    bus = FakeBus({"articles": ["NC-1", "NC-2"], "legacy_import_done": False})

    state = make_client(bus).get_absent_articles()

    assert state.articles == ["NC-1", "NC-2"]
    assert state.legacy_import_done is False


def test_replacing_absent_articles_sends_a_normalized_set():
    bus = FakeBus()

    make_client(bus).replace_absent_articles({"NC-2", "NC-1"})

    (request,) = bus.requests
    assert request["command"] == ABSENT_ARTICLES_REPLACE
    assert request["payload"] == {"articles": ["NC-1", "NC-2"]}


def test_the_legacy_import_sends_the_old_state():
    bus = FakeBus()

    make_client(bus).import_legacy_absent_articles(["NC-9"])

    (request,) = bus.requests
    assert request["command"] == ABSENT_ARTICLES_IMPORT_LEGACY
    assert request["payload"] == {"articles": ["NC-9"]}


def test_the_reference_digest_is_read_from_the_answer():
    bus = FakeBus({"sha256": DIGEST})

    assert make_client(bus).get_reference_digest() == DIGEST
    assert bus.requests[0]["command"] == REFERENCE_SNAPSHOT_GET


def test_a_missing_reference_digest_is_none():
    assert make_client(FakeBus({"sha256": None})).get_reference_digest() is None
    assert make_client(FakeBus({})).get_reference_digest() is None


def test_setting_the_reference_digest_sends_it():
    bus = FakeBus()

    make_client(bus).set_reference_digest(DIGEST)

    (request,) = bus.requests
    assert request["command"] == REFERENCE_SNAPSHOT_SET
    assert request["payload"] == {"sha256": DIGEST}


def test_an_invalid_digest_is_rejected_before_anything_is_sent():
    bus = FakeBus()

    with pytest.raises(ValidationError):
        make_client(bus).set_reference_digest("digest")

    assert bus.requests == []


def test_a_timeout_is_retryable():
    bus = FakeBus(error=RequestTimeoutError("no answer"))

    with pytest.raises(RetryableMessageError, match="did not answer"):
        make_client(bus).get_absent_articles()


def test_a_database_outage_reported_by_the_service_is_retryable():
    error = RemoteServiceError(f"{DATABASE_UNAVAILABLE}: database command failed")
    bus = FakeBus(error=error)

    with pytest.raises(RetryableMessageError, match="could not run"):
        make_client(bus).replace_absent_articles([])


def test_other_errors_from_the_service_are_not_retried():
    bus = FakeBus(error=RemoteServiceError("Invalid payload"))

    with pytest.raises(RemoteServiceError, match="Invalid payload"):
        make_client(bus).get_reference_digest()


def test_a_malformed_answer_is_rejected():
    bus = FakeBus({"articles": "not a list"})

    with pytest.raises(ValidationError):
        make_client(bus).get_absent_articles()
