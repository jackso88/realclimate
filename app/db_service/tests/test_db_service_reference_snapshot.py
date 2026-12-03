"""Tests for the reference snapshot commands of the database service."""

from realclimate_contracts import Envelope
from realclimate_contracts.db import (
    REFERENCE_SNAPSHOT_GET,
    REFERENCE_SNAPSHOT_SET,
    ReferenceSnapshotState,
)
from realclimate_contracts.topics import DB_RESPONSES
from sqlalchemy import select

from app.db_service import consumer, repository
from app.db_service.tables import AppState

DIGEST = "a" * 64
OTHER_DIGEST = "b" * 64


class FakeBus:
    def __init__(self):
        self.published = []

    def publish(self, topic, message, key=None):
        self.published.append((topic, message, key))


def run(session_factory, command, payload=None):
    bus = FakeBus()
    request = Envelope.create(
        command, payload, correlation_id="corr-1", reply_to=DB_RESPONSES
    )
    consumer.handle_request(request, bus, session_factory)
    (_, reply, _) = bus.published[0]
    return reply


def stored_digest(session_factory):
    reply = run(session_factory, REFERENCE_SNAPSHOT_GET)
    return ReferenceSnapshotState.model_validate(reply.payload).sha256


def test_no_digest_is_stored_in_a_fresh_database(session_factory):
    with session_factory.begin() as session:
        assert repository.get_reference_digest(session) is None


def test_a_stored_digest_is_read_back(session_factory):
    with session_factory.begin() as session:
        repository.set_reference_digest(session, DIGEST)

    with session_factory.begin() as session:
        assert repository.get_reference_digest(session) == DIGEST


def test_setting_the_digest_again_updates_the_same_row(session_factory):
    with session_factory.begin() as session:
        repository.set_reference_digest(session, DIGEST)
    with session_factory.begin() as session:
        repository.set_reference_digest(session, OTHER_DIGEST)

    with session_factory() as session:
        rows = list(session.scalars(select(AppState)))
    assert [(row.key, row.value) for row in rows] == [
        (repository.REFERENCE_DIGEST_KEY, OTHER_DIGEST)
    ]


def test_the_digest_does_not_touch_the_legacy_import_flag(session_factory):
    with session_factory.begin() as session:
        repository.import_legacy_absent_articles(session, ["NC-1"])
        repository.set_reference_digest(session, DIGEST)

    with session_factory.begin() as session:
        assert repository.is_legacy_import_done(session) is True
        assert repository.get_reference_digest(session) == DIGEST


def test_the_command_reports_no_digest_before_one_is_stored(session_factory):
    reply = run(session_factory, REFERENCE_SNAPSHOT_GET)

    assert reply.error is None
    assert ReferenceSnapshotState.model_validate(reply.payload).sha256 is None


def test_the_set_command_stores_the_digest(session_factory):
    reply = run(session_factory, REFERENCE_SNAPSHOT_SET, {"sha256": DIGEST})

    assert reply.error is None
    assert stored_digest(session_factory) == DIGEST


def test_a_new_digest_replaces_the_old_one(session_factory):
    run(session_factory, REFERENCE_SNAPSHOT_SET, {"sha256": DIGEST})
    run(session_factory, REFERENCE_SNAPSHOT_SET, {"sha256": OTHER_DIGEST})

    assert stored_digest(session_factory) == OTHER_DIGEST


def test_a_malformed_digest_is_rejected_and_nothing_is_stored(session_factory):
    run(session_factory, REFERENCE_SNAPSHOT_SET, {"sha256": DIGEST})
    reply = run(session_factory, REFERENCE_SNAPSHOT_SET, {"sha256": "digest"})

    assert "Invalid reference_snapshot.set payload" in reply.error
    assert stored_digest(session_factory) == DIGEST
