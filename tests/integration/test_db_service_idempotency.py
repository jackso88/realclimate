"""Redelivered, repeated and late messages of the database service."""

import pytest
from realclimate_contracts import Envelope
from realclimate_contracts.db import (
    ABSENT_ARTICLES_REPLACE,
    CATALOG_INGEST,
    REFERENCE_SNAPSHOT_SET,
)
from realclimate_contracts.topics import DB_REQUESTS, DB_RESPONSES

from app.messaging.exceptions import RetryableMessageError
from tests.integration.db_support import (
    chunk,
    events,
    everything,
    moment,
    product,
    products,
)
from tests.integration.kafka_support import (
    end_offsets,
    records_since,
    rewind,
    wait_until_consumed,
)

GROUP = "db-service"


def write_commands() -> list[Envelope]:
    """One message of every command that changes the database, in order."""
    first = chunk("run-1", moment(3, 2), product("A-1", "100", "10"))
    second = chunk("run-2", moment(3, 3), product("A-1", "90", "7"))
    commands = [
        (ABSENT_ARTICLES_REPLACE, {"articles": ["X-1", "X-2"]}),
        (REFERENCE_SNAPSHOT_SET, {"sha256": "c" * 64}),
        (CATALOG_INGEST, first.model_dump(mode="json")),
        (CATALOG_INGEST, second.model_dump(mode="json")),
    ]
    return [
        Envelope.create(
            command,
            payload,
            correlation_id=f"it-{number}",
            reply_to=DB_RESPONSES,
        )
        for number, (command, payload) in enumerate(commands)
    ]


def publish(bus, messages: list[Envelope]) -> None:
    for message in messages:
        bus.publish(DB_REQUESTS, message, key=message.correlation_id)
    wait_until_consumed(GROUP, DB_REQUESTS)


def test_a_repeated_message_changes_nothing(make_database, start_db_service, bus):
    url = make_database(migrated=True)
    start_db_service(url)
    messages = write_commands()
    publish(bus, messages)
    before = everything(url)
    replies = end_offsets(DB_RESPONSES)

    publish(bus, messages)

    assert everything(url) == before
    assert [e["run_id"] for e in events(url)] == ["run-1", "run-2"]
    repeated = records_since(DB_RESPONSES, replies)
    assert [reply.error for reply in repeated] == [None] * len(messages)


def test_uncommitted_messages_are_harmless_after_a_restart(
    make_database, start_db_service, bus
):
    """The worker stops after its transaction but before the offset commit."""
    url = make_database(migrated=True)
    service = start_db_service(url)
    start = end_offsets(DB_REQUESTS)
    publish(bus, write_commands())
    before = everything(url)
    assert service.terminate() == 0, service.output()
    replies = end_offsets(DB_RESPONSES)
    rewind(GROUP, DB_REQUESTS, start)

    start_db_service(url)
    wait_until_consumed(GROUP, DB_REQUESTS)

    assert everything(url) == before
    repeated = records_since(DB_RESPONSES, replies)
    assert [reply.error for reply in repeated] == [None] * 4


def test_a_late_snapshot_does_not_roll_back_price_and_stock(
    make_database, start_db_service, db_client
):
    url = make_database(migrated=True)
    start_db_service(url)
    db_client.ingest_catalog_chunk(
        chunk("new", moment(3, 5), product("A-1", "90", "7"))
    )

    db_client.ingest_catalog_chunk(
        chunk("old", moment(3, 2), product("A-1", "100", "10"))
    )

    stored = products(url)["A-1"]
    assert (stored["price"], stored["amount"]) == (90, 7)
    assert stored["last_seen_at"] == moment(3, 5)
    assert [e["run_id"] for e in events(url)] == ["new"]


@pytest.mark.xfail(
    strict=True,
    reason="known bug: a late snapshot still overwrites name, brand and category",
)
def test_a_late_snapshot_does_not_roll_back_the_description(
    make_database, start_db_service, db_client
):
    url = make_database(migrated=True)
    start_db_service(url)
    db_client.ingest_catalog_chunk(
        chunk("new", moment(3, 5), product("A-1", name="New name"))
    )

    db_client.ingest_catalog_chunk(
        chunk("old", moment(3, 2), product("A-1", name="Old name"))
    )

    assert products(url)["A-1"]["name"] == "New name"


@pytest.mark.xfail(
    strict=True,
    raises=RetryableMessageError,
    reason="known bug: data PostgreSQL rejects is reported as an outage",
)
def test_data_that_postgres_rejects_is_not_retried_forever(
    make_database, start_db_service, db_client
):
    url = make_database(migrated=True)
    start_db_service(url)

    # PostgreSQL text cannot hold a NUL character, however often it is sent.
    db_client.ingest_catalog_chunk(
        chunk("run-1", moment(3, 2), product("A-1", name="bad\x00name"))
    )
