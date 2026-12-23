"""The analytics worker and the database worker, connected by real topics."""

import csv
import io

import pytest
from realclimate_contracts import Envelope
from realclimate_contracts.topics import CORE_NOTIFICATIONS, CORE_PROCESS_RESULTS

from app.messaging.payloads import encode_bytes
from tests.integration.db_support import events, products
from tests.integration.kafka_support import (
    end_offsets,
    records_since,
    wait_until_consumed,
)
from tests.integration.support import migrate

GROUP = "analytics-service"
HEADER = (
    "article : Артикул",
    "name : Название",
    "vendor : Производитель",
    "folder : Раздел",
    "price : Цена",
    "amount : Количество",
    "hidden : Скрыт",
)


def catalogue(*rows: tuple) -> bytes:
    """Build a processed CSV in the CMS import format."""
    text = io.StringIO(newline="")
    writer = csv.writer(text, delimiter=";")
    writer.writerow(HEADER)
    writer.writerows(rows)
    return text.getvalue().encode("utf-8-sig")


def result(run_id: str, content: bytes | None) -> Envelope:
    """Build the event the core publishes after a run."""
    payload = {}
    if content is not None:
        payload["processed_csv_gzip_base64"] = encode_bytes(content)
    return Envelope.create("catalogue_processed", payload, correlation_id=run_id)


def publish(bus, *messages: Envelope) -> None:
    """Publish results one at a time, so partitions cannot reorder them."""
    for message in messages:
        bus.publish(CORE_PROCESS_RESULTS, message, key=message.correlation_id)
        wait_until_consumed(GROUP, CORE_PROCESS_RESULTS)


@pytest.fixture
def start_analytics(pipeline_topics, start_service):
    def factory():
        service = start_service("app.analytics.consumer")
        service.wait_for("Kafka consumer subscribed")
        return service

    return factory


@pytest.fixture
def database(make_database, start_db_service, start_analytics) -> str:
    """A migrated database with both workers running."""
    url = make_database(migrated=True)
    start_db_service(url)
    start_analytics()
    return url


FIRST = catalogue(
    ("A-1", "Кондиционер", "Daikin", "Split", "100,50", "10", "0"),
    ("B-2", "Multi", "Midea", "Multi", "200", "5", "1"),
)
SECOND = catalogue(
    ("A-1", "Кондиционер", "Daikin", "Split", "100,50", "6", "0"),
    ("B-2", "Multi", "Midea", "Multi", "200", "5", "1"),
)


def test_snapshots_become_the_catalogue_history(database, bus):
    publish(bus, result("run-1", FIRST), result("run-2", SECOND))

    assert [(e["run_id"], e["article"]) for e in events(database)] == [
        ("run-1", "A-1"),
        ("run-1", "B-2"),
        ("run-2", "A-1"),
    ]
    stored = products(database)
    assert str(stored["A-1"]["price"]) == "100.50"
    assert stored["A-1"]["amount"] == 6
    assert stored["A-1"]["name"] == "Кондиционер"
    assert stored["B-2"]["hidden"] is True


def test_redelivered_results_and_unchanged_runs_add_nothing(database, bus):
    first, second = result("run-1", FIRST), result("run-2", SECOND)
    publish(bus, first, second)
    before = events(database), products(database)

    publish(
        bus,
        first,
        second,
        result("run-3", None),
        Envelope.create("something_else", {}, correlation_id="run-4"),
    )

    assert (events(database), products(database)) == before


def test_a_large_snapshot_arrives_in_several_chunks(database, bus):
    rows = [(f"NC-{n:04d}", "Item", "", "", "1", "1", "0") for n in range(1200)]

    publish(bus, result("big-run", catalogue(*rows)))

    assert len(products(database)) == 1200
    assert len(events(database)) == 1200


def test_an_unreadable_catalogue_is_reported_and_skipped(database, bus):
    notifications = end_offsets(CORE_NOTIFICATIONS)

    publish(bus, result("broken", b"name;price\nx;1\n"), result("run-1", FIRST))

    (failure,) = records_since(CORE_NOTIFICATIONS, notifications)
    assert failure.command == "failure"
    assert failure.correlation_id == "broken"
    assert failure.payload["service"] == "analytics"
    assert set(products(database)) == {"A-1", "B-2"}


def test_a_result_is_retried_until_the_database_recovers(
    make_database, start_db_service, start_analytics, bus
):
    url = make_database()  # no tables yet: every command fails
    start_db_service(url)
    analytics = start_analytics()
    message = result("run-1", FIRST)
    bus.publish(CORE_PROCESS_RESULTS, message, key=message.correlation_id)
    analytics.wait_for("run run-1 will be retried")

    migrate(url)
    wait_until_consumed(GROUP, CORE_PROCESS_RESULTS)

    assert set(products(url)) == {"A-1", "B-2"}
