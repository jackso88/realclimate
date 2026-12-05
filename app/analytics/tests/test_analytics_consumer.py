"""Tests for the analytics worker's handling of the core's results."""

import codecs
import csv
import io
from unittest.mock import Mock

import pytest
from realclimate_contracts import Envelope
from realclimate_contracts.topics import CORE_PROCESS_RESULTS

from app.analytics import consumer
from app.analytics.models import AnalyticsSettings
from app.analytics.snapshot import CHUNK_SIZE
from app.messaging.exceptions import RetryableMessageError
from app.messaging.payloads import encode_bytes

HEADER = ["name : Название", "article : Артикул", "price : Цена"]


class FakeBus:
    def __init__(self):
        self.published = []

    def publish(self, topic, message, key=None):
        self.published.append((topic, message, key))


class FakeDbClient:
    """Record the chunks that would be sent to the database service."""

    def __init__(self, error=None):
        self.chunks = []
        self.error = error

    def ingest_catalog_chunk(self, chunk):
        if self.error is not None:
            raise self.error
        self.chunks.append(chunk)


def csv_bytes(articles, header=HEADER):
    buffer = io.StringIO()
    writer = csv.writer(buffer, delimiter=";", lineterminator="\n")
    writer.writerow(header)
    for article in articles:
        writer.writerow([f"Name {article}", article, "10.00"])
    return codecs.BOM_UTF8 + buffer.getvalue().encode("utf-8")


def results(content=None, command="catalogue_processed", correlation_id="run-7"):
    payload = {"reference_sha256": "x", "detailed_changes": [], "changes_count": 0}
    if content is not None:
        payload["processed_csv_gzip_base64"] = encode_bytes(content)
    return Envelope.create(command, payload, correlation_id=correlation_id)


def test_the_processed_catalogue_is_recorded_as_a_snapshot():
    db = FakeDbClient()
    message = results(csv_bytes(["NC-1", "NC-2"]))

    consumer.handle_results(message, FakeBus(), db)

    (chunk,) = db.chunks
    assert chunk.run_id == "run-7"
    assert chunk.observed_at == message.created_at
    assert [product.article for product in chunk.products] == ["NC-1", "NC-2"]


def test_a_large_catalogue_is_sent_in_ordered_chunks():
    db = FakeDbClient()
    articles = [f"NC-{number}" for number in range(CHUNK_SIZE + 1)]

    consumer.handle_results(results(csv_bytes(articles)), FakeBus(), db)

    assert [chunk.chunk_index for chunk in db.chunks] == [0, 1]
    assert [len(chunk.products) for chunk in db.chunks] == [CHUNK_SIZE, 1]


def test_a_run_without_changes_has_nothing_to_record():
    db = FakeDbClient()

    consumer.handle_results(results(None), FakeBus(), db)

    assert db.chunks == []


def test_other_events_are_ignored():
    db = FakeDbClient()
    message = results(csv_bytes(["NC-1"]), command="other")

    consumer.handle_results(message, FakeBus(), db)

    assert db.chunks == []


def test_the_message_id_identifies_a_run_without_a_correlation_id():
    db = FakeDbClient()
    message = Envelope.create(
        "catalogue_processed",
        {"processed_csv_gzip_base64": encode_bytes(csv_bytes(["NC-1"]))},
    )

    consumer.handle_results(message, FakeBus(), db)

    assert db.chunks[0].run_id == message.message_id


def test_a_database_outage_is_left_for_redelivery(monkeypatch):
    failure = Mock()
    monkeypatch.setattr(consumer, "publish_failure", failure)
    db = FakeDbClient(error=RetryableMessageError("database service is down"))

    with pytest.raises(RetryableMessageError, match="database service"):
        consumer.handle_results(results(csv_bytes(["NC-1"])), FakeBus(), db)

    failure.assert_not_called()


def test_an_unreadable_catalogue_is_reported_and_not_retried(monkeypatch):
    failure = Mock()
    monkeypatch.setattr(consumer, "publish_failure", failure)
    db = FakeDbClient()
    bus = FakeBus()
    content = csv_bytes(["NC-1"], header=["price : Цена"])

    consumer.handle_results(results(content), bus, db)

    assert db.chunks == []
    failure.assert_called_once()
    args = failure.call_args.args
    assert args[0] is bus
    assert args[1] == "analytics"
    assert "article column" in str(args[2])
    assert args[3] == "run-7"


def test_the_database_client_is_built_from_the_bus_when_none_is_given(monkeypatch):
    created = []
    db = FakeDbClient()
    monkeypatch.setattr(
        consumer,
        "DbClient",
        lambda bus, response_group: created.append((bus, response_group)) or db,
    )
    bus = FakeBus()

    consumer.handle_results(results(csv_bytes(["NC-1"])), bus)

    assert created == [(bus, consumer.DB_RESPONSE_GROUP)]
    assert len(db.chunks) == 1


def test_main_consumes_the_core_results_in_its_own_group(monkeypatch):
    run_consumer = Mock()
    settings = AnalyticsSettings()
    monkeypatch.setattr(consumer, "configure_logging", Mock())
    monkeypatch.setattr(consumer, "load_settings", lambda: settings)
    monkeypatch.setattr(consumer, "run_consumer", run_consumer)

    consumer.main()

    args, kwargs = run_consumer.call_args
    assert args == (
        settings.bootstrap_servers,
        CORE_PROCESS_RESULTS,
        "analytics-service",
        consumer.handle_results,
    )
    assert kwargs == {"service_name": "analytics"}
