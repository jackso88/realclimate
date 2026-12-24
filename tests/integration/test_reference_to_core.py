"""downloader_reference, core and db_service as three real processes."""

import pytest
from realclimate_contracts import topics

from app.core.manual_included import MANUAL_INCLUDED
from tests.integration.catalogue_support import (
    DOWNLOADER_GROUP,
    current_csv,
    current_row,
    item,
    read_csv,
    rows_by_article,
    sheet,
)
from tests.integration.kafka_support import (
    end_offsets,
    records_since,
    wait_until_consumed,
)

HIDDEN = "hidden : Скрыт"


@pytest.fixture
def services(make_database, start_db_service, start_core, start_reference_downloader):
    """The whole chain on a new database."""
    start_db_service(make_database(migrated=True))
    start_core()
    return start_reference_downloader()


def changes(result) -> str:
    return "\n".join(result.payload["detailed_changes"])


def test_a_missing_article_is_hidden_and_restored_when_it_returns(
    services, pipeline, fake_sheet, db_client
):
    both = [current_row("A-1"), current_row("B-2")]

    fake_sheet.show(sheet(item("A-1")))
    hidden = pipeline.run(both)
    pipeline.confirm_upload(hidden)

    assert rows_by_article(hidden)["B-2"][HIDDEN] == "1"
    assert "B-2 был скрыт по причине отсутствия" in changes(hidden)
    assert db_client.get_absent_articles().articles == ["B-2"]

    fake_sheet.show(sheet(item("A-1"), item("B-2")))
    returned = pipeline.run([current_row("A-1"), current_row("B-2", hidden="1")])
    pipeline.confirm_upload(returned)

    assert rows_by_article(returned)["B-2"][HIDDEN] == "0"
    assert "B-2 вновь появился в каталоге поставщика" in changes(returned)
    # Still tracked until an export shows that the upload really happened.
    assert db_client.get_absent_articles().articles == ["B-2"]

    fake_sheet.show(sheet(item("A-1", price="110"), item("B-2")))
    uploaded = pipeline.run(both)

    assert "вновь появился" not in changes(uploaded)
    assert db_client.get_absent_articles().articles == []


def test_a_failed_upload_of_a_returned_article_is_retried(
    services, pipeline, fake_sheet, db_client
):
    fake_sheet.show(sheet(item("A-1")))
    pipeline.run([current_row("A-1"), current_row("B-2")])
    fake_sheet.show(sheet(item("A-1"), item("B-2")))
    still_hidden = [current_row("A-1"), current_row("B-2", hidden="1")]
    pipeline.run(still_hidden)

    # No confirmation: the digest is not stored and the export is unchanged.
    retried = pipeline.run(still_hidden)

    assert rows_by_article(retried)["B-2"][HIDDEN] == "0"
    assert "B-2 вновь появился" in changes(retried)


def test_duplicates_are_dropped_and_listed_in_the_excluded_csv(
    services, pipeline, fake_sheet, excluded_csv
):
    manual = MANUAL_INCLUDED[0]
    fake_sheet.show(
        sheet(
            item("A-1"),
            item("ДУБЛЬ-1", model="First"),
            item("дубль-1", model="Second"),
            item(manual, model="Manual first", price="#N/A"),
            item(manual, model="Manual second"),
            item("C-3", kind="Аксессуары"),
            item("M-1", model="Same"),
            item("M-2", model="same"),
        )
    )

    result = pipeline.run([current_row("ДУБЛЬ-1"), current_row(manual)])

    rows = rows_by_article(result)
    assert set(rows) == {"A-1", manual}
    # A manually included row without a price stays, but is not for sale.
    assert (rows[manual]["price : Цена"], rows[manual][HIDDEN]) == ("0.00", "1")
    assert "ДУБЛЬ-1 был исключен по причине Дубль артикула" in changes(result)

    excluded = read_csv(excluded_csv.read_bytes())
    assert [(r["нс-код"], r["Модель"]) for r in excluded] == [
        ("C-3", "Model C-3"),
        ("ДУБЛЬ-1", "First"),
        ("дубль-1", "Second"),
        (manual, "Manual second"),
        ("M-1", "Same"),
        ("M-2", "same"),
    ]
    reasons = [r["Причина исключения"] for r in excluded]
    assert reasons[1:4] == ["Дубль артикула"] * 3
    assert reasons[4:] == ["Дублирование модели"] * 2
    assert reasons[0] and reasons[0] not in reasons[1:]


def test_a_run_without_changes_is_checkpointed_and_then_skipped(
    services, pipeline, fake_sheet, db_client
):
    fake_sheet.show(sheet(item("A-1", price="90")))
    first = pipeline.run([current_row("A-1")])
    processed = list(rows_by_article(first).values())
    pipeline.confirm_upload(first)
    fake_sheet.show(sheet(item("A-1", model="Renamed", price="90")))

    quiet = pipeline.run(processed)
    wait_until_consumed(DOWNLOADER_GROUP, topics.REFERENCE_PIPELINE_COMPLETED)

    assert quiet.payload["changes_count"] == 0
    assert "processed_csv_gzip_base64" not in quiet.payload
    assert pipeline.notifications(quiet.correlation_id) == []
    assert db_client.get_reference_digest() == quiet.payload["reference_sha256"]

    downloads = end_offsets(topics.REFERENCE_DOWNLOADS)
    skipped = pipeline.new_run()
    pipeline.request_sync(skipped)
    wait_until_consumed(DOWNLOADER_GROUP, topics.REFERENCE_SYNC_REQUESTS)

    assert records_since(topics.REFERENCE_DOWNLOADS, downloads) == []


def test_a_temporary_google_failure_is_retried(services, pipeline, fake_sheet):
    fake_sheet.show([], status=503)
    run = pipeline.new_run()
    pipeline.request_sync(run)
    pipeline.send_current(run, current_csv([current_row("A-1")]))
    services.wait_for("Retrying Kafka record")

    fake_sheet.show(sheet(item("A-1", price="90")))
    wait_until_consumed(DOWNLOADER_GROUP, topics.REFERENCE_SYNC_REQUESTS)
    pipeline.settle()

    assert len(pipeline.results(run)) == 1
    errors = [n for n in pipeline.notifications(run) if n.command == "failure"]
    assert errors and errors[0].payload["service"] == "downloader_reference"


def test_refused_access_is_reported_and_not_retried(services, pipeline, fake_sheet):
    fake_sheet.show([], status=403)
    run = pipeline.new_run()

    pipeline.request_sync(run)
    wait_until_consumed(DOWNLOADER_GROUP, topics.REFERENCE_SYNC_REQUESTS)

    [failure] = pipeline.notifications(run)
    assert failure.payload["error_type"] == "PermissionError"
    assert "Retrying Kafka record" not in services.output()
