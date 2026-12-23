"""Results of the core are applied in the order of publication, retries included."""

from types import SimpleNamespace

from realclimate_contracts import Envelope
from realclimate_contracts.topics import CORE_PROCESS_RESULTS

from app.core import consumer as core
from app.messaging.payloads import encode_bytes
from tests.integration.db_support import events, products
from tests.integration.kafka_support import wait_until_consumed
from tests.integration.support import migrate
from tests.integration.test_analytics_history import FIRST, GROUP, SECOND


def publish_as_core(bus, monkeypatch, folder, run_id: str, content: bytes) -> None:
    """Publish a result with the core's own handler; only its inputs are faked."""
    output = SimpleNamespace(
        processed_csv=content,
        excluded_csv=b"",
        detailed_changes=["changed"],
        updated_absent_articles=[],
    )
    monkeypatch.setattr(core, "process_catalogue", lambda *_: output)
    pending = SimpleNamespace(
        is_completed=lambda _run: False,
        save_current=lambda *_: True,
        get_pair=lambda _run: (b"", b"", "digest"),
        complete=lambda *_: True,
    )
    database = SimpleNamespace(
        get_absent_articles=lambda: SimpleNamespace(articles=[]),
        replace_absent_articles=lambda _articles: None,
    )
    message = Envelope.create(
        "current_downloaded",
        {"current_csv_gzip_base64": encode_bytes(b"")},
        correlation_id=run_id,
    )
    settings = SimpleNamespace(excluded_csv_path=folder / "excluded.csv")
    core.handle_process(message, bus, settings, pending, database)


def test_a_retried_run_is_not_overtaken_by_a_newer_one(
    make_database,
    start_db_service,
    start_service,
    bus,
    monkeypatch,
    tmp_path,
):
    url = make_database()  # no tables yet: the older run has to be retried
    start_db_service(url)
    # With the run ID as the key these two would land in different partitions.
    publish_as_core(bus, monkeypatch, tmp_path, "run-1", FIRST)
    publish_as_core(bus, monkeypatch, tmp_path, "run-2", SECOND)
    analytics = start_service("app.analytics.consumer")
    analytics.wait_for("will be retried")

    migrate(url)
    wait_until_consumed(GROUP, CORE_PROCESS_RESULTS)

    assert [(e["run_id"], e["article"]) for e in events(url)] == [
        ("run-1", "A-1"),
        ("run-1", "B-2"),
        ("run-2", "A-1"),
    ]
    assert products(url)["A-1"]["amount"] == 6
