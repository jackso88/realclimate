"""Tests for the reference downloader's failure path, producer and entrypoints."""

import hashlib
from types import SimpleNamespace
from unittest.mock import Mock, call

import pytest
import requests

from app.downloader.reference import auth_cli, consumer, producer
from app.downloader.reference.config import SCOPES
from app.downloader.reference.exceptions import ReferenceAuthenticationError
from realclimate_contracts import Envelope
from app.downloader.reference.tests.fixtures.fixtures_consumer import SETTINGS
from app.messaging.payloads import decode_bytes
from app.messaging.exceptions import RetryableMessageError
from realclimate_contracts.topics import (
    REFERENCE_DOWNLOADS,
    REFERENCE_PIPELINE_COMPLETED,
    REFERENCE_SYNC_REQUESTS,
)


def make_request():
    return Envelope.create("sync_reference", {}, correlation_id="r-1")


def test_handler_reads_the_configured_worksheet_and_publishes_changed_snapshot(
    reference_sheet,
):
    bus = object()
    request = make_request()

    consumer.handle_request(request, bus)

    reference_sheet.client.open_by_key.assert_called_once_with("SHEET123")
    reference_sheet.spreadsheet.worksheet.assert_called_once_with("1. Для заливки")
    reference_sheet.credentials.assert_called_once_with(
        "credentials.json", "token.json", SCOPES
    )
    published = reference_sheet.publish.call_args.args
    assert published[:2] == (bus, request)
    assert "НС-1".encode("utf-8") in published[2]
    reference_sheet.failure.assert_not_called()


def test_handler_uses_service_account_when_configured(reference_sheet, monkeypatch):
    service_account_settings = SimpleNamespace(
        **{
            **vars(SETTINGS),
            "auth_mode": "service_account",
            "service_account_file": "/credentials/service_account_secret.json",
        }
    )
    service_credentials = Mock(return_value="service credentials")
    monkeypatch.setattr(consumer, "load_settings", lambda: service_account_settings)
    monkeypatch.setattr(
        consumer, "get_service_account_credentials", service_credentials
    )

    consumer.handle_request(make_request(), object())

    service_credentials.assert_called_once_with(
        "/credentials/service_account_secret.json", SCOPES
    )
    reference_sheet.credentials.assert_not_called()


def test_service_account_permission_denial_retries_with_cached_user_oauth(
    reference_sheet, monkeypatch, tmp_path
):
    user_credentials_file = tmp_path / "client_secret.json"
    user_credentials_file.write_text("{}", encoding="utf-8")
    user_token_file = tmp_path / "token.json"
    user_token_file.write_text("{}", encoding="utf-8")
    service_account_settings = SimpleNamespace(
        **{
            **vars(SETTINGS),
            "auth_mode": "service_account",
            "service_account_file": tmp_path / "service_account_secret.json",
            "credentials_file": user_credentials_file,
            "token_file": user_token_file,
        }
    )
    service_client = Mock()
    service_client.open_by_key.side_effect = PermissionError
    service_credentials = Mock(return_value="service credentials")
    user_credentials = Mock(return_value="user credentials")
    authorize = Mock(side_effect=[service_client, reference_sheet.client])
    monkeypatch.setattr(consumer, "load_settings", lambda: service_account_settings)
    monkeypatch.setattr(
        consumer, "get_service_account_credentials", service_credentials
    )
    monkeypatch.setattr(consumer, "get_credentials", user_credentials)
    monkeypatch.setattr(consumer.gspread, "authorize", authorize)

    request = make_request()
    consumer.handle_request(request, object())

    service_client.open_by_key.assert_called_once_with("SHEET123")
    user_credentials.assert_called_once_with(
        user_credentials_file, user_token_file, SCOPES
    )
    assert authorize.call_args_list == [
        call(service_credentials.return_value),
        call(user_credentials.return_value),
    ]
    assert reference_sheet.publish.called
    reference_sheet.failure.assert_not_called()


def test_google_failure_is_published_as_a_failure_event(reference_sheet):
    reference_sheet.worksheet.get_all_values.side_effect = RuntimeError(
        "quota exceeded"
    )
    bus = object()
    request = make_request()

    consumer.handle_request(request, bus)

    reference_sheet.failure.assert_called_once()
    assert str(reference_sheet.failure.call_args.args[2]) == "quota exceeded"
    reference_sheet.publish.assert_not_called()


def test_transient_google_timeout_is_reported_and_left_for_retry(reference_sheet):
    reference_sheet.worksheet.get_all_values.side_effect = requests.Timeout(
        "Google timed out"
    )

    with pytest.raises(RetryableMessageError, match="Transient failure"):
        consumer.handle_request(make_request(), object())

    reference_sheet.failure.assert_called_once()
    reference_sheet.publish.assert_not_called()


def test_database_outage_is_reported_and_left_for_retry(reference_sheet):
    reference_sheet.publish.side_effect = RetryableMessageError(
        "The database service did not answer reference_snapshot.get in time"
    )

    with pytest.raises(RetryableMessageError, match="database service"):
        consumer.handle_request(make_request(), object())

    reference_sheet.failure.assert_called_once()


def test_database_outage_during_checkpoint_is_left_for_retry(reference_sheet):
    reference_sheet.checkpoint.side_effect = RetryableMessageError(
        "The database service did not answer reference_snapshot.set in time"
    )
    completion = Envelope.create(
        "pipeline_completed",
        {"reference_sha256": "digest"},
        correlation_id="completed-run",
    )

    with pytest.raises(RetryableMessageError, match="database service"):
        consumer.handle_request(completion, object())

    reference_sheet.failure.assert_called_once()


def test_authentication_failure_is_published_as_a_failure_event(reference_sheet):
    error = ReferenceAuthenticationError("Google OAuth authorization failed")
    reference_sheet.credentials.side_effect = error
    bus = object()
    request = make_request()

    consumer.handle_request(request, bus)

    reference_sheet.failure.assert_called_once()
    assert (
        str(reference_sheet.failure.call_args.args[2])
        == "Google OAuth authorization failed"
    )


def test_invalid_spreadsheet_url_is_returned_as_an_error_reply(
    reference_sheet, monkeypatch
):
    broken = SimpleNamespace(
        **{**vars(SETTINGS), "spreadsheet_url": "not a reference_sheet url"}
    )
    monkeypatch.setattr(consumer, "load_settings", lambda: broken)

    consumer.handle_request(make_request(), object())

    assert "spreadsheet ID" in str(reference_sheet.failure.call_args.args[2])
    reference_sheet.credentials.assert_not_called()


def test_unexpected_command_is_reported_without_google_access(reference_sheet):
    request = Envelope.create("unsupported", {}, correlation_id="bad-ref-event")

    consumer.handle_request(request, object())

    assert "Unsupported reference command" in str(
        reference_sheet.failure.call_args.args[2]
    )
    assert reference_sheet.failure.call_args.args[3] == "bad-ref-event"
    reference_sheet.credentials.assert_not_called()


def test_main_runs_the_reference_downloader_worker(monkeypatch):
    run_consumer = Mock()
    monkeypatch.setattr(consumer, "configure_logging", Mock())
    monkeypatch.setattr(consumer, "run_consumer", run_consumer)
    monkeypatch.setattr(consumer, "load_settings", lambda: SETTINGS)

    consumer.main()

    args, kwargs = run_consumer.call_args
    assert args[:3] == (
        "localhost:9092",
        [REFERENCE_SYNC_REQUESTS, REFERENCE_PIPELINE_COMPLETED],
        "reference-downloader-service",
    )
    assert args[3].func is consumer.handle_request
    assert args[3].keywords == {"settings": SETTINGS}
    assert kwargs == {"service_name": "downloader_reference"}


def test_publisher_skips_identical_reference_bytes():
    bus = Mock()
    digest = hashlib.sha256(b"same bytes").hexdigest()
    db_client = Mock()
    db_client.get_reference_digest.return_value = digest
    request = make_request()

    changed = producer.publish_reference_if_changed(
        bus, request, b"same bytes", db_client=db_client
    )

    assert changed is False
    bus.publish.assert_not_called()


def test_publisher_emits_changed_snapshot_and_advances_state():
    bus = Mock()
    db_client = Mock()
    db_client.get_reference_digest.return_value = None
    request = make_request()

    changed = producer.publish_reference_if_changed(
        bus, request, b"new bytes", db_client=db_client
    )

    assert changed is True
    bus.publish.assert_called_once()
    assert bus.publish.call_args.args[0] == REFERENCE_DOWNLOADS
    snapshot_event = bus.publish.call_args.args[1]
    assert snapshot_event.correlation_id == request.correlation_id
    assert (
        decode_bytes(snapshot_event.payload["reference_csv_gzip_base64"])
        == b"new bytes"
    )
    db_client.get_reference_digest.assert_called_once_with()


def test_publisher_publishes_when_the_stored_digest_is_different():
    bus = Mock()
    db_client = Mock()
    db_client.get_reference_digest.return_value = hashlib.sha256(b"old").hexdigest()

    changed = producer.publish_reference_if_changed(
        bus, make_request(), b"new bytes", db_client=db_client
    )

    assert changed is True


def test_checkpoint_persists_the_digest_after_pipeline_completion():
    bus = Mock()
    db_client = Mock()
    completion = Envelope.create(
        "pipeline_completed",
        {"reference_sha256": "digest"},
        correlation_id="completed-run",
    )

    producer.checkpoint_completed_reference(bus, completion, db_client=db_client)

    db_client.set_reference_digest.assert_called_once_with("digest")
    bus.publish.assert_not_called()


@pytest.mark.parametrize("payload", [{}, {"reference_sha256": ""}])
def test_checkpoint_rejects_a_completion_without_a_digest(payload):
    db_client = Mock()
    completion = Envelope.create("pipeline_completed", payload)

    with pytest.raises(ValueError, match="missing reference_sha256"):
        producer.checkpoint_completed_reference(Mock(), completion, db_client=db_client)

    db_client.set_reference_digest.assert_not_called()


def test_checkpoint_rejects_other_commands():
    db_client = Mock()
    event = Envelope.create("something_else", {"reference_sha256": "digest"})

    with pytest.raises(ValueError, match="Unsupported reference completion"):
        producer.checkpoint_completed_reference(Mock(), event, db_client=db_client)

    db_client.set_reference_digest.assert_not_called()


def test_producer_builds_its_database_client_from_the_bus(monkeypatch):
    client = Mock()
    client.get_reference_digest.return_value = None
    created = Mock(return_value=client)
    monkeypatch.setattr(producer, "DbClient", created)
    bus = Mock()

    producer.publish_reference_if_changed(bus, make_request(), b"bytes")

    created.assert_called_once_with(bus, response_group=producer.DB_RESPONSE_GROUP)
    assert producer.DB_RESPONSE_GROUP == "downloader-reference-db-responses"


def test_pipeline_completion_is_checkpointed_without_loading_google_credentials(
    reference_sheet,
):
    bus = object()
    completion = Envelope.create(
        "pipeline_completed",
        {"reference_sha256": "digest"},
        correlation_id="completed-run",
    )

    consumer.handle_request(completion, bus)

    reference_sheet.checkpoint.assert_called_once_with(bus, completion)
    reference_sheet.credentials.assert_not_called()
    reference_sheet.publish.assert_not_called()


def test_auth_cli_runs_the_oauth_flow_once_for_the_configured_files(monkeypatch):
    get_credentials = Mock()
    configure = Mock()
    monkeypatch.setattr(auth_cli, "configure_logging", configure)
    monkeypatch.setattr(auth_cli, "load_settings", lambda: SETTINGS)
    monkeypatch.setattr(auth_cli, "get_credentials", get_credentials)

    auth_cli.main()

    configure.assert_called_once_with()
    get_credentials.assert_called_once_with("credentials.json", "token.json", SCOPES)
