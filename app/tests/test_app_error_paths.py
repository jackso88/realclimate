"""Rejected settings and failure paths that no scenario test goes through."""

from statistics import StatisticsError
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock

import pytest
from realclimate_contracts import Envelope

from app.admin_auth import config as auth_config
from app.admin_auth import consumer as auth_consumer
from app.core import consumer as core_consumer
from app.core.pending_inputs import RedisPendingInputsStore
from app.core.redis_client import RedisClient
from app.db_service import analytics
from app.downloader.current import config as current_config
from app.downloader.current import consumer as current_consumer
from app.downloader.reference import auth_cli, google_oauth
from app.downloader.reference import consumer as reference_consumer
from app.downloader.reference.exceptions import ReferenceAuthenticationError
from app.downloader.reference.models import Settings as SheetSettings
from app.health_monitor import monitor
from app.health_monitor.models import HealthMonitorEnvironment
from app.messaging.exceptions import RetryableMessageError
from app.notifications.bot import telegram
from app.notifications.bot.models import NotificationSettings
from app.scheduler import config as scheduler_config
from app.uploader import config as uploader_config
from app.uploader import consumer as uploader_consumer

CMS = {
    "TAPTOP_BASE_URL": "https://cms.example.test",
    "TAPTOP_CMS_URL": "https://cms.example.test/api",
    "TAPTOP_USERNAME": "user",
    "TAPTOP_PASSWORD": "password",
    "TAPTOP_ACCESS": "access",
    "TAPTOP_VER_ID": "1",
    "TAPTOP_DESIGN_ID": "2",
    "TAPTOP_SHOP_ID": "3",
}


@pytest.mark.parametrize(
    ("module", "changes", "message"),
    [
        (auth_config, {"TAPTOP_VER_ID": "0"}, "positive integers"),
        (auth_config, {"TAPTOP_CMS_URL": "ftp://cms"}, "absolute HTTP"),
        (uploader_config, {"TAPTOP_VER_ID": "0"}, "positive integers"),
        (scheduler_config, {"SCHEDULE_TIMEZONE": "Mars/Olympus"}, "Unknown schedule"),
    ],
)
def test_invalid_settings_are_rejected(monkeypatch, module, changes, message):
    for name, value in {**CMS, **changes}.items():
        monkeypatch.setenv(name, value)

    with pytest.raises(Exception, match=message):
        module.load_settings()


@pytest.mark.parametrize("module", [auth_config, current_config, uploader_config])
def test_a_blank_setting_the_presence_check_accepts_is_rejected(monkeypatch, module):
    for name, value in {**CMS, "TAPTOP_ACCESS": "   "}.items():
        monkeypatch.setenv(name, value)

    with pytest.raises(Exception, match="Invalid"):
        module.load_settings()


def test_a_blank_kafka_setting_is_rejected(monkeypatch):
    from app.messaging.config import load_client_settings

    monkeypatch.setenv("KAFKA_SASL_USERNAME", "   ")
    monkeypatch.setenv("KAFKA_SASL_PASSWORD", "password")
    monkeypatch.setenv("KAFKA_SSL_CA_LOCATION", "/ca.pem")

    with pytest.raises(RuntimeError, match="Invalid Kafka client settings"):
        load_client_settings("kafka:9092")


@pytest.mark.parametrize(
    ("model", "values", "message"),
    [
        (
            NotificationSettings,
            {"message_part_limit": 20, "telegram_message_limit": 10},
            "cannot exceed",
        ),
        (
            SheetSettings,
            {"spreadsheet_url": "id", "sheet_name": "name"},
            "requires credentials",
        ),
        (
            SheetSettings,
            {
                "spreadsheet_url": "id",
                "sheet_name": "name",
                "auth_mode": "service_account",
            },
            "requires a key file",
        ),
    ],
)
def test_inconsistent_settings_are_rejected(model, values, message):
    with pytest.raises(ValueError, match=message):
        model.model_validate(values)


@pytest.mark.parametrize(
    ("parse", "value"),
    [
        (HealthMonitorEnvironment.parse_monitored_services, 5),
        (HealthMonitorEnvironment.parse_monitored_services, " , "),
        (HealthMonitorEnvironment.parse_busy_overrides, 5),
    ],
)
def test_malformed_health_monitor_lists_are_rejected(parse, value):
    with pytest.raises(ValueError):
        parse(value)


def test_ready_busy_overrides_are_kept():
    assert HealthMonitorEnvironment.parse_busy_overrides({"core": 5}) == {"core": 5}


def _fail(*_args, **_kwargs):
    raise RuntimeError("broker down")


@pytest.mark.parametrize(
    ("module", "handler", "command"),
    [
        (current_consumer, "handle_request", "unknown"),
        (reference_consumer, "handle_request", "unknown"),
        (uploader_consumer, "handle_processed_catalogue", "unknown"),
    ],
)
def test_a_failure_that_cannot_be_reported_is_retried(
    monkeypatch, module, handler, command
):
    monkeypatch.setattr(module, "publish_failure", _fail)
    message = Envelope.create(command, {}, correlation_id="run")

    with pytest.raises(RetryableMessageError, match="Could not publish"):
        getattr(module, handler)(message, object())


def test_a_sync_request_without_a_run_is_reported(monkeypatch):
    report = Mock()
    monkeypatch.setattr(reference_consumer, "publish_failure", report)

    reference_consumer.handle_request(Envelope.create("sync_reference", {}), object())

    assert "correlation_id" in str(report.call_args.args[2])


def test_a_failed_cleanup_does_not_hide_the_upload_failure(monkeypatch):
    report = Mock()
    uploaded = SimpleNamespace(file_id="1")
    monkeypatch.setattr(uploader_consumer, "publish_failure", report)
    monkeypatch.setattr(uploader_consumer, "decode_bytes", lambda _: b"csv")
    monkeypatch.setattr(
        uploader_consumer, "open_checked_session", lambda *_: (object(), 0)
    )
    monkeypatch.setattr(
        uploader_consumer, "upload_processed_content", lambda *_: uploaded
    )
    monkeypatch.setattr(uploader_consumer, "start_product_import", _fail)
    monkeypatch.setattr(uploader_consumer, "delete_uploaded_file", _fail)
    message = Envelope.create(
        "catalogue_processed",
        {"detailed_changes": ["x"], "processed_csv_gzip_base64": "x"},
        correlation_id="run",
    )

    uploader_consumer.handle_processed_catalogue(message, object(), object())

    assert str(report.call_args.args[2]) == "broker down"


def test_a_retryable_authentication_error_is_not_answered(monkeypatch):
    reply = Mock()
    cache = Mock()
    cache.get.side_effect = RetryableMessageError("later")
    monkeypatch.setattr(auth_consumer, "session_cache", cache)
    monkeypatch.setattr(auth_consumer, "publish_reply", reply)

    with pytest.raises(RetryableMessageError):
        auth_consumer.handle_request(
            Envelope.create("authenticate", {}), object(), object()
        )

    reply.assert_not_called()


def test_the_core_creates_what_a_direct_call_leaves_out(monkeypatch):
    store = Mock()
    store.is_completed.return_value = True
    monkeypatch.setattr(core_consumer, "load_settings", object)
    monkeypatch.setattr(
        core_consumer, "create_pending_inputs_store", lambda _settings: store
    )

    core_consumer.handle_process(
        Envelope.create("current_downloaded", {}, correlation_id="run"), Mock()
    )

    store.is_completed.assert_called_once_with("run")


def test_the_core_reports_the_first_error_when_the_release_fails(monkeypatch):
    store = Mock()
    store.is_completed.return_value = False
    store.save_current.return_value = True
    store.get_pair.side_effect = KeyError("pair")
    store.release.side_effect = RuntimeError("release")
    monkeypatch.setattr(core_consumer, "publish_failure", Mock())
    monkeypatch.setattr(core_consumer, "decode_bytes", lambda _: b"")

    with pytest.raises(KeyError):
        core_consumer.handle_process(
            Envelope.create(
                "current_downloaded",
                {"current_csv_gzip_base64": "x"},
                correlation_id="run",
            ),
            Mock(),
            settings=object(),
            pending_inputs=store,
            db_client=Mock(),
        )


def test_incomplete_and_anonymous_redis_inputs_are_refused():
    client = Mock()
    client.hgetall.return_value = {}
    store = RedisPendingInputsStore(client, ttl_seconds=10, claim_ttl_seconds=10)

    with pytest.raises(ValueError, match="correlation_id"):
        store._save_fields("", {})


def test_a_missing_database_number_counts_as_zero_and_no_correlation(monkeypatch):
    def undefined(*_args):
        raise StatisticsError("constant input")

    monkeypatch.setattr(analytics, "correlation", undefined)
    point = SimpleNamespace(avg_price=1, units_sold=1)

    assert analytics._decimal(None) == 0
    assert analytics._correlation([point, point, point]) is None


@pytest.mark.parametrize("mode", ["service_account", "user"])
def test_the_auth_command_prepares_the_configured_credentials(monkeypatch, mode):
    service, user = Mock(), Mock()
    settings = SimpleNamespace(
        auth_mode=mode, service_account_file="s", credentials_file="c", token_file="t"
    )
    monkeypatch.setattr(auth_cli, "load_settings", lambda: settings)
    monkeypatch.setattr(auth_cli, "get_service_account_credentials", service)
    monkeypatch.setattr(auth_cli, "get_credentials", user)

    auth_cli.main()

    assert (service.called, user.called) == (
        mode == "service_account",
        mode == "user",
    )


def test_an_unreadable_service_account_key_is_reported(tmp_path):
    key = tmp_path / "key.json"
    key.write_text("not json", "utf-8")

    with pytest.raises(ReferenceAuthenticationError, match="could not be loaded"):
        google_oauth.get_service_account_credentials(key, ())


def test_service_account_without_a_cached_user_token_is_reported(monkeypatch):
    client = Mock()
    client.open_by_key.side_effect = PermissionError()
    report = Mock()
    monkeypatch.setattr(reference_consumer, "publish_failure", report)
    monkeypatch.setattr(
        reference_consumer, "get_service_account_credentials", lambda *_: object()
    )
    monkeypatch.setattr(reference_consumer.gspread, "authorize", lambda _: client)
    monkeypatch.setattr(reference_consumer, "rate_limit_google_client", Mock())
    settings = SimpleNamespace(
        spreadsheet_url="id",
        auth_mode="service_account",
        service_account_file="key",
        credentials_file=None,
        token_file=None,
    )

    reference_consumer.handle_request(
        Envelope.create("sync_reference", {}, correlation_id="run"),
        object(),
        settings,
    )

    assert isinstance(report.call_args.args[2], ReferenceAuthenticationError)


def test_a_message_is_split_with_the_configured_limit_by_default():
    assert telegram.split_message("short") == ["short"]


def test_a_part_over_the_telegram_limit_is_not_sent(monkeypatch):
    send = Mock()
    monkeypatch.setattr(telegram, "_send_part", send)
    settings = SimpleNamespace(
        bot_token="token",
        chat_id="1",
        api_timeout_seconds=1,
        message_part_limit=10,
        telegram_message_limit=10,
    )

    with pytest.raises(telegram.TelegramDeliveryError, match="exceeds"):
        telegram.send_telegram_message("a" * 20, settings=settings)

    send.assert_not_called()


def test_a_malformed_health_alert_is_dropped():
    assert monitor._deliver_alert(("unknown", True, None), object(), object()) is True


def test_redis_is_authenticated_with_a_password_alone(monkeypatch):
    client = RedisClient.from_url("redis://:secret@redis:6379/0")
    sent = []
    monkeypatch.setattr(
        client, "_send_command", lambda _connection, command: sent.append(command)
    )
    monkeypatch.setattr(
        "app.core.redis_client.socket.create_connection", lambda *_a, **_k: MagicMock()
    )

    monkeypatch.setattr(client, "_read_response", lambda _reader: "OK")

    client.execute_command("PING")

    assert sent[0] == ("AUTH", "secret")
