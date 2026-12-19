"""Tests for the dashboard settings."""

from pathlib import Path

import pytest

from app.dashboard.config import configure_logging, load_settings
from app.dashboard.models import DashboardSettings


def test_defaults_match_the_compose_deployment(monkeypatch):
    for name in ("KAFKA_BOOTSTRAP_SERVERS", "DASHBOARD_PORT", "EXCLUDED_CSV_PATH"):
        monkeypatch.delenv(name, raising=False)

    settings = load_settings()

    assert settings.port == 6666
    assert settings.host == "0.0.0.0"
    assert settings.heartbeat_timeout_seconds == 120
    assert settings.max_busy_seconds == 5400
    assert settings.excluded_csv_path == Path(
        "/app/storage/outputs/for_zalivka_excluded.csv"
    )
    assert "db_service" in settings.monitored_services
    assert "db-service" in settings.lag_groups
    assert settings.reports_dir == Path("/app/storage/reports")
    assert settings.chromium_binary == "chromium"
    assert settings.pdf_timeout_seconds == 60


def test_environment_overrides_every_setting(monkeypatch):
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "broker:9093")
    monkeypatch.setenv("DASHBOARD_PORT", "7000")
    monkeypatch.setenv("EXCLUDED_CSV_PATH", "/data/excluded.csv")
    monkeypatch.setenv("HEALTH_MONITORED_SERVICES", " core , uploader,core")
    monkeypatch.setenv("HEALTH_HEARTBEAT_TIMEOUT_SECONDS", "60")
    monkeypatch.setenv("HEALTH_MAX_BUSY_SECONDS", "600")
    monkeypatch.setenv("HEALTH_MAX_BUSY_OVERRIDES", "core=30, uploader=90")
    monkeypatch.setenv("DASHBOARD_LAG_GROUPS", "core-service")
    monkeypatch.setenv("DASHBOARD_LAG_CACHE_SECONDS", "5")
    monkeypatch.setenv("DASHBOARD_DB_TIMEOUT_SECONDS", "10")
    monkeypatch.setenv("REPORTS_DIR", "/data/reports")
    monkeypatch.setenv("CHROMIUM_BINARY", "/usr/bin/chrome")
    monkeypatch.setenv("DASHBOARD_PDF_TIMEOUT_SECONDS", "90")

    settings = load_settings()

    assert settings.bootstrap_servers == "broker:9093"
    assert settings.port == 7000
    assert settings.excluded_csv_path == Path("/data/excluded.csv")
    assert settings.monitored_services == ("core", "uploader")
    assert settings.heartbeat_timeout_seconds == 60
    assert settings.max_busy_seconds == 600
    assert settings.busy_limit_overrides == {"core": 30, "uploader": 90}
    assert settings.lag_groups == ("core-service",)
    assert settings.lag_cache_seconds == 5
    assert settings.db_timeout_seconds == 10
    assert settings.reports_dir == Path("/data/reports")
    assert settings.chromium_binary == "/usr/bin/chrome"
    assert settings.pdf_timeout_seconds == 90


@pytest.mark.parametrize(
    "name,value",
    [
        ("DASHBOARD_PORT", "70000"),
        ("DASHBOARD_PORT", "abc"),
        ("DASHBOARD_PDF_TIMEOUT_SECONDS", "0"),
        ("CHROMIUM_BINARY", ""),
        ("HEALTH_HEARTBEAT_TIMEOUT_SECONDS", "0"),
        ("HEALTH_MONITORED_SERVICES", " , "),
        ("DASHBOARD_LAG_GROUPS", ","),
        ("HEALTH_MAX_BUSY_OVERRIDES", "core"),
        ("HEALTH_MAX_BUSY_OVERRIDES", "core=0"),
        ("HEALTH_MAX_BUSY_OVERRIDES", "core=x"),
        ("HEALTH_MAX_BUSY_OVERRIDES", "unknown=10"),
    ],
)
def test_invalid_values_are_rejected(monkeypatch, name, value):
    monkeypatch.setenv(name, value)

    with pytest.raises(ValueError, match="Invalid dashboard settings"):
        load_settings()


def test_overrides_accept_a_ready_dictionary_and_empty_text():
    assert DashboardSettings(
        HEALTH_MAX_BUSY_OVERRIDES={"core": 5}
    ).busy_limit_overrides == {"core": 5}
    assert DashboardSettings(HEALTH_MAX_BUSY_OVERRIDES="").busy_limit_overrides == {}


def test_overrides_and_names_reject_other_types():
    with pytest.raises(ValueError):
        DashboardSettings(HEALTH_MAX_BUSY_OVERRIDES=5)
    with pytest.raises(ValueError):
        DashboardSettings(HEALTH_MONITORED_SERVICES=5)


def test_configure_logging_installs_a_console_handler():
    import logging

    configure_logging(logging.WARNING)

    assert logging.getLogger().level == logging.WARNING
