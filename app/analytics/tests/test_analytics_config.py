"""Tests for the analytics worker's configuration."""

import logging
from unittest.mock import Mock

import pytest

from app.analytics import config


def test_the_broker_address_has_a_local_default(monkeypatch):
    monkeypatch.delenv("KAFKA_BOOTSTRAP_SERVERS", raising=False)

    assert config.load_settings().bootstrap_servers == "localhost:9092"


def test_the_broker_address_is_read_from_the_environment(monkeypatch):
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", " kafka:9092 ")

    assert config.load_settings().bootstrap_servers == "kafka:9092"


def test_an_invalid_setting_is_reported_without_echoing_secrets(monkeypatch):
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "")
    monkeypatch.setenv("KAFKA_SASL_PASSWORD", "super-secret-value")

    with pytest.raises(ValueError, match="KAFKA_BOOTSTRAP_SERVERS") as error:
        config.load_settings()

    assert "super-secret-value" not in str(error.value)


def test_configure_logging_sets_the_requested_level(monkeypatch):
    basic_config = Mock()
    monkeypatch.setattr(logging, "basicConfig", basic_config)

    config.configure_logging(logging.DEBUG)

    assert basic_config.call_args.kwargs["level"] == logging.DEBUG
