"""Smoke test of the dashboard entry point with the servers replaced by mocks."""

import runpy
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

pytestmark = pytest.mark.usefixtures("quiet_logging")


def test_main_wires_the_router_listener_and_server(monkeypatch):
    events = []
    bus = SimpleNamespace(client_configuration={"bootstrap.servers": "broker"})
    router = Mock()
    router.start.side_effect = lambda: events.append("router.start")
    router.stop.side_effect = lambda: events.append("router.stop")
    listener = Mock()
    listener.start.side_effect = lambda: events.append("listener.start")
    listener.stop.side_effect = lambda: events.append("listener.stop")
    run = Mock(side_effect=lambda *args, **kwargs: events.append("serve"))

    monkeypatch.setenv("DASHBOARD_PORT", "7001")
    monkeypatch.setattr("app.messaging.kafka.KafkaBus", lambda servers: bus)
    monkeypatch.setattr("app.messaging.reply_router.ReplyRouter", lambda *a: router)
    monkeypatch.setattr(
        "app.dashboard.monitoring.HeartbeatListener", lambda *a: listener
    )
    monkeypatch.setattr("app.dashboard.monitoring.LagReader", lambda *a: Mock())
    monkeypatch.setattr("uvicorn.run", run)

    runpy.run_module("app.dashboard.main", run_name="__main__")

    assert events == [
        "router.start",
        "listener.start",
        "serve",
        "listener.stop",
        "router.stop",
    ]
    assert run.call_args.kwargs["port"] == 7001
    assert run.call_args.kwargs["host"] == "0.0.0.0"
