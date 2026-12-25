"""Heartbeats and consumer lag as the dashboard reads them from Kafka."""

import signal
import time

from realclimate_contracts import Envelope
from realclimate_contracts.topics import CORE_PROCESS_RESULTS, HEALTH_HEARTBEATS

from tests.integration.kafka_support import skip_to_end, wait_until_consumed
from tests.integration.support import wait_until

ANALYTICS = "analytics-service"


def states(dashboard) -> dict[str, dict]:
    report = dashboard.get("/api/monitoring")
    assert report["heartbeats_listening"] is True
    return {service["service"]: service for service in report["services"]}


def lag(dashboard) -> dict[str, dict]:
    report = dashboard.get("/api/monitoring")
    return {group["group"]: group for group in report["lag"]}


def test_a_real_service_is_ok_until_its_heartbeats_stop(
    make_database, start_db_service, start_dashboard
):
    dashboard = start_dashboard(
        HEALTH_MONITORED_SERVICES="db_service,core",
        HEALTH_HEARTBEAT_TIMEOUT_SECONDS="5",
    )
    assert states(dashboard)["db_service"]["state"] == "unknown"

    service = start_db_service(make_database(migrated=True))
    wait_until(lambda: states(dashboard)["db_service"]["state"] == "ok")
    alive = states(dashboard)["db_service"]
    assert alive["memory_mb"] > 0
    assert states(dashboard)["core"]["state"] == "unknown"

    service.terminate()
    wait_until(lambda: states(dashboard)["db_service"]["state"] == "down")
    assert states(dashboard)["db_service"]["memory_mb"] is None


def test_old_and_busy_heartbeats_are_told_apart(start_dashboard, bus):
    dashboard = start_dashboard(
        HEALTH_MONITORED_SERVICES="core,uploader",
        HEALTH_MAX_BUSY_OVERRIDES="uploader=10",
    )

    for service, age, busy in (("core", 1000, 0), ("uploader", 0, 11)):
        payload = {
            "service": service,
            "sent_at": time.time() - age,
            "busy_seconds": busy,
        }
        bus.publish(
            HEALTH_HEARTBEATS, Envelope.create("heartbeat", payload), key=service
        )

    wait_until(
        lambda: [s["state"] for s in states(dashboard).values()] == ["down", "stuck"]
    )


def test_the_lag_of_a_stopped_consumer_is_reported_and_drains(
    start_dashboard, start_service, bus
):
    skip_to_end(ANALYTICS, CORE_PROCESS_RESULTS)
    for number in range(3):
        # A result without a catalogue needs no database.
        message = Envelope.create(
            "catalogue_processed", {}, correlation_id=f"lag-{number}"
        )
        bus.publish(CORE_PROCESS_RESULTS, message, key=message.correlation_id)
    dashboard = start_dashboard(
        DASHBOARD_LAG_GROUPS=f"{ANALYTICS},it-never-started",
        DASHBOARD_LAG_CACHE_SECONDS="1",
    )

    behind = lag(dashboard)
    assert behind[ANALYTICS]["total_lag"] == 3
    assert behind[ANALYTICS]["topics"] == {CORE_PROCESS_RESULTS: 3}
    assert behind["it-never-started"]["total_lag"] == 0
    assert behind["it-never-started"]["error"] is None

    start_service("app.analytics.consumer")
    wait_until_consumed(ANALYTICS, CORE_PROCESS_RESULTS)
    wait_until(lambda: lag(dashboard)[ANALYTICS]["total_lag"] == 0)


def test_sigterm_stops_the_server_cleanly(start_dashboard):
    dashboard = start_dashboard()

    code = dashboard.service.terminate()

    # uvicorn shuts down and then raises SIGTERM again. As PID 1 of a container
    # the kernel ignores that second signal; a test process is ended by it.
    assert code in (0, -signal.SIGTERM), dashboard.service.output()
    assert "Application shutdown complete" in dashboard.service.output()
