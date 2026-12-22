"""A service run as a subprocess and stopped the way Docker stops it."""

import signal
import time

import pytest

SERVICE = "app.analytics.consumer"
READY = "Kafka consumer subscribed"


def start_consuming(start_service):
    service = start_service(SERVICE)
    service.wait_for(READY)
    # The line is logged just before the poll loop, and nothing marks the loop
    # itself: give the service a moment to get there.
    time.sleep(1)
    return service


def test_a_service_started_as_a_subprocess_stops_on_sigterm(start_service):
    service = start_consuming(start_service)

    assert service.terminate() in (0, -signal.SIGTERM)


@pytest.mark.xfail(
    strict=True,
    reason="services install no SIGTERM handler: the consumer is never closed",
)
def test_sigterm_shuts_a_service_down_gracefully(start_service):
    service = start_consuming(start_service)

    assert service.terminate() == 0
