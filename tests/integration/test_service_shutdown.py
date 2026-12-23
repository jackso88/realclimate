"""Services run as subprocesses and stopped the way Docker stops them."""

import os

import pytest
from confluent_kafka.admin import AdminClient, NewTopic
from realclimate_contracts import topics

from app.messaging.config import load_client_settings


@pytest.fixture(scope="module")
def service_topics():
    """Create the topics that the started services use; keep existing ones."""
    settings = load_client_settings(os.environ["KAFKA_BOOTSTRAP_SERVERS"])
    admin = AdminClient(settings.to_dict())
    names = [topics.CORE_PROCESS_RESULTS, topics.HEALTH_HEARTBEATS]
    existing = admin.list_topics(timeout=30).topics
    missing = [NewTopic(name, 1, 1) for name in names if name not in existing]
    if missing:
        for future in admin.create_topics(missing).values():
            future.result(timeout=30)


@pytest.mark.parametrize(
    ("module", "ready"),
    [
        ("app.analytics.consumer", "Kafka consumer subscribed"),
        ("app.scheduler.main", "Scheduler active"),
        ("app.health_monitor.main", "Health monitor started"),
    ],
)
def test_sigterm_shuts_a_service_down_gracefully(
    service_topics, start_service, module, ready
):
    # Dummy values: the test network has no route to Telegram.
    service = start_service(
        module, {"TELEGRAM_BOT_TOKEN": "1:test", "TELEGRAM_CHAT_ID": "1"}
    )
    service.wait_for(ready)

    assert service.terminate() == 0, service.output()
    assert "Stopped after SIGTERM" in service.output()
