"""The CMS services of a test and the events that drive them."""

import uuid

from realclimate_contracts import Envelope, topics

from app.messaging.payloads import encode_bytes
from tests.integration.kafka_support import (
    end_offsets,
    ensure_topics,
    records_since,
    skip_to_end,
    wait_until_consumed,
)

LIMITER_GROUP = "rate-limiter-service"
AUTH_GROUP = "admin-auth-service"
DOWNLOADER_GROUP = "current-downloader-service"
UPLOADER_GROUP = "uploader-service"
# Consumers of what these tests publish, which the tests here do not start.
BYSTANDERS = (
    ("core-service", topics.REFERENCE_DOWNLOADS),
    ("core-service", topics.CURRENT_DOWNLOADS),
    ("reference-downloader-service", topics.REFERENCE_PIPELINE_COMPLETED),
    ("analytics-service", topics.CORE_PROCESS_RESULTS),
)


class CmsServices:
    """Real processes of the CMS services, pointed at the fake CMS.

    Args:
        cms: The fake CMS.
        bus: Kafka bus of the test.
        start_service: The process factory fixture.
        redis_url: Empty Redis database for the rate limiter.
    """

    def __init__(self, cms, bus, start_service, redis_url) -> None:
        self.cms = cms
        self.bus = bus
        self.start_service = start_service
        self.redis_url = redis_url
        self.started = []
        ensure_topics(
            topics.ADMIN_AUTH_REQUESTS,
            topics.ADMIN_AUTH_CURRENT_RESPONSES,
            topics.ADMIN_AUTH_UPLOADER_RESPONSES,
            topics.RATE_LIMIT_REQUESTS,
            topics.RATE_LIMIT_RESPONSES,
            topics.REFERENCE_DOWNLOADS,
            topics.CURRENT_DOWNLOADS,
            topics.CORE_PROCESS_RESULTS,
            topics.CORE_NOTIFICATIONS,
            topics.REFERENCE_PIPELINE_COMPLETED,
            topics.HEALTH_HEARTBEATS,
        )
        self.current_start = end_offsets(topics.CURRENT_DOWNLOADS)
        self.completed_start = end_offsets(topics.REFERENCE_PIPELINE_COMPLETED)
        self.notifications_start = end_offsets(topics.CORE_NOTIFICATIONS)

    def start(self, module: str, **env: str):
        service = self.start_service(module, {**self.cms.env, **env})
        service.wait_for("Kafka consumer subscribed")
        self.started.append(service)
        return service

    def limiter(self, interval_ms: int = 1, **env: str):
        return self.start(
            "app.rate_limiter.consumer",
            RATE_LIMITER_REDIS_URL=env.pop("redis_url", self.redis_url),
            RATE_LIMIT_CMS_MIN_INTERVAL_MS=str(interval_ms),
            **env,
        )

    def auth(self, **env: str):
        return self.start("app.admin_auth.consumer", **env)

    def downloader(self):
        skip_to_end(DOWNLOADER_GROUP, topics.REFERENCE_DOWNLOADS)
        return self.start("app.downloader.current.consumer")

    def uploader(self):
        skip_to_end(UPLOADER_GROUP, topics.CORE_PROCESS_RESULTS)
        return self.start("app.uploader.consumer")

    def download(self) -> str:
        """Ask for the current catalogue and wait until the request is done."""
        run = f"it-{uuid.uuid4().hex}"
        event = Envelope.create("reference_downloaded", {}, correlation_id=run)
        self.bus.publish(topics.REFERENCE_DOWNLOADS, event, key=run)
        wait_until_consumed(DOWNLOADER_GROUP, topics.REFERENCE_DOWNLOADS, 90)
        return run

    def upload(self, content: bytes, changes: tuple = ("price changed",)) -> str:
        """Send a core result and wait until the uploader is done with it."""
        run = f"it-{uuid.uuid4().hex}"
        payload = {
            "detailed_changes": list(changes),
            "processed_csv_gzip_base64": encode_bytes(content),
            "reference_sha256": "b" * 64,
        }
        event = Envelope.create("catalogue_processed", payload, correlation_id=run)
        self.bus.publish(topics.CORE_PROCESS_RESULTS, event, key=run)
        wait_until_consumed(UPLOADER_GROUP, topics.CORE_PROCESS_RESULTS, 90)
        return run

    def _records(self, topic, start, run) -> list[Envelope]:
        return [r for r in records_since(topic, start) if r.correlation_id == run]

    def downloads(self, run: str) -> list[Envelope]:
        return self._records(topics.CURRENT_DOWNLOADS, self.current_start, run)

    def completions(self, run: str) -> list[Envelope]:
        return self._records(
            topics.REFERENCE_PIPELINE_COMPLETED, self.completed_start, run
        )

    def failures(self, run: str) -> list[Envelope]:
        return self._records(topics.CORE_NOTIFICATIONS, self.notifications_start, run)

    def finish(self) -> None:
        """Stop the services and hide this test's events from the other tests."""
        for service in reversed(self.started):
            service.stop()
        for group, topic in BYSTANDERS:
            skip_to_end(group, topic)
