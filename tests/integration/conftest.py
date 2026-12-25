"""Fixtures shared by the integration tests.

They expect the services of ``deploy/docker/compose.test.yaml``. A missing
service fails the tests instead of skipping them, so CI cannot pass silently.
"""

import os
import subprocess
import uuid
from contextlib import contextmanager

import pytest
from realclimate_contracts import topics

from app.messaging.db_client import DbClient
from app.messaging.kafka import KafkaBus
from app.messaging.reply_router import ReplyRouter
from tests.integration.catalogue_support import FakeSheet, Pipeline
from tests.integration.cms_fake import FakeCms
from tests.integration.cms_support import CmsServices
from tests.integration.dashboard_support import (
    Dashboard,
    running_dashboards,
    seed_history,
)
from tests.integration.kafka_support import end_offsets, ensure_topics, rewind
from tests.integration.smtp_fake import FakeSmtp
from tests.integration.support import (
    ServiceProcess,
    migrate,
    pg_env,
    redis_command,
    with_database,
)
from tests.integration.telegram_fake import FakeTelegram
from tests.integration.tls_support import make_certificate


@contextmanager
def throwaway_databases():
    """Yield a factory of databases that are dropped on exit."""
    admin_url = os.environ["TEST_DATABASE_URL"]
    created: list[str] = []

    def factory(migrated: bool = False) -> str:
        name = f"rc_it_{uuid.uuid4().hex[:12]}"
        subprocess.run(["createdb", name], env=pg_env(admin_url), check=True)
        created.append(name)
        url = with_database(admin_url, name)
        if migrated:
            migrate(url)
        return url

    try:
        yield factory
    finally:
        for name in created:
            subprocess.run(
                ["dropdb", "--if-exists", "--force", name],
                env=pg_env(admin_url),
            )


@contextmanager
def running_services(log_dir):
    """Yield a factory of service subprocesses that are stopped on exit."""
    started: list[ServiceProcess] = []

    def factory(
        module: str,
        env: dict[str, str] | None = None,
        command: list[str] | None = None,
    ) -> ServiceProcess:
        log_path = log_dir / f"{module}-{len(started)}.log"
        service = ServiceProcess(module, log_path, env, command)
        started.append(service)
        return service

    try:
        yield factory
    finally:
        for service in started:
            service.stop()


def launch_db_service(start_service, database_url: str) -> ServiceProcess:
    """Start the database worker and wait until it listens."""
    service = start_service("app.db_service.consumer", {"DATABASE_URL": database_url})
    service.wait_for("Kafka consumer subscribed")
    return service


@pytest.fixture
def make_database():
    """Create throw-away databases on the test server and drop them afterwards."""
    with throwaway_databases() as factory:
        yield factory


@pytest.fixture
def redis_url():
    """The URL of an emptied Redis database."""
    url = os.environ["TEST_REDIS_URL"]
    redis_command(url, "FLUSHDB")
    yield url
    redis_command(url, "FLUSHDB")


@pytest.fixture
def start_service(tmp_path):
    """Start services as subprocesses and stop whatever a test leaves running."""
    with running_services(tmp_path) as factory:
        yield factory


@pytest.fixture(scope="session")
def pipeline_topics() -> None:
    """Create the topics of the database and analytics services."""
    ensure_topics(
        topics.DB_REQUESTS,
        topics.DB_RESPONSES,
        topics.CORE_PROCESS_RESULTS,
        topics.CORE_NOTIFICATIONS,
        topics.HEALTH_HEARTBEATS,
    )


@pytest.fixture
def start_db_service(pipeline_topics, start_service):
    """Start the real database worker against a database and wait for it."""

    def factory(database_url: str) -> ServiceProcess:
        return launch_db_service(start_service, database_url)

    return factory


@pytest.fixture
def bus(pipeline_topics) -> KafkaBus:
    """A real Kafka bus, configured like the one of a service."""
    return KafkaBus(os.environ["KAFKA_BOOTSTRAP_SERVERS"])


@pytest.fixture
def db_client(bus) -> DbClient:
    """The client the services use, with a reply group of this test only."""
    return DbClient(bus, response_group=f"it-db-responses-{uuid.uuid4().hex}")


@pytest.fixture
def catalogue_topics(pipeline_topics) -> None:
    """Create the topics of the downloaders, the core and the rate limiter."""
    ensure_topics(
        topics.REFERENCE_SYNC_REQUESTS,
        topics.REFERENCE_PIPELINE_COMPLETED,
        topics.REFERENCE_DOWNLOADS,
        topics.CURRENT_DOWNLOADS,
        topics.RATE_LIMIT_REQUESTS,
        topics.RATE_LIMIT_RESPONSES,
    )


@pytest.fixture
def pipeline(catalogue_topics, bus):
    """The test's side of the catalogue pipeline."""
    yield Pipeline(bus)
    # The analytics tests expect to read only what they publish themselves.
    topic = topics.CORE_PROCESS_RESULTS
    rewind("analytics-service", topic, end_offsets(topic))


@pytest.fixture
def excluded_csv(tmp_path):
    """Where the core of a test writes the excluded rows."""
    return tmp_path / "outputs" / "excluded.csv"


@pytest.fixture
def start_core(catalogue_topics, start_service, redis_url, excluded_csv):
    """Start the real core worker and wait until it listens."""

    def factory(**env: str):
        service = start_service(
            "app.core.consumer",
            {
                "CORE_PENDING_REDIS_URL": redis_url,
                "EXCLUDED_CSV_PATH": str(excluded_csv),
                **env,
            },
        )
        service.wait_for("Kafka consumer subscribed")
        return service

    return factory


@pytest.fixture
def fake_sheet(tmp_path) -> FakeSheet:
    """The Google Sheet the fake API shows."""
    return FakeSheet(tmp_path / "sheet.json")


@pytest.fixture
def start_reference_downloader(catalogue_topics, start_service, redis_url, fake_sheet):
    """Start the reference downloader with its rate limiter and a fake Google."""

    def factory():
        limiter = start_service(
            "app.rate_limiter.consumer",
            {
                "RATE_LIMITER_REDIS_URL": redis_url,
                "RATE_LIMIT_GOOGLE_SHEETS_MIN_INTERVAL_MS": "1",
            },
        )
        limiter.wait_for("Kafka consumer subscribed")
        service = start_service("tests.integration.google_fake", fake_sheet.env)
        service.wait_for("Kafka consumer subscribed")
        return service

    return factory


@pytest.fixture
def cms():
    """The fake CMS, reachable over HTTP by the services of a test."""
    server = FakeCms()
    yield server
    server.close()


@pytest.fixture
def cms_services(cms, bus, start_service, redis_url):
    """Start the services that talk to the fake CMS."""
    services = CmsServices(cms, bus, start_service, redis_url)
    yield services
    services.finish()


@pytest.fixture(scope="session")
def fake_certificate(tmp_path_factory):
    """Certificate and key shared by the fake Telegram and SMTP servers."""
    return make_certificate(tmp_path_factory.mktemp("certificate"))


@pytest.fixture
def telegram(fake_certificate):
    """The fake Telegram Bot API."""
    server = FakeTelegram(*fake_certificate)
    yield server
    server.close()


@pytest.fixture
def smtp(fake_certificate):
    """The fake SMTP server."""
    server = FakeSmtp(*fake_certificate)
    yield server
    server.close()


@pytest.fixture
def start_telegram_limiter(catalogue_topics, start_service, redis_url):
    """Start the real rate limiter that every Telegram sender asks first."""

    def factory() -> ServiceProcess:
        service = start_service(
            "app.rate_limiter.consumer",
            {
                "RATE_LIMITER_REDIS_URL": redis_url,
                "RATE_LIMIT_TELEGRAM_CHAT_MIN_INTERVAL_MS": "1",
            },
        )
        service.wait_for("Kafka consumer subscribed")
        return service

    return factory


@pytest.fixture
def start_dashboard(pipeline_topics, start_service, excluded_csv, tmp_path):
    """Start the real dashboard on a free port and wait until it serves HTTP."""
    reports_dir = tmp_path / "reports"
    with running_dashboards(start_service, reports_dir, excluded_csv) as factory:
        yield factory


@pytest.fixture(scope="module")
def seeded_database(pipeline_topics, tmp_path_factory):
    """One database service with a short sales history for a whole module.

    Only for tests that read: a module that uses it must not start another
    database service, because both would share one consumer group.
    """
    with (
        throwaway_databases() as make,
        running_services(tmp_path_factory.mktemp("seeded")) as start,
    ):
        url = make(migrated=True)
        launch_db_service(start, url)
        # Like the dashboard, ask through a router: no consumer group per request.
        bus = KafkaBus(os.environ["KAFKA_BOOTSTRAP_SERVERS"])
        router = ReplyRouter(bus, topics.DB_RESPONSES)
        router.start()
        try:
            seed_history(DbClient(router, response_group="unused"))
        finally:
            router.stop()
        yield url


@pytest.fixture(scope="module")
def shared_dashboard(seeded_database, tmp_path_factory) -> Dashboard:
    """One dashboard over the seeded database for a whole module."""
    folder = tmp_path_factory.mktemp("dashboard")
    with (
        running_services(folder) as start,
        running_dashboards(start, folder / "reports", folder / "none.csv") as factory,
    ):
        yield factory()
