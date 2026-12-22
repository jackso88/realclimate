"""Fixtures shared by the integration tests.

They expect the services of ``deploy/docker/compose.test.yaml``. A missing
service fails the tests instead of skipping them, so CI cannot pass silently.
"""

import os
import subprocess
import uuid

import pytest

from tests.integration.support import (
    ServiceProcess,
    migrate,
    pg_env,
    redis_command,
    with_database,
)


@pytest.fixture
def make_database():
    """Create throw-away databases on the test server and drop them afterwards."""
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

    yield factory

    for name in created:
        subprocess.run(
            ["dropdb", "--if-exists", "--force", name],
            env=pg_env(admin_url),
        )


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
    started: list[ServiceProcess] = []

    def factory(module: str, env: dict[str, str] | None = None) -> ServiceProcess:
        log_path = tmp_path / f"{module}-{len(started)}.log"
        service = ServiceProcess(module, log_path, env)
        started.append(service)
        return service

    yield factory

    for service in started:
        service.kill()
