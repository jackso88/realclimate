"""A cold start of the database container: restore, migrate, then serve."""

import json

import pytest
from sqlalchemy import create_engine

from app.db_service import restore
from app.db_service.database import normalize_database_url
from tests.integration.db_support import chunk, moment, product
from tests.integration.support import REPO_ROOT, migrate, run_backup

DOCKERFILE = REPO_ROOT / "deploy" / "docker" / "Dockerfile.db_service"
# The schema before the catalogue history tables were added.
FIRST_REVISION = "25da6b7a436d"


def container_command() -> list[str]:
    """Return the ``CMD`` of the database service image, so it cannot drift."""
    (line,) = [
        line
        for line in DOCKERFILE.read_text(encoding="utf-8").splitlines()
        if line.startswith("CMD ")
    ]
    return json.loads(line.removeprefix("CMD "))


@pytest.fixture
def start_container(pipeline_topics, start_service):
    def factory(database_url: str, backup_dir):
        return start_service(
            "app.db_service",
            {"DATABASE_URL": database_url, "BACKUP_DIR": str(backup_dir)},
            container_command(),
        )

    return factory


def test_a_cold_start_restores_the_history_and_serves_it(
    make_database, start_db_service, start_container, db_client, tmp_path
):
    source = make_database(migrated=True)
    service = start_db_service(source)
    db_client.replace_absent_articles(["GONE-1"])
    db_client.set_reference_digest("d" * 64)
    db_client.ingest_catalog_chunk(
        chunk("run-1", moment(3, 2), product("A-1", "100", "10"))
    )
    assert service.terminate() == 0, service.output()
    assert run_backup(source, tmp_path / "backups").returncode == 0

    restored = start_container(make_database(), tmp_path / "backups")
    restored.wait_for("Kafka consumer subscribed", timeout=60)

    assert "Restored the database from" in restored.output()
    assert db_client.get_absent_articles().articles == ["GONE-1"]
    assert db_client.get_reference_digest() == "d" * 64
    assert db_client.analytics_filters().products_count == 1
    # The id sequence is restored too: new history can be written.
    db_client.ingest_catalog_chunk(
        chunk("run-2", moment(3, 3), product("A-1", "100", "8"))
    )
    assert restored.terminate() == 0, restored.output()


def test_an_older_backup_is_migrated_after_the_restore(
    make_database, start_container, db_client, tmp_path
):
    source = make_database()
    migrate(source, FIRST_REVISION)
    assert run_backup(source, tmp_path).returncode == 0

    service = start_container(make_database(), tmp_path)
    service.wait_for("Kafka consumer subscribed", timeout=60)

    assert "Restored the database from" in service.output()
    assert db_client.analytics_filters().products_count == 0


def test_the_worker_does_not_start_on_a_corrupt_backup(
    make_database, start_container, tmp_path
):
    (tmp_path / "realclimate-2026-12-07_1400.dump").write_bytes(b"not a dump")
    target = make_database()

    service = start_container(target, tmp_path)

    assert service.process.wait(60) != 0, service.output()
    assert "Kafka consumer subscribed" not in service.output()
    engine = create_engine(normalize_database_url(target))
    try:
        assert restore.database_is_empty(engine)
    finally:
        engine.dispose()
