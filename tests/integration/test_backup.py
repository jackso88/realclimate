"""Integration tests of the backup system against a real PostgreSQL server.

They run the real ``backup.sh`` and ``pg_restore`` with the PostgreSQL 17 client
tools of the test container.
"""

import os
import subprocess
import time
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

import pytest
from alembic.runtime.migration import MigrationContext
from realclimate_contracts.db import CatalogChunk, CatalogProduct
from sqlalchemy import create_engine, func, select
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

from app.db_service import repository, restore
from app.db_service.database import normalize_database_url
from app.db_service.tables import CatalogEvent, Product
from tests.integration.support import REPO_ROOT, pg_env

BACKUP_SCRIPT = REPO_ROOT / "deploy" / "docker" / "backup" / "backup.sh"
DAY = 24 * 60 * 60


def seed(url: str, *articles: str, run_id: str = "run-1") -> None:
    """Record some catalogue history through the real ORM code."""
    engine = create_engine(normalize_database_url(url))
    chunk = CatalogChunk(
        run_id=run_id,
        observed_at=datetime.now(timezone.utc),
        chunk_index=0,
        chunk_count=1,
        products=[
            CatalogProduct(
                article=article,
                price=Decimal("10.00"),
                amount=Decimal("1.000"),
            )
            for article in articles
        ],
    )
    with sessionmaker(engine).begin() as session:
        repository.ingest_catalog_chunk(session, chunk)
    engine.dispose()


def read_state(url: str) -> tuple[set[str], int, str | None]:
    """Read the articles, the event count and the migration revision."""
    engine = create_engine(normalize_database_url(url))
    try:
        with engine.connect() as connection:
            context = MigrationContext.configure(connection)
            revision = context.get_current_revision()
        with sessionmaker(engine)() as session:
            articles = set(session.scalars(select(Product.article)))
            events = session.scalar(select(func.count()).select_from(CatalogEvent))
    finally:
        engine.dispose()
    return articles, events, revision


def run_backup(url: str, folder: Path, **extra: str):
    """Run the real backup script against a database."""
    env = pg_env(url)
    env["BACKUP_DIR"] = str(folder)
    env.update(extra)
    return subprocess.run(
        ["sh", str(BACKUP_SCRIPT)], env=env, capture_output=True, text=True
    )


def make_old(path: Path, days: int) -> None:
    """Pretend a file was last modified ``days`` days ago."""
    moment = time.time() - days * DAY
    os.utime(path, (moment, moment))


@pytest.fixture
def make_database(make_database):
    """Extend the shared factory with catalogue history in the new database."""

    def factory(migrated: bool = False, articles: tuple[str, ...] = ()) -> str:
        url = make_database(migrated)
        if articles:
            seed(url, *articles)
        return url

    return factory


def test_a_backup_is_a_restorable_dump_without_leftovers(make_database, tmp_path):
    source = make_database(migrated=True, articles=("NC-1", "NC-2"))
    folder = tmp_path / "backups"

    result = run_backup(source, folder)

    assert result.returncode == 0, result.stderr
    (dump,) = folder.glob("realclimate-*.dump")
    assert dump.stat().st_size > 0
    assert list(folder.glob("*.tmp")) == []
    listing = subprocess.run(
        ["pg_restore", "--list", str(dump)],
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    assert "TABLE public products" in listing


def test_a_database_without_tables_is_not_backed_up(make_database, tmp_path):
    empty = make_database()
    folder = tmp_path / "backups"

    result = run_backup(empty, folder)

    assert result.returncode == 0, result.stderr
    assert "no tables" in result.stdout
    assert list(folder.iterdir()) == []


def test_rotation_removes_only_backups_older_than_the_retention(
    make_database, tmp_path
):
    source = make_database(migrated=True, articles=("NC-1",))
    folder = tmp_path / "backups"
    folder.mkdir()
    old = folder / "realclimate-2026-01-01_1400.dump"
    recent = folder / "realclimate-2026-12-01_1400.dump"
    unrelated = folder / "notes.txt"
    for path in (old, recent, unrelated):
        path.write_bytes(b"x")
    make_old(old, 40)
    make_old(recent, 5)
    make_old(unrelated, 400)

    result = run_backup(source, folder, RETENTION_DAYS="31")

    assert result.returncode == 0, result.stderr
    assert not old.exists()
    assert recent.exists()
    assert unrelated.exists()
    assert len(list(folder.glob("realclimate-*.dump"))) == 2


def test_a_failed_dump_keeps_every_existing_backup(make_database, tmp_path):
    source = make_database(migrated=True, articles=("NC-1",))
    folder = tmp_path / "backups"
    folder.mkdir()
    old = folder / "realclimate-2026-01-01_1400.dump"
    old.write_bytes(b"x")
    make_old(old, 400)

    result = run_backup(source, folder, PGDATABASE="no_such_database")

    assert result.returncode != 0
    assert old.exists()
    assert list(folder.glob("*.tmp")) == []


def test_restoring_brings_back_the_data_and_the_migration_state(
    make_database, tmp_path
):
    source = make_database(migrated=True, articles=("NC-1", "NC-2"))
    folder = tmp_path / "backups"
    assert run_backup(source, folder).returncode == 0
    target = make_database()

    restored = restore.restore_if_empty(target, folder)

    assert restored is not None
    articles, events, revision = read_state(target)
    assert articles == {"NC-1", "NC-2"}
    assert revision is not None
    assert (articles, events, revision) == read_state(source)


def test_the_newest_backup_is_the_one_that_is_restored(make_database, tmp_path):
    source = make_database(migrated=True, articles=("NC-1",))
    folder = tmp_path / "backups"
    assert run_backup(source, folder).returncode == 0
    (first,) = folder.glob("realclimate-*.dump")
    first.rename(folder / "realclimate-2026-01-01_1400.dump")
    seed(source, "NC-2", run_id="run-2")
    assert run_backup(source, folder).returncode == 0
    target = make_database()

    restore.restore_if_empty(target, folder)

    assert read_state(target)[0] == {"NC-1", "NC-2"}


def test_a_database_that_has_data_is_never_overwritten(make_database, tmp_path):
    source = make_database(migrated=True, articles=("FROM-BACKUP",))
    folder = tmp_path / "backups"
    assert run_backup(source, folder).returncode == 0
    target = make_database(migrated=True, articles=("KEEP-ME",))

    restored = restore.restore_if_empty(target, folder)

    assert restored is None
    assert read_state(target)[0] == {"KEEP-ME"}


def test_a_corrupt_backup_fails_and_leaves_the_database_empty(make_database, tmp_path):
    folder = tmp_path / "backups"
    folder.mkdir()
    (folder / "realclimate-2026-12-07_1400.dump").write_bytes(b"not a dump")
    target = make_database()

    with pytest.raises(subprocess.CalledProcessError):
        restore.restore_if_empty(target, folder)

    engine = create_engine(normalize_database_url(target))
    try:
        assert restore.database_is_empty(engine)
    finally:
        engine.dispose()
