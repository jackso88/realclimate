"""Tests for restoring an empty database from the newest backup."""

import subprocess

import pytest
from sqlalchemy import create_engine

from app.db_service import restore
from app.db_service.tables import Base


class FakeRunner:
    """Stand-in for ``subprocess.run`` that can create tables like a restore."""

    def __init__(self, database_url=None, error=None):
        self.database_url = database_url
        self.error = error
        self.calls = []

    def __call__(self, command, check, env):
        self.calls.append((command, check, env))
        if self.error is not None:
            raise self.error
        if self.database_url is not None:
            engine = create_engine(self.database_url)
            Base.metadata.create_all(engine)
            engine.dispose()


def make_database(tmp_path, with_tables):
    url = f"sqlite:///{tmp_path / 'target.db'}"
    if with_tables:
        engine = create_engine(url)
        Base.metadata.create_all(engine)
        engine.dispose()
    return url


def make_backups(directory, *names):
    directory.mkdir()
    for name in names:
        (directory / name).write_bytes(b"dump")
    return directory


def test_an_empty_database_has_no_tables():
    engine = create_engine("sqlite://")

    assert restore.database_is_empty(engine) is True


def test_a_database_with_tables_is_not_empty():
    engine = create_engine("sqlite://")
    Base.metadata.create_all(engine)

    assert restore.database_is_empty(engine) is False


def test_the_newest_backup_is_picked_by_its_timestamp(tmp_path):
    folder = make_backups(
        tmp_path / "backups",
        "realclimate-2026-11-30_1400.dump",
        "realclimate-2026-12-07_1400.dump",
        "realclimate-2026-12-14_1400.dump.tmp",
        "notes.txt",
    )

    assert restore.latest_backup(folder).name == "realclimate-2026-12-07_1400.dump"


def test_there_is_no_backup_in_an_empty_or_missing_folder(tmp_path):
    assert restore.latest_backup(tmp_path / "missing") is None
    assert restore.latest_backup(make_backups(tmp_path / "empty")) is None


def test_nothing_is_restored_without_a_backup_directory(tmp_path):
    runner = FakeRunner()

    result = restore.restore_if_empty(make_database(tmp_path, False), None, runner)

    assert result is None
    assert runner.calls == []


def test_nothing_is_restored_when_there_is_no_backup(tmp_path):
    runner = FakeRunner()
    folder = make_backups(tmp_path / "backups")

    result = restore.restore_if_empty(make_database(tmp_path, False), folder, runner)

    assert result is None
    assert runner.calls == []


def test_a_database_with_tables_is_never_overwritten(tmp_path):
    runner = FakeRunner()
    folder = make_backups(tmp_path / "backups", "realclimate-2026-12-07_1400.dump")

    result = restore.restore_if_empty(make_database(tmp_path, True), folder, runner)

    assert result is None
    assert runner.calls == []


def test_an_empty_database_is_restored_from_the_newest_backup(tmp_path):
    url = make_database(tmp_path, False)
    folder = make_backups(
        tmp_path / "backups",
        "realclimate-2026-11-30_1400.dump",
        "realclimate-2026-12-07_1400.dump",
    )
    runner = FakeRunner(database_url=url)

    result = restore.restore_if_empty(url, folder, runner)

    assert result == folder / "realclimate-2026-12-07_1400.dump"
    (command, check, _) = runner.calls[0]
    assert check is True
    assert command[0] == "pg_restore"
    assert "--single-transaction" in command
    assert "--exit-on-error" in command
    assert command[-1] == str(result)


def test_the_connection_details_are_passed_without_exposing_the_password(tmp_path):
    folder = make_backups(tmp_path / "backups", "realclimate-2026-12-07_1400.dump")
    runner = FakeRunner()
    url = "postgresql://app:s3cret@db.internal:6543/shop"
    engine_calls = []

    def fake_create_engine(target):
        engine_calls.append(target)
        return create_engine("sqlite://")

    restore_module = restore
    original = restore_module.create_engine
    restore_module.create_engine = fake_create_engine
    try:
        with pytest.raises(RuntimeError, match="created no tables"):
            restore_module.restore_if_empty(url, folder, runner)
    finally:
        restore_module.create_engine = original

    (command, _, env) = runner.calls[0]
    flags = dict(zip(command[3:-1:2], command[4:-1:2]))
    assert flags["--host"] == "db.internal"
    assert flags["--port"] == "6543"
    assert flags["--username"] == "app"
    assert flags["--dbname"] == "shop"
    assert "s3cret" not in " ".join(command)
    assert env["PGPASSWORD"] == "s3cret"
    assert engine_calls


def test_a_failed_restore_stops_the_service_instead_of_starting_empty(tmp_path):
    url = make_database(tmp_path, False)
    folder = make_backups(tmp_path / "backups", "realclimate-2026-12-07_1400.dump")
    failure = subprocess.CalledProcessError(1, "pg_restore")

    with pytest.raises(subprocess.CalledProcessError):
        restore.restore_if_empty(url, folder, FakeRunner(error=failure))


def test_a_restore_that_creates_no_tables_is_reported(tmp_path):
    url = make_database(tmp_path, False)
    folder = make_backups(tmp_path / "backups", "realclimate-2026-12-07_1400.dump")

    with pytest.raises(RuntimeError, match="created no tables"):
        restore.restore_if_empty(url, folder, FakeRunner())


def test_main_requires_the_database_url(monkeypatch):
    monkeypatch.delenv("DATABASE_URL", raising=False)

    with pytest.raises(RuntimeError, match="DATABASE_URL"):
        restore.main()


def test_main_restores_with_the_configured_folder(monkeypatch, tmp_path):
    calls = []
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@db/x")
    monkeypatch.setenv("BACKUP_DIR", str(tmp_path))
    monkeypatch.setattr(
        restore, "restore_if_empty", lambda url, folder: calls.append((url, folder))
    )

    restore.main()

    assert calls == [("postgresql://u:p@db/x", tmp_path)]


def test_main_without_a_backup_folder_disables_restoring(monkeypatch):
    calls = []
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@db/x")
    monkeypatch.delenv("BACKUP_DIR", raising=False)
    monkeypatch.setattr(
        restore, "restore_if_empty", lambda url, folder: calls.append((url, folder))
    )

    restore.main()

    assert calls == [("postgresql://u:p@db/x", None)]
