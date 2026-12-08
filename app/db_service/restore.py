"""Restore the database from the newest backup when it is empty.

On a cold start (a new machine, a reinstalled host, a deleted volume) the
PostgreSQL database is empty. This module runs before the migrations and, if it
finds a backup, loads it so that the collected history is not lost. A database
that already has tables is never touched.
"""

import logging
import os
import subprocess
from collections.abc import Callable
from pathlib import Path

from sqlalchemy import create_engine, inspect
from sqlalchemy.engine import Engine, make_url

from app.db_service.config import configure_logging
from app.db_service.database import normalize_database_url

logger = logging.getLogger(__name__)

BACKUP_PATTERN = "realclimate-*.dump"


def database_is_empty(engine: Engine) -> bool:
    """Tell whether the database has no tables at all.

    Args:
        engine: Engine bound to the database to inspect.

    Returns:
        ``True`` when the default schema holds no tables.
    """
    return not inspect(engine).get_table_names()


def latest_backup(directory: Path) -> Path | None:
    """Find the newest finished backup in a directory.

    Backup names contain their timestamp, so the newest one sorts last.
    Partially written files (``*.dump.tmp``) never match.

    Args:
        directory: Folder that holds the backups.

    Returns:
        Path of the newest backup, or ``None`` when there is none.
    """
    if not directory.is_dir():
        return None
    backups = sorted(directory.glob(BACKUP_PATTERN))
    return backups[-1] if backups else None


def restore_if_empty(
    database_url: str,
    backup_dir: Path | None,
    run: Callable[..., object] = subprocess.run,
) -> Path | None:
    """Load the newest backup into a database that has no tables.

    The restore runs as one transaction (``pg_restore --single-transaction``),
    so it either completes or leaves the database untouched. A failure raises
    instead of letting the service start on an empty database: starting would
    quietly begin a new history next to the one in the backups.

    Args:
        database_url: Connection URL of the database to restore into.
        backup_dir: Folder that holds the backups; ``None`` disables restoring.
        run: Command runner, replaceable in tests.

    Returns:
        The backup that was restored, or ``None`` when nothing was restored.

    Raises:
        subprocess.CalledProcessError: If ``pg_restore`` fails.
        RuntimeError: If the restore finished but left the database empty.
    """
    if backup_dir is None:
        logger.info("No backup directory is configured; not restoring")
        return None
    backup = latest_backup(backup_dir)
    if backup is None:
        logger.info("No backup found in %s; not restoring", backup_dir)
        return None

    url = make_url(normalize_database_url(database_url))
    engine = create_engine(url)
    try:
        if not database_is_empty(engine):
            logger.info("The database already has tables; not restoring")
            return None
        command = ["pg_restore", "--single-transaction", "--exit-on-error"]
        command += ["--no-owner", "--no-privileges"]
        if url.host:
            command += ["--host", url.host]
        if url.port:
            command += ["--port", str(url.port)]
        if url.username:
            command += ["--username", url.username]
        command += ["--dbname", url.database or "", str(backup)]
        environment = dict(os.environ)
        if url.password:
            environment["PGPASSWORD"] = url.password

        logger.warning("The database is empty; restoring it from %s", backup.name)
        run(command, check=True, env=environment)

        if database_is_empty(engine):
            raise RuntimeError(f"Restoring {backup.name} created no tables")
    finally:
        engine.dispose()
    logger.info("Restored the database from %s", backup.name)
    return backup


def main() -> None:
    """Restore the database from a backup if it is empty, then return."""
    configure_logging()
    database_url = os.environ.get("DATABASE_URL", "").strip()
    if not database_url:
        raise RuntimeError("DATABASE_URL must be set")
    directory = os.environ.get("BACKUP_DIR", "").strip()
    restore_if_empty(database_url, Path(directory) if directory else None)


if __name__ == "__main__":
    main()
