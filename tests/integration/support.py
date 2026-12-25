"""Helpers shared by the integration tests."""

import os
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path
from urllib.parse import urlsplit

from sqlalchemy.engine import make_url

REPO_ROOT = Path(__file__).resolve().parents[2]
ALEMBIC_INI = REPO_ROOT / "db" / "alembic.ini"
BACKUP_SCRIPT = REPO_ROOT / "deploy" / "docker" / "backup" / "backup.sh"


def pg_env(url: str) -> dict[str, str]:
    """Build the environment that points PostgreSQL tools at a database.

    Args:
        url: SQLAlchemy-style URL of the database.

    Returns:
        A copy of the process environment with the ``PG*`` variables set.
    """
    parsed = make_url(url)
    env = dict(os.environ)
    env.update(
        PGHOST=parsed.host or "localhost",
        PGPORT=str(parsed.port or 5432),
        PGUSER=parsed.username or "",
        PGPASSWORD=parsed.password or "",
        PGDATABASE=parsed.database or "",
    )
    return env


def with_database(url: str, name: str) -> str:
    """Return the same server URL for another database.

    Args:
        url: URL of any database on the server.
        name: Database the new URL points at.

    Returns:
        The URL with the database replaced and the password kept.
    """
    return make_url(url).set(database=name).render_as_string(hide_password=False)


def migrate(url: str, revision: str = "head") -> None:
    """Create the real schema with the project's Alembic migrations.

    Args:
        url: URL of the database to migrate.
        revision: Alembic revision to upgrade to.
    """
    subprocess.run(
        [sys.executable, "-m", "alembic", "-c", str(ALEMBIC_INI), "upgrade", revision],
        cwd=REPO_ROOT,
        env={**os.environ, "DATABASE_URL": url},
        check=True,
    )


def run_backup(
    url: str, folder: Path, **extra: str
) -> subprocess.CompletedProcess[str]:
    """Run the real backup script against a database.

    Args:
        url: URL of the database to dump.
        folder: Folder that receives the dump.
        **extra: Environment variables that override the defaults.

    Returns:
        The finished process of ``backup.sh``.
    """
    env = pg_env(url)
    env["BACKUP_DIR"] = str(folder)
    env.update(extra)
    return subprocess.run(
        ["sh", str(BACKUP_SCRIPT)], env=env, capture_output=True, text=True
    )


def redis_command(url: str, command: str) -> str:
    """Run one Redis command without arguments that contain spaces.

    The project has no Redis client library, so this speaks the inline protocol.

    Args:
        url: ``redis://host:port/database`` URL.
        command: Command line, for example ``FLUSHDB``.

    Returns:
        The first line of the reply, for example ``+PONG``.
    """
    parsed = urlsplit(url)
    database = parsed.path.lstrip("/") or "0"
    with socket.create_connection((parsed.hostname, parsed.port or 6379), 5) as link:
        reader = link.makefile("rb")
        link.sendall(f"SELECT {database}\r\n{command}\r\n".encode("ascii"))
        replies = [reader.readline().decode("utf-8").strip() for _ in range(2)]
    for reply in replies:
        if not reply or reply.startswith("-"):
            raise RuntimeError(f"Redis rejected {command}: {reply!r}")
    return replies[1]


class ServiceProcess:
    """A service started the way its container starts it: ``python -m``.

    A container with a longer start command passes it as ``command``.

    Coverage follows the process (see ``[tool.coverage.run]``). The output goes
    to a file, so a talkative service can never block on a full pipe.

    Args:
        module: Module to run, for example ``app.analytics.consumer``.
        log_path: File that receives stdout and stderr.
        env: Variables added to the current environment.
        command: Full command that replaces ``python -m module``.
    """

    def __init__(
        self,
        module: str,
        log_path: Path,
        env: dict[str, str] | None = None,
        command: list[str] | None = None,
    ) -> None:
        self.module = module
        self.log_path = log_path
        with log_path.open("wb") as log:
            self.process = subprocess.Popen(
                command or [sys.executable, "-m", module],
                cwd=REPO_ROOT,
                env={**os.environ, **(env or {})},
                stdout=log,
                stderr=subprocess.STDOUT,
            )

    def output(self) -> str:
        """Return everything the service has printed so far."""
        return self.log_path.read_text(encoding="utf-8", errors="replace")

    def wait_for(self, text: str, timeout: float = 30) -> None:
        """Wait until the service prints a text.

        Args:
            text: Fragment of a log line that shows the service is ready.
            timeout: Longest wait in seconds.

        Raises:
            AssertionError: If the service exits or the time runs out first.
        """
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if text in self.output():
                return
            if self.process.poll() is not None:
                break
            time.sleep(0.1)
        raise AssertionError(f"{self.module} did not print {text!r}:\n{self.output()}")

    def terminate(self, timeout: float = 30) -> int:
        """Send SIGTERM, as ``docker stop`` does, and wait for the exit.

        Args:
            timeout: Longest wait in seconds.

        Returns:
            The exit code; negative when a signal ended the process.

        Raises:
            subprocess.TimeoutExpired: If the service ignores the signal.
        """
        self.process.send_signal(signal.SIGTERM)
        return self.process.wait(timeout)

    def stop(self) -> None:
        """Make sure nothing is left running after a test.

        SIGTERM comes first, so that a consumer leaves its group. A killed one
        keeps its partitions until the session times out, and the service of the
        next test would get no messages meanwhile.
        """
        if self.process.poll() is None:
            self.process.send_signal(signal.SIGTERM)
            try:
                self.process.wait(30)
                return
            except subprocess.TimeoutExpired:
                pass
            self.process.kill()
            self.process.wait()


def wait_until(condition, timeout: float = 30, message: str = "Condition not met"):
    """Poll a condition until it is true.

    Args:
        condition: Callable without arguments.
        timeout: Longest wait in seconds.
        message: Text of the failure.

    Raises:
        AssertionError: If the time runs out first.
    """
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, message
        time.sleep(0.1)
