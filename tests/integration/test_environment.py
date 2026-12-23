"""The services that the integration tests rely on are the expected ones."""

import subprocess

from sqlalchemy import create_engine, text

from app.db_service.database import normalize_database_url
from tests.integration.support import redis_command


def test_postgres_server_and_client_tools_are_version_17(make_database):
    engine = create_engine(normalize_database_url(make_database()))
    try:
        with engine.connect() as connection:
            server = connection.execute(text("SHOW server_version")).scalar_one()
    finally:
        engine.dispose()
    client = subprocess.run(
        ["pg_dump", "--version"], capture_output=True, text=True, check=True
    ).stdout

    assert server.startswith("17.")
    assert "(PostgreSQL) 17." in client


def test_redis_answers(redis_url):
    assert redis_command(redis_url, "PING") == "+PONG"
