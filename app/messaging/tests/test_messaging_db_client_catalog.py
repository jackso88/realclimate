"""Tests for the catalogue ingest call of the database service client."""

from datetime import datetime, timezone
from decimal import Decimal

import pytest
from realclimate_contracts.db import CATALOG_INGEST, CatalogChunk, CatalogProduct

from app.messaging.exceptions import RequestTimeoutError, RetryableMessageError
from app.messaging.tests.test_messaging_db_client import FakeBus, make_client


def make_chunk():
    return CatalogChunk(
        run_id="run-1",
        observed_at=datetime(2026, 12, 3, 9, 30, tzinfo=timezone.utc),
        chunk_index=0,
        chunk_count=1,
        products=[CatalogProduct(article="NC-1", price=Decimal("10.50"))],
    )


def test_the_chunk_is_sent_as_the_payload_of_the_ingest_command():
    bus = FakeBus()
    chunk = make_chunk()

    make_client(bus).ingest_catalog_chunk(chunk)

    (request,) = bus.requests
    assert request["command"] == CATALOG_INGEST
    assert CatalogChunk.model_validate(request["payload"]) == chunk


def test_a_timeout_while_ingesting_is_retryable():
    bus = FakeBus(error=RequestTimeoutError("no answer"))

    with pytest.raises(RetryableMessageError, match="did not answer"):
        make_client(bus).ingest_catalog_chunk(make_chunk())
