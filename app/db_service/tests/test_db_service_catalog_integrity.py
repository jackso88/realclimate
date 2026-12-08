"""Tests that the catalogue history respects its foreign key, as PostgreSQL does."""

from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest
from realclimate_contracts.db import CatalogChunk, CatalogProduct
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from app.db_service import repository
from app.db_service.tables import CatalogEvent, Product

# SQLite stores decimals as floats; PostgreSQL, used in production, does not.
pytestmark = pytest.mark.filterwarnings(
    "ignore:Dialect sqlite:sqlalchemy.exc.SAWarning"
)

DAY_1 = datetime(2026, 12, 7, 12, 0, tzinfo=timezone.utc)
DAY_2 = DAY_1 + timedelta(days=1)


def make_chunk(articles, run_id="run-1", at=DAY_1, price="1.00"):
    return CatalogChunk(
        run_id=run_id,
        observed_at=at,
        chunk_index=0,
        chunk_count=1,
        products=[
            CatalogProduct(article=article, price=Decimal(price))
            for article in articles
        ],
    )


def count(session_factory, model):
    with session_factory() as session:
        return len(list(session.scalars(select(model))))


def test_an_event_cannot_reference_an_unknown_product(session_factory):
    with pytest.raises(IntegrityError):
        with session_factory.begin() as session:
            session.add(
                CatalogEvent(
                    run_id="run-1",
                    article="NO-SUCH",
                    observed_at=DAY_1,
                    hidden_new=False,
                )
            )


def test_new_products_are_inserted_before_their_events(session_factory):
    chunk = make_chunk([f"NC-{number}" for number in range(25)])

    with session_factory.begin() as session:
        assert repository.ingest_catalog_chunk(session, chunk) == 25

    assert count(session_factory, Product) == 25
    assert count(session_factory, CatalogEvent) == 25


def test_a_mix_of_known_and_new_products_keeps_every_reference_valid(
    session_factory,
):
    with session_factory.begin() as session:
        repository.ingest_catalog_chunk(session, make_chunk(["A", "B"]))

    with session_factory.begin() as session:
        chunk = make_chunk(["A", "B", "C", "D"], run_id="run-2", at=DAY_2, price="2.00")
        recorded = repository.ingest_catalog_chunk(session, chunk)

    assert recorded == 4
    assert count(session_factory, Product) == 4
    assert count(session_factory, CatalogEvent) == 6
