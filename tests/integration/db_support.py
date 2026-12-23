"""Catalogue data and direct database reads used by the integration tests.

The services are driven only through Kafka. Reading the tables here is how a
test checks what a command really left in PostgreSQL.
"""

from datetime import datetime, timezone
from decimal import Decimal

from realclimate_contracts.db import CatalogChunk, CatalogProduct
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session

from app.db_service.database import normalize_database_url
from app.db_service.tables import AbsentArticle, AppState, CatalogEvent, Product


def moment(month: int, day: int) -> datetime:
    """Return noon UTC of a day in 2026, far from any change of date."""
    return datetime(2026, month, day, 12, tzinfo=timezone.utc)


def product(article: str, price=None, amount=None, **attributes) -> CatalogProduct:
    """Build one product of a snapshot."""
    return CatalogProduct(
        article=article,
        price=None if price is None else Decimal(price),
        amount=None if amount is None else Decimal(amount),
        **attributes,
    )


def chunk(run_id: str, observed_at: datetime, *products) -> CatalogChunk:
    """Build a snapshot that fits into a single chunk."""
    return CatalogChunk(
        run_id=run_id,
        observed_at=observed_at,
        chunk_index=0,
        chunk_count=1,
        products=list(products),
    )


def _rows(url: str, table, *order) -> list[dict]:
    """Read a whole table as dictionaries in a stable order."""
    engine = create_engine(normalize_database_url(url))
    try:
        with Session(engine) as session:
            return [
                {c.key: getattr(row, c.key) for c in table.__table__.columns}
                for row in session.scalars(select(table).order_by(*order))
            ]
    finally:
        engine.dispose()


def products(url: str) -> dict[str, dict]:
    """Return the stored products by article."""
    return {row["article"]: row for row in _rows(url, Product, Product.article)}


def events(url: str) -> list[dict]:
    """Return the catalogue history in the order it was recorded."""
    return _rows(url, CatalogEvent, CatalogEvent.id)


def everything(url: str) -> list[list[dict]]:
    """Return every row of every table, including the timestamps."""
    return [
        _rows(url, AbsentArticle, AbsentArticle.article),
        _rows(url, AppState, AppState.key),
        _rows(url, Product, Product.article),
        _rows(url, CatalogEvent, CatalogEvent.id),
    ]
