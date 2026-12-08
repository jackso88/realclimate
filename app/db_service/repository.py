"""Database queries of the database service, written with the SQLAlchemy ORM."""

from collections.abc import Iterable, Iterator, Sequence
from datetime import datetime, timezone

from realclimate_contracts.db import CatalogChunk, CatalogProduct
from sqlalchemy import delete, select
from sqlalchemy.orm import Session

from app.db_service.tables import AbsentArticle, AppState, CatalogEvent, Product

LEGACY_IMPORT_FLAG = "absent_articles.legacy_import_done"
REFERENCE_DIGEST_KEY = "reference_snapshot.sha256"
# Keeps the number of bind parameters of one DELETE well below database limits.
DELETE_CHUNK_SIZE = 1000


def _chunks(values: Sequence[str], size: int) -> Iterator[Sequence[str]]:
    """Split a sequence into consecutive slices of at most ``size`` items."""
    for start in range(0, len(values), size):
        yield values[start : start + size]


def get_absent_articles(session: Session) -> list[str]:
    """Return every tracked absent article.

    Args:
        session: Open database session.

    Returns:
        The article codes in alphabetical order.
    """
    return sorted(session.scalars(select(AbsentArticle.article)))


def replace_absent_articles(session: Session, articles: Iterable[str]) -> None:
    """Make the tracked set equal to ``articles``.

    Rows that are already tracked keep their original ``hidden_at``; only the
    difference is deleted and inserted.

    Args:
        session: Open database session; the caller commits.
        articles: The complete set that should be tracked afterwards.
    """
    target = set(articles)
    current = set(session.scalars(select(AbsentArticle.article)))
    stale = sorted(current - target)
    for chunk in _chunks(stale, DELETE_CHUNK_SIZE):
        session.execute(delete(AbsentArticle).where(AbsentArticle.article.in_(chunk)))
    session.add_all(
        AbsentArticle(article=article) for article in sorted(target - current)
    )


def is_legacy_import_done(session: Session) -> bool:
    """Tell whether the old Kafka state has already been imported.

    Args:
        session: Open database session.

    Returns:
        ``True`` once :func:`import_legacy_absent_articles` has applied.
    """
    return session.get(AppState, LEGACY_IMPORT_FLAG) is not None


def import_legacy_absent_articles(session: Session, articles: Iterable[str]) -> bool:
    """Store the state read from the old Kafka topic, once.

    The import is idempotent: after it has been applied, repeated calls (for
    example a redelivered Kafka request) change nothing, so a stale legacy
    snapshot can never overwrite newer state.

    Args:
        session: Open database session; the caller commits.
        articles: Articles tracked by the previous Kafka-based state.

    Returns:
        ``True`` if the import was applied, ``False`` if it had been done before.
    """
    if is_legacy_import_done(session):
        return False
    replace_absent_articles(session, articles)
    session.add(AppState(key=LEGACY_IMPORT_FLAG, value="1"))
    return True


def get_reference_digest(session: Session) -> str | None:
    """Return the fingerprint of the last fully processed reference CSV.

    Args:
        session: Open database session.

    Returns:
        The stored SHA-256 hex digest, or ``None`` when none is stored yet.
    """
    state = session.get(AppState, REFERENCE_DIGEST_KEY)
    return state.value if state is not None else None


def set_reference_digest(session: Session, digest: str) -> None:
    """Store the fingerprint of a reference CSV the pipeline has processed.

    Args:
        session: Open database session; the caller commits.
        digest: Lowercase hexadecimal SHA-256 of the reference CSV.
    """
    state = session.get(AppState, REFERENCE_DIGEST_KEY)
    if state is None:
        session.add(AppState(key=REFERENCE_DIGEST_KEY, value=digest))
    else:
        state.value = digest


def _as_utc(moment: datetime) -> datetime:
    """Treat a naive timestamp as UTC so it can be compared with aware ones."""
    return moment if moment.tzinfo is not None else moment.replace(tzinfo=timezone.utc)


def _refresh_attributes(row: Product, product: CatalogProduct) -> None:
    """Copy the descriptive attributes that changed; blank values never erase."""
    if product.name and product.name != row.name:
        row.name = product.name
    if product.brand and product.brand != row.brand:
        row.brand = product.brand
    if product.category and product.category != row.category:
        row.category = product.category


def ingest_catalog_chunk(session: Session, chunk: CatalogChunk) -> int:
    """Record what changed in one part of a catalogue snapshot.

    A product that is seen for the first time is stored together with an event
    holding its initial state. For a known product an event is recorded only
    when its price, stock or visibility differs from the stored state, so
    unchanged products cost nothing. The call is idempotent: a redelivered chunk
    finds the state already updated, and a run never records more than one event
    per article. A chunk older than the latest snapshot that already contained a
    product is ignored for that product, so a late message cannot roll its
    state back.

    Args:
        session: Open database session; the caller commits.
        chunk: The part of the snapshot to apply.

    Returns:
        The number of events that were recorded.
    """
    # When an article is listed twice, the last occurrence wins.
    products = list({product.article: product for product in chunk.products}.values())
    if not products:
        return 0
    articles = [product.article for product in products]
    stored = {
        row.article: row
        for row in session.scalars(select(Product).where(Product.article.in_(articles)))
    }
    recorded = set(
        session.scalars(
            select(CatalogEvent.article).where(
                CatalogEvent.run_id == chunk.run_id,
                CatalogEvent.article.in_(articles),
            )
        )
    )

    new_products: list[Product] = []
    events: list[CatalogEvent] = []
    for product in products:
        row = stored.get(product.article)
        if row is None:
            new_products.append(
                Product(
                    article=product.article,
                    name=product.name,
                    brand=product.brand,
                    category=product.category,
                    price=product.price,
                    amount=product.amount,
                    hidden=product.hidden,
                    first_seen_at=chunk.observed_at,
                    last_seen_at=chunk.observed_at,
                )
            )
            events.append(
                CatalogEvent(
                    run_id=chunk.run_id,
                    article=product.article,
                    observed_at=chunk.observed_at,
                    is_new=True,
                    price_new=product.price,
                    amount_new=product.amount,
                    hidden_new=product.hidden,
                )
            )
            continue

        _refresh_attributes(row, product)
        if chunk.observed_at < _as_utc(row.last_seen_at):
            continue
        row.last_seen_at = chunk.observed_at
        unchanged = (row.price, row.amount, row.hidden) == (
            product.price,
            product.amount,
            product.hidden,
        )
        if unchanged or product.article in recorded:
            continue
        events.append(
            CatalogEvent(
                run_id=chunk.run_id,
                article=product.article,
                observed_at=chunk.observed_at,
                price_old=row.price,
                price_new=product.price,
                amount_old=row.amount,
                amount_new=product.amount,
                hidden_old=row.hidden,
                hidden_new=product.hidden,
            )
        )
        row.price = product.price
        row.amount = product.amount
        row.hidden = product.hidden

    # The models have no relationship between a product and its events, so the
    # ORM cannot tell that an event must be inserted after its product and the
    # order is not guaranteed. The products are therefore written first;
    # PostgreSQL enforces the foreign key from the events to the products.
    session.add_all(new_products)
    session.flush()
    session.add_all(events)
    return len(events)
