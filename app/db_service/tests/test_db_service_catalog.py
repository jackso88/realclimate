"""Tests for recording the catalogue history in the database service."""

from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest
from realclimate_contracts import Envelope
from realclimate_contracts.db import CATALOG_INGEST, CatalogChunk, CatalogProduct
from realclimate_contracts.topics import DB_RESPONSES
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from app.db_service import consumer, repository
from app.db_service.tables import Base, CatalogEvent, Product

# SQLite stores decimals as floats; PostgreSQL, used in production, does not.
pytestmark = pytest.mark.filterwarnings(
    "ignore:Dialect sqlite:sqlalchemy.exc.SAWarning"
)

DAY_1 = datetime(2026, 12, 1, 9, 0, tzinfo=timezone.utc)
DAY_2 = DAY_1 + timedelta(days=1)
DAY_3 = DAY_1 + timedelta(days=2)


class FakeBus:
    def __init__(self):
        self.published = []

    def publish(self, topic, message, key=None):
        self.published.append((topic, message, key))


def product(article="NC-1", **overrides):
    values = {
        "article": article,
        "name": "Split",
        "brand": "Electrolux",
        "category": "Splits",
        "price": Decimal("100.00"),
        "amount": Decimal("5.000"),
        "hidden": False,
    }
    values.update(overrides)
    return CatalogProduct(**values)


def make_chunk(*products, run_id="run-1", at=DAY_1):
    return CatalogChunk(
        run_id=run_id,
        observed_at=at,
        chunk_index=0,
        chunk_count=1,
        products=list(products),
    )


def ingest(session_factory, *products, run_id="run-1", at=DAY_1):
    with session_factory.begin() as session:
        chunk = make_chunk(*products, run_id=run_id, at=at)
        return repository.ingest_catalog_chunk(session, chunk)


def events(session_factory):
    with session_factory() as session:
        return list(session.scalars(select(CatalogEvent).order_by(CatalogEvent.id)))


def stored(session_factory, article="NC-1"):
    with session_factory() as session:
        return session.get(Product, article)


def naive(moment):
    return moment.replace(tzinfo=None)


def test_a_new_product_is_stored_with_an_initial_event(session_factory):
    assert ingest(session_factory, product()) == 1

    row = stored(session_factory)
    assert (row.name, row.brand, row.category) == ("Split", "Electrolux", "Splits")
    assert row.price == Decimal("100.00")
    assert row.amount == Decimal("5.000")
    assert row.hidden is False
    assert naive(row.first_seen_at) == naive(DAY_1)
    (event,) = events(session_factory)
    assert event.is_new is True
    assert (event.price_old, event.amount_old, event.hidden_old) == (None, None, None)
    assert event.price_new == Decimal("100.00")
    assert event.amount_new == Decimal("5.000")
    assert event.run_id == "run-1"


def test_a_changed_price_and_stock_are_recorded_with_old_and_new_values(
    session_factory,
):
    ingest(session_factory, product())

    count = ingest(
        session_factory,
        product(price=Decimal("110.00"), amount=Decimal("3.000")),
        run_id="run-2",
        at=DAY_2,
    )

    assert count == 1
    event = events(session_factory)[-1]
    assert event.is_new is False
    assert (event.price_old, event.price_new) == (Decimal("100"), Decimal("110"))
    assert (event.amount_old, event.amount_new) == (Decimal("5"), Decimal("3"))
    assert (event.hidden_old, event.hidden_new) == (False, False)
    row = stored(session_factory)
    assert (row.price, row.amount) == (Decimal("110"), Decimal("3"))


def test_a_hidden_flag_change_is_recorded(session_factory):
    ingest(session_factory, product())

    ingest(session_factory, product(hidden=True), run_id="run-2", at=DAY_2)

    event = events(session_factory)[-1]
    assert (event.hidden_old, event.hidden_new) == (False, True)
    assert stored(session_factory).hidden is True


def test_a_product_without_price_or_stock_is_tracked(session_factory):
    ingest(session_factory, product(price=None, amount=None))

    ingest(session_factory, product(price=Decimal("10.00")), run_id="run-2", at=DAY_2)

    event = events(session_factory)[-1]
    assert (event.price_old, event.price_new) == (None, Decimal("10"))


def test_an_unchanged_product_records_nothing_but_is_seen_again(session_factory):
    ingest(session_factory, product())

    assert ingest(session_factory, product(), run_id="run-2", at=DAY_2) == 0

    assert len(events(session_factory)) == 1
    assert naive(stored(session_factory).last_seen_at) == naive(DAY_2)
    assert naive(stored(session_factory).first_seen_at) == naive(DAY_1)


def test_delivering_a_chunk_twice_records_it_once(session_factory):
    assert ingest(session_factory, product()) == 1
    assert ingest(session_factory, product()) == 0

    assert len(events(session_factory)) == 1


def test_a_run_records_at_most_one_event_per_article(session_factory):
    ingest(session_factory, product())
    ingest(session_factory, product(price=Decimal("110.00")), run_id="run-2", at=DAY_2)

    count = ingest(
        session_factory, product(price=Decimal("120.00")), run_id="run-2", at=DAY_2
    )

    assert count == 0
    assert stored(session_factory).price == Decimal("110")
    assert len(events(session_factory)) == 2


def test_a_late_snapshot_cannot_roll_the_state_back(session_factory):
    ingest(session_factory, product(price=Decimal("110.00")), run_id="run-2", at=DAY_3)

    count = ingest(
        session_factory, product(price=Decimal("90.00")), run_id="run-3", at=DAY_2
    )

    assert count == 0
    assert stored(session_factory).price == Decimal("110")
    assert naive(stored(session_factory).last_seen_at) == naive(DAY_3)


def test_a_late_snapshot_cannot_roll_the_description_back(session_factory):
    ingest(session_factory, product(name="New name"), run_id="run-2", at=DAY_3)

    ingest(session_factory, product(name="Old name"), run_id="run-1", at=DAY_2)

    assert stored(session_factory).name == "New name"


def test_descriptive_attributes_are_refreshed_but_never_blanked(session_factory):
    ingest(session_factory, product(name="Old name"))

    ingest(
        session_factory,
        product(name="New name", brand="", category="Fresh category"),
        run_id="run-2",
        at=DAY_2,
    )

    row = stored(session_factory)
    assert row.name == "New name"
    assert row.brand == "Electrolux"
    assert row.category == "Fresh category"


def test_the_last_occurrence_of_an_article_in_a_chunk_wins(session_factory):
    count = ingest(
        session_factory,
        product(price=Decimal("1.00")),
        product(price=Decimal("2.00")),
    )

    assert count == 1
    assert stored(session_factory).price == Decimal("2")


def test_several_products_are_handled_together(session_factory):
    ingest(session_factory, product("A"), product("B"), product("C"))

    count = ingest(
        session_factory,
        product("A"),
        product("B", amount=Decimal("1.000")),
        product("D"),
        run_id="run-2",
        at=DAY_2,
    )

    assert count == 2
    changed = [(e.article, e.is_new) for e in events(session_factory)[3:]]
    assert sorted(changed) == [("B", False), ("D", True)]


def test_an_empty_chunk_records_nothing(session_factory):
    assert ingest(session_factory) == 0
    assert events(session_factory) == []


def test_the_command_stores_a_chunk_and_answers_without_error(session_factory):
    bus = FakeBus()
    chunk = make_chunk(product())
    request = Envelope.create(
        CATALOG_INGEST,
        chunk.model_dump(mode="json"),
        correlation_id="corr-1",
        reply_to=DB_RESPONSES,
    )

    consumer.handle_request(request, bus, session_factory)

    _, reply, _ = bus.published[0]
    assert reply.error is None
    assert stored(session_factory) is not None
    assert len(events(session_factory)) == 1


def test_the_command_rejects_a_malformed_chunk(session_factory):
    bus = FakeBus()
    request = Envelope.create(
        CATALOG_INGEST, {"run_id": ""}, correlation_id="corr-1", reply_to=DB_RESPONSES
    )

    consumer.handle_request(request, bus, session_factory)

    _, reply, _ = bus.published[0]
    assert "Invalid catalog.ingest payload" in reply.error
    assert events(session_factory) == []


def test_the_database_rejects_a_negative_price(session_factory):
    with pytest.raises(IntegrityError):
        with session_factory.begin() as session:
            session.add(
                Product(
                    article="NC-1",
                    price=Decimal("-1"),
                    first_seen_at=DAY_1,
                    last_seen_at=DAY_1,
                )
            )


def test_the_history_tables_follow_the_naming_convention():
    table = Base.metadata.tables["catalog_events"]

    assert "uq_catalog_events_run_id_article" in {c.name for c in table.constraints}
    assert {index.name for index in table.indexes} == {
        "ix_catalog_events_article_observed_at",
        "ix_catalog_events_observed_at",
    }
    products = Base.metadata.tables["products"]
    assert {index.name for index in products.indexes} == {
        "ix_products_brand",
        "ix_products_category",
    }
