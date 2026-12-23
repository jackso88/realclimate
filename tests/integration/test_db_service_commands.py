"""Every command of the database service, sent through the real topics."""

from datetime import date
from decimal import Decimal

import pytest
from realclimate_contracts.analytics import (
    AnalyticsFilter,
    ProductsQuery,
    ScatterQuery,
    SeasonalityQuery,
)
from realclimate_contracts.topics import DB_REQUESTS, DB_RESPONSES

from app.messaging.exceptions import RemoteServiceError, RetryableMessageError
from tests.integration.db_support import chunk, events, moment, product, products


@pytest.fixture
def database(make_database, start_db_service) -> str:
    """A migrated database served by a running database worker."""
    url = make_database(migrated=True)
    start_db_service(url)
    return url


def ingest_history(db_client) -> None:
    """Record three snapshots with a sale, a delivery and a price change."""
    split = {"name": "Сплит-система A", "brand": "Daikin", "category": "Split"}
    multi = {"name": "Multi 100% B", "brand": "Midea", "category": "Multi"}
    db_client.ingest_catalog_chunk(
        chunk(
            "run-1",
            moment(3, 2),  # Monday
            product("A-1", "100", "10", **split),
            product("B-2", "200", "5", **multi),
            product("C-3", hidden=True),
        )
    )
    db_client.ingest_catalog_chunk(
        chunk(
            "run-2",
            moment(3, 3),  # Tuesday
            product("A-1", "100", "7", **split),
            product("B-2", "210", "9", **multi),
        )
    )
    db_client.ingest_catalog_chunk(
        chunk(
            "run-3",
            moment(4, 6),  # Monday
            product("A-1", "90", "2", **split),
            product("B-2", "210", "8", **multi),
        )
    )


def test_absent_articles_are_replaced_as_a_whole_set(database, db_client):
    assert db_client.get_absent_articles().articles == []
    # More than one DELETE chunk of the repository.
    many = [f"NC-{number:04d}" for number in range(2500)]

    db_client.replace_absent_articles(many + ["NC-0000"])
    assert db_client.get_absent_articles().articles == many

    db_client.replace_absent_articles(["NEW", "NC-0001"])
    assert db_client.get_absent_articles().articles == ["NC-0001", "NEW"]

    db_client.replace_absent_articles([])
    assert db_client.get_absent_articles().articles == []


def test_the_reference_snapshot_digest_is_stored_and_replaced(database, db_client):
    assert db_client.get_reference_digest() is None

    db_client.set_reference_digest("a" * 64)
    assert db_client.get_reference_digest() == "a" * 64

    db_client.set_reference_digest("b" * 64)
    assert db_client.get_reference_digest() == "b" * 64


def test_catalog_ingest_keeps_the_history_of_changes(database, db_client):
    ingest_history(db_client)

    history = [
        (e["run_id"], e["article"], e["is_new"], e["amount_old"], e["amount_new"])
        for e in events(database)
    ]
    assert history == [
        ("run-1", "A-1", True, None, 10),
        ("run-1", "B-2", True, None, 5),
        ("run-1", "C-3", True, None, None),
        ("run-2", "A-1", False, 10, 7),
        ("run-2", "B-2", False, 5, 9),
        ("run-3", "A-1", False, 7, 2),
        ("run-3", "B-2", False, 9, 8),
    ]
    stored = products(database)
    assert (stored["A-1"]["price"], stored["A-1"]["amount"]) == (90, 2)
    assert stored["A-1"]["first_seen_at"] == moment(3, 2)
    assert stored["A-1"]["last_seen_at"] == moment(4, 6)
    # A product missing from later snapshots keeps its last known state.
    assert stored["C-3"]["last_seen_at"] == moment(3, 2)


def test_the_filters_and_the_product_list(database, db_client):
    ingest_history(db_client)

    options = db_client.analytics_filters()
    page = db_client.analytics_products(ProductsQuery(page=2, page_size=2))
    # Case-insensitive search of non-Latin text, and a literal percent sign.
    cyrillic = db_client.analytics_products(ProductsQuery(search="СПЛИТ"))
    percent = db_client.analytics_products(ProductsQuery(search="%"))

    assert options.brands == ["Daikin", "Midea"]
    assert options.categories == ["Multi", "Split"]
    assert options.products_count == 3
    assert (options.first_observed, options.last_observed) == (
        moment(3, 2),
        moment(4, 6),
    )
    assert (options.price_min, options.price_max) == (90, 210)
    assert ([item.article for item in page.items], page.total) == (["C-3"], 3)
    assert [item.article for item in cyrillic.items] == ["A-1"]
    assert [item.article for item in percent.items] == ["B-2"]


def test_sales_and_price_series(database, db_client):
    ingest_history(db_client)

    daily = db_client.analytics_sales_series(AnalyticsFilter())
    monthly = db_client.analytics_sales_series(AnalyticsFilter(granularity="month"))
    april = db_client.analytics_sales_series(
        AnalyticsFilter(date_from=date(2026, 4, 1), brands=["Daikin"])
    )
    prices = db_client.analytics_price_series(AnalyticsFilter(granularity="month"))

    assert [(p.period, p.units_sold, p.revenue, p.events) for p in daily.points] == [
        (date(2026, 3, 3), 3, 300, 1),
        (date(2026, 4, 6), 6, 660, 2),
    ]
    assert [p.period for p in monthly.points] == [date(2026, 3, 1), date(2026, 4, 1)]
    assert (monthly.total_units, monthly.total_revenue) == (9, 960)
    assert (april.total_units, april.total_revenue) == (5, 450)
    assert [
        (p.avg_price, p.min_price, p.max_price, p.changes) for p in prices.points
    ] == [(Decimal("152.50"), 100, 210, 4), (150, 90, 210, 2)]


def test_price_against_sales_and_seasonality(database, db_client):
    ingest_history(db_client)

    scatter = db_client.analytics_price_vs_sales(ScatterQuery())
    months = db_client.analytics_seasonality(SeasonalityQuery(kind="month"))
    weekdays = db_client.analytics_seasonality(SeasonalityQuery(kind="weekday"))

    assert [(p.article, p.units_sold, p.avg_price) for p in scatter.points] == [
        ("A-1", 8, 95),
        ("B-2", 1, 210),
    ]
    assert scatter.correlation is None
    assert [(b.key, b.units_sold, b.avg_price) for b in months.buckets] == [
        (3, 3, Decimal("152.50")),
        (4, 6, 150),
    ]
    assert [(b.key, b.units_sold, b.avg_price) for b in weekdays.buckets] == [
        (0, 6, 150),
        (1, 3, 155),
    ]


def test_an_unknown_command_and_a_bad_payload_are_rejected(database, bus):
    def send(command: str, payload: dict) -> None:
        bus.request(
            DB_REQUESTS,
            DB_RESPONSES,
            command,
            payload,
            timeout=30,
            response_group="it-raw-db-responses",
        )

    with pytest.raises(RemoteServiceError, match="Unsupported database command"):
        send("products.drop", {})
    with pytest.raises(RemoteServiceError, match="Invalid reference_snapshot.set") as e:
        send("reference_snapshot.set", {"sha256": "not-a-digest"})
    assert "not-a-digest" not in str(e.value)


def test_a_database_failure_is_reported_as_retryable(
    make_database, start_db_service, db_client
):
    url = make_database()  # no tables, so every query fails
    service = start_db_service(url)

    with pytest.raises(RetryableMessageError, match="DB_BACKEND_UNAVAILABLE"):
        db_client.get_absent_articles()

    assert "Database command failed" in service.output()
