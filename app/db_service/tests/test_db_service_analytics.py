"""Tests for the analytics queries of the database service."""

from datetime import date, datetime, timezone
from decimal import Decimal

import pytest
from realclimate_contracts import Envelope
from realclimate_contracts.analytics import (
    ANALYTICS_FILTERS,
    ANALYTICS_PRODUCTS,
    ANALYTICS_SALES_SERIES,
    AnalyticsFilter,
    ProductsQuery,
    SalesSeries,
    ScatterQuery,
    SeasonalityQuery,
)
from realclimate_contracts.db import CatalogChunk, CatalogProduct
from realclimate_contracts.topics import DB_RESPONSES

from app.db_service import analytics, consumer, repository

# SQLite stores decimals as floats; PostgreSQL, used in production, does not.
pytestmark = pytest.mark.filterwarnings(
    "ignore:Dialect sqlite:sqlalchemy.exc.SAWarning"
)

MON = datetime(2026, 11, 30, 9, 0, tzinfo=timezone.utc)
TUE = datetime(2026, 12, 1, 9, 0, tzinfo=timezone.utc)
NEXT_TUE = datetime(2026, 12, 8, 9, 0, tzinfo=timezone.utc)
NEXT_WED = datetime(2026, 12, 9, 9, 0, tzinfo=timezone.utc)

INFO = {
    "A": ("Split A", "X", "C1"),
    "B": ("Split B", "Y", "C2"),
    "H": ("Hidden H", "X", "C1"),
    "P1": ("Product 1", "X", "C1"),
    "P2": ("Product 2", "X", "C1"),
    "P3": ("Product 3", "X", "C1"),
    "Z": ("Zero Z", "Y", "C2"),
}


def item(article, price, amount, hidden=False):
    name, brand, category = INFO[article]
    return CatalogProduct(
        article=article,
        name=name,
        brand=brand,
        category=category,
        price=Decimal(price),
        amount=Decimal(amount),
        hidden=hidden,
    )


def record(session_factory, at, run_id, *products):
    chunk = CatalogChunk(
        run_id=run_id,
        observed_at=at,
        chunk_index=0,
        chunk_count=1,
        products=list(products),
    )
    with session_factory.begin() as session:
        repository.ingest_catalog_chunk(session, chunk)


def ask(session_factory, query, argument=None):
    with session_factory.begin() as session:
        if argument is None:
            return query(session)
        return query(session, argument)


@pytest.fixture
def history(session_factory):
    """Four snapshots: A sells 3 then 2, B gets a delivery then sells 1.

    H is hidden and sells 1 at the second snapshot.
    """
    record(
        session_factory,
        MON,
        "r1",
        item("A", "100", "10"),
        item("B", "50", "4"),
        item("H", "10", "2", hidden=True),
    )
    record(
        session_factory,
        TUE,
        "r2",
        item("A", "100", "7"),
        item("H", "10", "1", hidden=True),
    )
    record(session_factory, NEXT_TUE, "r3", item("A", "90", "5"), item("B", "50", "6"))
    record(session_factory, NEXT_WED, "r4", item("B", "50", "5"))
    return session_factory


def sales(session_factory, **filters):
    series = ask(session_factory, analytics.sales_series, AnalyticsFilter(**filters))
    return [
        (point.period, point.units_sold, point.revenue, point.events)
        for point in series.points
    ]


def prices(session_factory, **filters):
    series = ask(session_factory, analytics.price_series, AnalyticsFilter(**filters))
    return [
        (point.period, point.avg_price, point.min_price, point.max_price, point.changes)
        for point in series.points
    ]


def test_sales_are_the_drops_in_stock_priced_at_the_moment(history):
    series = ask(history, analytics.sales_series, AnalyticsFilter())

    assert sales(history) == [
        (date(2026, 12, 1), Decimal("3"), Decimal("300"), 1),
        (date(2026, 12, 8), Decimal("2"), Decimal("180"), 1),
        (date(2026, 12, 9), Decimal("1"), Decimal("50"), 1),
    ]
    assert series.total_units == Decimal("6")
    assert series.total_revenue == Decimal("530")


def test_a_delivery_and_a_first_sighting_are_not_sales(history):
    days = [day for day, *_ in sales(history)]

    assert date(2026, 11, 30) not in days


def test_sales_can_be_grouped_by_week(history):
    assert sales(history, granularity="week") == [
        (date(2026, 11, 30), Decimal("3"), Decimal("300"), 1),
        (date(2026, 12, 7), Decimal("3"), Decimal("230"), 2),
    ]


def test_sales_can_be_grouped_by_month(history):
    assert sales(history, granularity="month") == [
        (date(2026, 12, 1), Decimal("6"), Decimal("530"), 3),
    ]


def test_hidden_products_are_left_out_unless_asked_for(history):
    included = sales(history, include_hidden=True)

    assert included[0] == (date(2026, 12, 1), Decimal("4"), Decimal("310"), 2)
    assert sales(history)[0][1] == Decimal("3")


def test_sales_can_be_limited_to_a_brand_a_category_or_an_article(history):
    only_b = [(date(2026, 12, 9), Decimal("1"), Decimal("50"), 1)]

    assert sales(history, brands=["Y"]) == only_b
    assert sales(history, categories=["C2"]) == only_b
    assert [row[1] for row in sales(history, articles=["A"])] == [3, 2]
    assert [row[1] for row in sales(history, brands=["X"])] == [3, 2]


def test_sales_can_be_limited_to_a_period(history):
    late = sales(history, date_from=date(2026, 12, 8))
    early = sales(history, date_to=date(2026, 12, 1))

    assert [row[0] for row in late] == [date(2026, 12, 8), date(2026, 12, 9)]
    assert [row[0] for row in early] == [date(2026, 12, 1)]


def test_sales_can_be_limited_to_a_price_range(history):
    expensive = sales(history, price_min=Decimal("95"))
    cheap = sales(history, price_max=Decimal("60"))

    assert [row[0] for row in expensive] == [date(2026, 12, 1)]
    assert [row[0] for row in cheap] == [date(2026, 12, 9)]


def test_only_in_stock_states_can_be_requested(session_factory):
    record(session_factory, MON, "r1", item("Z", "20", "2"))
    record(session_factory, TUE, "r2", item("Z", "20", "0"))

    assert [row[1] for row in sales(session_factory)] == [2]
    assert sales(session_factory, in_stock_only=True) == []


def test_the_price_history_summarizes_each_day(history):
    assert prices(history) == [
        (date(2026, 11, 30), Decimal("75"), Decimal("50"), Decimal("100"), 2),
        (date(2026, 12, 1), Decimal("100"), Decimal("100"), Decimal("100"), 1),
        (date(2026, 12, 8), Decimal("70"), Decimal("50"), Decimal("90"), 2),
        (date(2026, 12, 9), Decimal("50"), Decimal("50"), Decimal("50"), 1),
    ]


def test_the_price_history_of_one_article_follows_its_changes(history):
    rows = prices(history, articles=["A"])

    assert [(row[0], row[1]) for row in rows] == [
        (date(2026, 11, 30), Decimal("100")),
        (date(2026, 12, 1), Decimal("100")),
        (date(2026, 12, 8), Decimal("90")),
    ]


def test_prices_can_be_grouped_by_month(history):
    assert prices(history, granularity="month") == [
        (date(2026, 11, 1), Decimal("75"), Decimal("50"), Decimal("100"), 2),
        (date(2026, 12, 1), Decimal("72.5"), Decimal("50"), Decimal("100"), 4),
    ]


def test_price_against_sales_lists_the_best_sellers_first(history):
    scatter = ask(history, analytics.price_vs_sales, ScatterQuery())

    assert [(p.article, p.name) for p in scatter.points] == [
        ("A", "Split A"),
        ("B", "Split B"),
    ]
    assert [p.units_sold for p in scatter.points] == [Decimal("5"), Decimal("1")]
    assert [p.avg_price for p in scatter.points] == [Decimal("95"), Decimal("50")]
    assert scatter.correlation is None


def test_price_against_sales_respects_the_limit_and_the_filter(history):
    limited = ask(history, analytics.price_vs_sales, ScatterQuery(limit=1))
    only_y = ask(
        history,
        analytics.price_vs_sales,
        ScatterQuery(filter=AnalyticsFilter(brands=["Y"])),
    )

    assert [p.article for p in limited.points] == ["A"]
    assert [p.article for p in only_y.points] == ["B"]


@pytest.mark.parametrize(
    ("units", "expected"),
    [(("9", "8", "7"), 1.0), (("7", "8", "9"), -1.0)],
)
def test_the_correlation_follows_the_price_against_the_units(
    session_factory, units, expected
):
    products = [("P1", "10"), ("P2", "20"), ("P3", "30")]
    record(session_factory, MON, "r1", *(item(a, p, "10") for a, p in products))
    after = [item(a, p, left) for (a, p), left in zip(products, units)]
    record(session_factory, TUE, "r2", *after)

    scatter = ask(session_factory, analytics.price_vs_sales, ScatterQuery())

    assert scatter.correlation == pytest.approx(expected)


def test_seasonality_by_month_adds_up_the_periods_of_that_month(history):
    result = ask(history, analytics.seasonality, SeasonalityQuery(kind="month"))

    assert result.kind == "month"
    assert [(b.key, b.units_sold, b.avg_price, b.events) for b in result.buckets] == [
        (11, Decimal("0"), Decimal("75"), 0),
        (12, Decimal("6"), Decimal("72.5"), 3),
    ]


def test_seasonality_by_weekday_uses_monday_as_zero(history):
    result = ask(history, analytics.seasonality, SeasonalityQuery(kind="weekday"))

    assert [(b.key, b.units_sold, b.avg_price, b.events) for b in result.buckets] == [
        (0, Decimal("0"), Decimal("75"), 0),
        (1, Decimal("5"), Decimal("80"), 2),
        (2, Decimal("1"), Decimal("50"), 1),
    ]


def test_the_filter_options_describe_the_history(history):
    options = ask(history, analytics.filter_options)

    assert options.brands == ["X", "Y"]
    assert options.categories == ["C1", "C2"]
    assert options.products_count == 3
    assert options.first_observed == MON
    assert options.last_observed == NEXT_WED
    assert (options.price_min, options.price_max) == (Decimal("10"), Decimal("100"))


def products(session_factory, **query):
    page = ask(session_factory, analytics.products_page, ProductsQuery(**query))
    return page, [summary.article for summary in page.items]


def test_the_product_list_is_ordered_by_article(history):
    page, articles = products(history)

    assert articles == ["A", "B", "H"]
    assert (page.total, page.page, page.page_size) == (3, 1, 50)
    first = page.items[0]
    assert (first.name, first.brand, first.category) == ("Split A", "X", "C1")
    assert (first.price, first.amount, first.hidden) == (Decimal("90"), Decimal("5"), 0)
    assert first.last_seen_at == NEXT_TUE


def test_the_product_list_can_be_searched_and_filtered(history):
    assert products(history, search="split")[1] == ["A", "B"]
    assert products(history, search="hidden")[1] == ["H"]
    assert products(history, brand="X")[1] == ["A", "H"]
    assert products(history, category="C2")[1] == ["B"]


def test_wildcards_in_the_search_are_taken_literally(history):
    assert products(history, search="%")[1] == []
    assert products(history, search="_")[1] == []


def test_the_product_list_is_paged(history):
    first, first_articles = products(history, page=1, page_size=2)
    second, second_articles = products(history, page=2, page_size=2)

    assert (first_articles, second_articles) == (["A", "B"], ["H"])
    assert first.total == second.total == 3


def test_an_empty_history_answers_every_query_with_nothing(session_factory):
    series = ask(session_factory, analytics.sales_series, AnalyticsFilter())
    scatter = ask(session_factory, analytics.price_vs_sales, ScatterQuery())
    season = ask(session_factory, analytics.seasonality, SeasonalityQuery())
    options = ask(session_factory, analytics.filter_options)
    listing, _ = products(session_factory)

    assert (series.points, series.total_units, series.total_revenue) == ([], 0, 0)
    assert prices(session_factory) == []
    assert (scatter.points, scatter.correlation) == ([], None)
    assert season.buckets == []
    assert (options.brands, options.products_count) == ([], 0)
    assert (options.first_observed, options.price_min) == (None, None)
    assert (listing.items, listing.total) == ([], 0)


class FakeBus:
    def __init__(self):
        self.published = []

    def publish(self, topic, message, key=None):
        self.published.append((topic, message, key))


def request(session_factory, command, payload=None):
    bus = FakeBus()
    message = Envelope.create(
        command, payload, correlation_id="corr-1", reply_to=DB_RESPONSES
    )
    consumer.handle_request(message, bus, session_factory)
    (_, reply, _) = bus.published[0]
    return reply


def test_the_sales_command_answers_with_a_series(history):
    selection = AnalyticsFilter(granularity="month")

    reply = request(
        history, ANALYTICS_SALES_SERIES, selection.model_dump(mode="json")
    )

    assert reply.error is None
    series = SalesSeries.model_validate(reply.payload)
    assert [point.units_sold for point in series.points] == [Decimal("6")]


def test_the_filter_and_product_commands_answer_without_error(history):
    filters = request(history, ANALYTICS_FILTERS)
    listing = request(
        history, ANALYTICS_PRODUCTS, ProductsQuery(page_size=2).model_dump(mode="json")
    )

    assert filters.error is None
    assert filters.payload["brands"] == ["X", "Y"]
    assert listing.error is None
    assert len(listing.payload["items"]) == 2


def test_an_invalid_analytics_query_is_rejected(history):
    reply = request(history, ANALYTICS_SALES_SERIES, {"granularity": "year"})

    assert "Invalid analytics.sales_series payload" in reply.error
