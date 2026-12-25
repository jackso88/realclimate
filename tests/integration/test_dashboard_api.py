"""The dashboard's HTTP API over a real database service, Kafka and PostgreSQL.

All tests only read, so they share one database service and one dashboard.
"""

from concurrent.futures import ThreadPoolExecutor

import pytest


@pytest.fixture
def dashboard(shared_dashboard):
    """A dashboard over a database with a short sales history."""
    return shared_dashboard


def test_the_filters_offer_what_the_history_holds(dashboard):
    options = dashboard.get("/api/filters")

    assert options["brands"] == ["Daikin", "Midea"]
    assert options["categories"] == ["Multi", "Split"]
    assert options["products_count"] == 4
    assert (options["price_min"], options["price_max"]) == (50, 300)
    assert options["first_observed"].startswith("2026-01-05")
    assert options["last_observed"].startswith("2026-02-03")


def test_products_are_returned_page_by_page(dashboard):
    pages = [
        dashboard.get("/api/products", page=number, page_size=3) for number in (1, 2, 3)
    ]

    assert [[row["article"] for row in page["items"]] for page in pages] == [
        ["A-1", "B-2", "C-3"],
        ["H-4"],
        [],
    ]
    assert [page["total"] for page in pages] == [4, 4, 4]
    first = pages[0]["items"][0]
    assert (first["price"], first["amount"], first["hidden"]) == (110, 1, False)


@pytest.mark.parametrize(
    ("params", "articles"),
    [
        ({"search": "c-3"}, ["C-3"]),
        ({"search": "Канальный"}, ["C-3"]),
        # Wildcards of SQL are ordinary characters in the search box.
        ({"search": "%"}, []),
        ({"search": "_-1"}, []),
        ({"brand": "Daikin"}, ["A-1", "C-3"]),
        ({"category": "Split"}, ["A-1", "H-4"]),
        ({"brand": "Midea", "category": "Multi"}, ["B-2"]),
    ],
)
def test_products_are_filtered(dashboard, params, articles):
    page = dashboard.get("/api/products", **params)

    assert [row["article"] for row in page["items"]] == articles
    assert page["total"] == len(articles)


@pytest.mark.parametrize(
    ("params", "units", "revenue"),
    [
        ({}, 23, 4730),
        ({"include_hidden": True}, 28, 4980),
        ({"date_from": "2026-02-01"}, 11, 2730),
        ({"date_to": "2026-01-31"}, 12, 2000),
        ({"article": "A-1"}, 9, 930),
        ({"article": ["A-1", "B-2"]}, 13, 1730),
        ({"brand": "Daikin"}, 19, 3930),
        ({"category": "Multi"}, 14, 3800),
        ({"price_min": 150}, 14, 3800),
        ({"price_max": 150}, 9, 930),
        ({"in_stock_only": True}, 15, 2330),
        ({"brand": "Nobody"}, 0, 0),
    ],
)
def test_the_slice_limits_the_sales(dashboard, params, units, revenue):
    sales = dashboard.get("/api/sales", **params)

    assert (sales["total_units"], sales["total_revenue"]) == (units, revenue)


@pytest.mark.parametrize(
    ("granularity", "periods"),
    [
        ("day", ["2026-01-12", "2026-02-03"]),
        ("week", ["2026-01-12", "2026-02-02"]),
        ("month", ["2026-01-01", "2026-02-01"]),
    ],
)
def test_sales_are_grouped_into_periods(dashboard, granularity, periods):
    points = dashboard.get("/api/sales", granularity=granularity)["points"]

    assert [point["period"] for point in points] == periods
    assert [point["units_sold"] for point in points] == [12, 11]


def test_prices_scatter_and_seasonality(dashboard):
    prices = dashboard.get("/api/prices", article="A-1")["points"]
    assert [(p["period"], p["avg_price"]) for p in prices] == [
        ("2026-01-05", 100),
        ("2026-01-12", 100),
        ("2026-02-03", 110),
    ]

    scatter = dashboard.get("/api/price-vs-sales")
    assert [(p["article"], p["units_sold"]) for p in scatter["points"]] == [
        ("C-3", 10),
        ("A-1", 9),
        ("B-2", 4),
    ]
    assert -1 <= scatter["correlation"] <= 1
    assert len(dashboard.get("/api/price-vs-sales", limit=1)["points"]) == 1

    months = dashboard.get("/api/seasonality", kind="month")["buckets"]
    assert [(b["key"], b["units_sold"]) for b in months] == [(1, 12), (2, 11)]
    weekdays = dashboard.get("/api/seasonality", kind="weekday")["buckets"]
    assert [(b["key"], b["units_sold"]) for b in weekdays] == [(0, 12), (1, 11)]


@pytest.mark.parametrize(
    "path",
    [
        "/api/products?page=0",
        "/api/products?page_size=100000",
        "/api/sales?date_from=2026-02-01&date_to=2026-01-01",
        "/api/sales?granularity=year",
        "/api/seasonality?kind=hour",
        "/api/price-vs-sales?limit=0",
    ],
)
def test_an_invalid_query_is_rejected(dashboard, path):
    assert dashboard.http.get(path).status_code == 422


def test_parallel_requests_get_their_own_answers(dashboard):
    brands = ["Daikin", "Midea"] * 10

    with ThreadPoolExecutor(10) as pool:
        answers = list(
            pool.map(lambda brand: dashboard.get("/api/sales", brand=brand), brands)
        )

    assert [a["total_units"] for a in answers] == [19, 4] * 10
