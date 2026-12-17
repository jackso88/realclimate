"""Tests for the dashboard HTTP API with a database client on a fake bus."""

from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient
from realclimate_contracts import Envelope

from app.dashboard.api import EXCLUDED_CSV_NAME, create_app
from app.dashboard.models import MonitoringReport
from app.messaging.db_client import DbClient
from app.messaging.exceptions import (
    MessagingError,
    RemoteServiceError,
    RequestTimeoutError,
)

SEEN_AT = "2026-12-01T08:00:00+00:00"
ANSWERS = {
    "analytics.filters": {
        "brands": ["Haier"],
        "categories": ["Split"],
        "products_count": 3,
        "price_min": "100.50",
    },
    "analytics.products": {
        "items": [
            {
                "article": "A-1",
                "name": "Split",
                "price": "999.90",
                "amount": "2.000",
                "last_seen_at": SEEN_AT,
            }
        ],
        "total": 1,
        "page": 2,
        "page_size": 10,
    },
    "analytics.sales_series": {
        "points": [
            {
                "period": "2026-12-01",
                "units_sold": "3.000",
                "revenue": "2999.70",
                "events": 2,
            }
        ],
        "total_units": "3.000",
        "total_revenue": "2999.70",
    },
    "analytics.price_series": {
        "points": [
            {
                "period": "2026-12-01",
                "avg_price": "1000.00",
                "min_price": "990.00",
                "max_price": "1010.00",
                "changes": 2,
            }
        ]
    },
    "analytics.price_vs_sales": {
        "points": [
            {"article": "A-1", "name": "Split", "avg_price": "1000", "units_sold": "3"}
        ],
        "correlation": -0.5,
    },
    "analytics.seasonality": {
        "kind": "weekday",
        "buckets": [{"key": 2, "units_sold": "4", "events": 1}],
    },
}


class FakeBus:
    """Answer database commands from a table and record what was asked."""

    def __init__(self):
        self.calls = []
        self.failure = None

    def request(
        self,
        request_topic,
        response_topic,
        command,
        payload,
        *,
        timeout,
        response_group,
    ):
        self.calls.append((command, payload))
        if self.failure:
            raise self.failure
        return Envelope.create("response", ANSWERS[command])


class FakeMonitoring:
    def report(self):
        return MonitoringReport(
            generated_at=1.0, heartbeats_listening=True, services=[], lag=[]
        )


@pytest.fixture
def bus():
    return FakeBus()


@pytest.fixture
def excluded_csv(tmp_path):
    return tmp_path / "for_zalivka_excluded.csv"


@pytest.fixture
def client(bus, excluded_csv):
    db_client = DbClient(bus, response_group="test")
    app = create_app(db_client, FakeMonitoring(), excluded_csv)
    return TestClient(app)


def test_health_answers_without_the_database(client, bus):
    response = client.get("/api/health")

    assert response.json() == {"status": "ok"}
    assert bus.calls == []


def test_filters_return_numbers_instead_of_decimal_strings(client):
    body = client.get("/api/filters").json()

    assert body["brands"] == ["Haier"]
    assert body["products_count"] == 3
    assert body["price_min"] == 100.5
    assert body["first_observed"] is None


def test_products_pass_the_query_and_return_the_page(client, bus):
    response = client.get(
        "/api/products",
        params={"search": " split ", "brand": "Haier", "page": 2, "page_size": 10},
    )

    body = response.json()
    assert body["total"] == 1
    assert body["items"][0]["price"] == 999.9
    assert body["items"][0]["last_seen_at"] == SEEN_AT
    command, payload = bus.calls[0]
    assert command == "analytics.products"
    assert payload == {
        "search": "split",
        "brand": "Haier",
        "category": "",
        "page": 2,
        "page_size": 10,
    }


@pytest.mark.parametrize("params", [{"page": 0}, {"page_size": 101}, {"page": "x"}])
def test_products_reject_invalid_paging(client, bus, params):
    assert client.get("/api/products", params=params).status_code == 422
    assert bus.calls == []


def test_products_reject_text_that_the_contract_refuses(client, bus):
    response = client.get("/api/products", params={"search": "x" * 101})

    assert response.status_code == 422
    assert response.json()["detail"][0]["field"] == "search"
    assert bus.calls == []


def test_sales_build_the_whole_slice_from_the_query(client, bus):
    response = client.get(
        "/api/sales",
        params=[
            ("date_from", "2026-11-01"),
            ("date_to", "2026-12-01"),
            ("article", "A-1"),
            ("article", "A-2"),
            ("brand", "Haier"),
            ("category", "Split"),
            ("price_min", "100"),
            ("price_max", "2000.5"),
            ("in_stock_only", "true"),
            ("include_hidden", "true"),
            ("granularity", "week"),
        ],
    )

    body = response.json()
    assert body["total_units"] == 3.0
    assert body["points"][0] == {
        "period": "2026-12-01",
        "units_sold": 3.0,
        "revenue": 2999.7,
        "events": 2,
    }
    command, payload = bus.calls[0]
    assert command == "analytics.sales_series"
    assert payload["date_from"] == "2026-11-01"
    assert payload["articles"] == ["A-1", "A-2"]
    assert payload["brands"] == ["Haier"]
    assert payload["categories"] == ["Split"]
    assert payload["in_stock_only"] is True
    assert payload["include_hidden"] is True
    assert payload["granularity"] == "week"


def test_an_empty_query_means_the_unrestricted_daily_slice(client, bus):
    client.get("/api/sales")

    payload = bus.calls[0][1]
    assert payload["articles"] == []
    assert payload["date_from"] is None
    assert payload["granularity"] == "day"
    assert payload["include_hidden"] is False


@pytest.mark.parametrize(
    "params,field",
    [
        ({"date_from": "2026-12-02", "date_to": "2026-12-01"}, ""),
        ({"price_min": "10", "price_max": "5"}, ""),
        ({"granularity": "year"}, "granularity"),
        ({"date_from": "not-a-date"}, "date_from"),
    ],
)
def test_invalid_slices_are_rejected_before_asking_the_database(
    client, bus, params, field
):
    response = client.get("/api/prices", params=params)

    assert response.status_code == 422
    assert bus.calls == []


def test_slice_with_reversed_dates_explains_why(client):
    response = client.get(
        "/api/sales", params={"date_from": "2026-12-02", "date_to": "2026-12-01"}
    )

    assert "date_from" in response.json()["detail"][0]["message"]


def test_prices_return_the_series(client, bus):
    body = client.get("/api/prices", params={"granularity": "month"}).json()

    assert body["points"][0]["avg_price"] == 1000.0
    assert bus.calls[0][0] == "analytics.price_series"
    assert bus.calls[0][1]["granularity"] == "month"


def test_price_vs_sales_wraps_the_slice_with_the_limit(client, bus):
    body = client.get(
        "/api/price-vs-sales", params={"brand": "Haier", "limit": 20}
    ).json()

    assert body["correlation"] == -0.5
    command, payload = bus.calls[0]
    assert command == "analytics.price_vs_sales"
    assert payload["limit"] == 20
    assert payload["filter"]["brands"] == ["Haier"]


def test_price_vs_sales_rejects_a_limit_above_the_contract(client, bus):
    assert client.get("/api/price-vs-sales", params={"limit": 501}).status_code == 422
    assert bus.calls == []


def test_seasonality_passes_the_kind(client, bus):
    body = client.get("/api/seasonality", params={"kind": "weekday"}).json()

    assert body["kind"] == "weekday"
    assert body["buckets"][0]["avg_price"] is None
    assert bus.calls[0][1]["kind"] == "weekday"


def test_seasonality_rejects_unknown_kind(client):
    assert client.get("/api/seasonality", params={"kind": "year"}).status_code == 422


def test_monitoring_returns_the_report(client):
    body = client.get("/api/monitoring").json()

    assert body == {
        "generated_at": 1.0,
        "heartbeats_listening": True,
        "services": [],
        "lag": [],
    }


def test_excluded_csv_is_downloaded_with_a_fixed_name(client, excluded_csv):
    excluded_csv.write_text("article,reason\nA-1,Дубль артикула\n", encoding="utf-8")

    response = client.get("/api/exports/excluded")

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/csv")
    assert EXCLUDED_CSV_NAME in response.headers["content-disposition"]
    assert "Дубль артикула" in response.text


def test_missing_excluded_csv_is_a_404(client):
    assert client.get("/api/exports/excluded").status_code == 404


@pytest.mark.parametrize(
    "error,status",
    [
        (RequestTimeoutError("no answer"), 503),
        (RemoteServiceError("boom"), 502),
        (MessagingError("broker down"), 503),
    ],
)
def test_database_failures_become_gateway_errors(client, bus, error, status):
    bus.failure = error

    response = client.get("/api/filters")

    assert response.status_code == status
    assert "boom" not in response.text and "broker down" not in response.text


def test_database_outage_is_reported_as_unavailable(client, bus):
    bus.failure = RemoteServiceError("DB_BACKEND_UNAVAILABLE: connection refused")

    response = client.get("/api/filters")

    assert response.status_code == 503
    assert "connection refused" not in response.text
