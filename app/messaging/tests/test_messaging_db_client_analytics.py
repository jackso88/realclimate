"""Tests for the analytics calls of the database service client."""

from datetime import date
from decimal import Decimal

import pytest
from realclimate_contracts.analytics import (
    ANALYTICS_FILTERS,
    ANALYTICS_PRICE_SERIES,
    ANALYTICS_PRICE_VS_SALES,
    ANALYTICS_PRODUCTS,
    ANALYTICS_SALES_SERIES,
    ANALYTICS_SEASONALITY,
    AnalyticsFilter,
    FilterOptions,
    PricePoint,
    PriceSalesScatter,
    PriceSeries,
    ProductsPage,
    ProductsQuery,
    SalesPoint,
    SalesSeries,
    ScatterQuery,
    Seasonality,
    SeasonalityQuery,
)

from app.messaging.exceptions import RequestTimeoutError, RetryableMessageError
from app.messaging.tests.test_messaging_db_client import FakeBus, make_client


def answer(model):
    return model.model_dump(mode="json")


def test_the_filter_options_are_read_without_a_payload():
    bus = FakeBus(answer(FilterOptions(brands=["X"], products_count=3)))

    options = make_client(bus).analytics_filters()

    (request,) = bus.requests
    assert request["command"] == ANALYTICS_FILTERS
    assert request["payload"] == {}
    assert (options.brands, options.products_count) == (["X"], 3)


def test_a_page_of_products_is_requested_with_its_query():
    page = ProductsPage(items=[], total=0, page=2, page_size=10)
    bus = FakeBus(answer(page))
    query = ProductsQuery(search="split", page=2, page_size=10)

    result = make_client(bus).analytics_products(query)

    (request,) = bus.requests
    assert request["command"] == ANALYTICS_PRODUCTS
    assert ProductsQuery.model_validate(request["payload"]) == query
    assert result == page


def test_the_sales_series_is_requested_with_its_filter():
    series = SalesSeries(
        points=[
            SalesPoint(
                period=date(2026, 12, 1),
                units_sold=Decimal("3"),
                revenue=Decimal("300"),
                events=1,
            )
        ],
        total_units=Decimal("3"),
        total_revenue=Decimal("300"),
    )
    bus = FakeBus(answer(series))
    selection = AnalyticsFilter(brands=["X"], granularity="week")

    result = make_client(bus).analytics_sales_series(selection)

    (request,) = bus.requests
    assert request["command"] == ANALYTICS_SALES_SERIES
    assert AnalyticsFilter.model_validate(request["payload"]) == selection
    assert result == series


def test_the_price_series_is_requested_with_its_filter():
    series = PriceSeries(
        points=[
            PricePoint(
                period=date(2026, 12, 1),
                avg_price=Decimal("10"),
                min_price=Decimal("9"),
                max_price=Decimal("11"),
                changes=2,
            )
        ]
    )
    bus = FakeBus(answer(series))

    result = make_client(bus).analytics_price_series(AnalyticsFilter())

    assert bus.requests[0]["command"] == ANALYTICS_PRICE_SERIES
    assert result == series


def test_the_scatter_and_the_seasonality_are_requested_with_their_queries():
    scatter_bus = FakeBus(answer(PriceSalesScatter(points=[], correlation=None)))
    season_bus = FakeBus(answer(Seasonality(kind="weekday", buckets=[])))

    scatter = make_client(scatter_bus).analytics_price_vs_sales(ScatterQuery(limit=5))
    season = make_client(season_bus).analytics_seasonality(
        SeasonalityQuery(kind="weekday")
    )

    assert scatter_bus.requests[0]["command"] == ANALYTICS_PRICE_VS_SALES
    assert scatter_bus.requests[0]["payload"]["limit"] == 5
    assert scatter.points == []
    assert season_bus.requests[0]["command"] == ANALYTICS_SEASONALITY
    assert season_bus.requests[0]["payload"]["kind"] == "weekday"
    assert season.kind == "weekday"


def test_a_timeout_while_reading_analytics_is_retryable():
    bus = FakeBus(error=RequestTimeoutError("no answer"))

    with pytest.raises(RetryableMessageError, match="did not answer"):
        make_client(bus).analytics_filters()
