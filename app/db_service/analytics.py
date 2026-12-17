"""Analytics queries over the catalogue history, written with the SQLAlchemy ORM.

The history is a list of events, one for every moment a product appeared or
changed its price, stock or visibility. Sales are estimated from it: the shop
publishes stock, not orders, so the units sold are the drops in stock between
two snapshots. A rise in stock is a delivery and is not a sale, and the first
sighting of a product has no earlier state to compare with.

The database groups the events by day. Weeks and months are built from those
daily rows in Python, which keeps every query portable and the work small.
"""

from datetime import date, datetime, timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal
from statistics import StatisticsError, correlation
from typing import Any

from realclimate_contracts.analytics import (
    AnalyticsFilter,
    FilterOptions,
    PricePoint,
    PriceSalesScatter,
    PriceSeries,
    ProductsPage,
    ProductsQuery,
    ProductSummary,
    SalesPoint,
    SalesSeries,
    ScatterPoint,
    ScatterQuery,
    SeasonBucket,
    Seasonality,
    SeasonalityQuery,
)
from sqlalchemy import Date, and_, case, func, or_, select, type_coerce
from sqlalchemy.orm import Session
from sqlalchemy.sql.elements import ColumnElement

from app.db_service.tables import CatalogEvent, Product

UNIT_PLACES = Decimal("0.001")
MONEY_PLACES = Decimal("0.01")

EVENT_DAY = type_coerce(func.date(CatalogEvent.observed_at), Date)
# Units sold in one event: the stock that disappeared since the previous state.
UNITS_SOLD = case(
    (
        and_(
            CatalogEvent.is_new.is_(False),
            CatalogEvent.amount_old.is_not(None),
            CatalogEvent.amount_new.is_not(None),
            CatalogEvent.amount_old > CatalogEvent.amount_new,
        ),
        CatalogEvent.amount_old - CatalogEvent.amount_new,
    ),
    else_=0,
)
SALE_PRICE = func.coalesce(CatalogEvent.price_new, CatalogEvent.price_old, 0)


def _decimal(value: Any) -> Decimal:
    """Convert a database number to ``Decimal``; a missing value is zero."""
    if value is None:
        return Decimal(0)
    return value if isinstance(value, Decimal) else Decimal(str(value))


def _round(value: Decimal, places: Decimal) -> Decimal:
    return value.quantize(places, rounding=ROUND_HALF_UP)


def _aware(moment: datetime) -> datetime:
    """Treat a naive timestamp as UTC, as some databases drop the offset."""
    return moment if moment.tzinfo is not None else moment.replace(tzinfo=timezone.utc)


def _period_start(day: date, granularity: str) -> date:
    """Return the first day of the week or month that ``day`` belongs to."""
    if granularity == "week":
        return day - timedelta(days=day.weekday())
    if granularity == "month":
        return day.replace(day=1)
    return day


def _conditions(selection: AnalyticsFilter) -> list[ColumnElement[bool]]:
    """Turn a filter into conditions on the events joined with their products."""
    conditions: list[ColumnElement[bool]] = []
    if selection.date_from is not None:
        conditions.append(EVENT_DAY >= selection.date_from)
    if selection.date_to is not None:
        conditions.append(EVENT_DAY <= selection.date_to)
    if selection.articles:
        conditions.append(CatalogEvent.article.in_(selection.articles))
    if selection.brands:
        conditions.append(Product.brand.in_(selection.brands))
    if selection.categories:
        conditions.append(Product.category.in_(selection.categories))
    if selection.price_min is not None:
        conditions.append(CatalogEvent.price_new >= selection.price_min)
    if selection.price_max is not None:
        conditions.append(CatalogEvent.price_new <= selection.price_max)
    if selection.in_stock_only:
        conditions.append(CatalogEvent.amount_new > 0)
    if not selection.include_hidden:
        conditions.append(CatalogEvent.hidden_new.is_(False))
    return conditions


def _daily_sales(
    session: Session, selection: AnalyticsFilter
) -> list[tuple[date, Decimal, Decimal, int]]:
    """Sum the estimated sales of every day that had any.

    Returns:
        Rows of ``(day, units sold, revenue, number of sale events)``.
    """
    statement = (
        select(
            EVENT_DAY.label("day"),
            func.sum(UNITS_SOLD).label("units"),
            func.sum(UNITS_SOLD * SALE_PRICE).label("revenue"),
            func.count().label("events"),
        )
        .select_from(CatalogEvent)
        .join(Product, Product.article == CatalogEvent.article)
        .where(UNITS_SOLD > 0, *_conditions(selection))
        .group_by(EVENT_DAY)
        .order_by(EVENT_DAY)
    )
    return [
        (row.day, _decimal(row.units), _decimal(row.revenue), row.events)
        for row in session.execute(statement)
    ]


def _daily_prices(
    session: Session, selection: AnalyticsFilter
) -> list[tuple[date, Decimal, int, Decimal, Decimal]]:
    """Summarize the recorded prices of every day that has any.

    Returns:
        Rows of ``(day, sum of prices, number of prices, lowest, highest)``.
    """
    statement = (
        select(
            EVENT_DAY.label("day"),
            func.sum(CatalogEvent.price_new).label("total"),
            func.count(CatalogEvent.price_new).label("count"),
            func.min(CatalogEvent.price_new).label("lowest"),
            func.max(CatalogEvent.price_new).label("highest"),
        )
        .select_from(CatalogEvent)
        .join(Product, Product.article == CatalogEvent.article)
        .where(CatalogEvent.price_new.is_not(None), *_conditions(selection))
        .group_by(EVENT_DAY)
        .order_by(EVENT_DAY)
    )
    return [
        (
            row.day,
            _decimal(row.total),
            row.count,
            _decimal(row.lowest),
            _decimal(row.highest),
        )
        for row in session.execute(statement)
    ]


def sales_series(session: Session, selection: AnalyticsFilter) -> SalesSeries:
    """Estimate units sold and revenue for every period of a slice.

    Args:
        session: Open database session.
        selection: The slice of the history and the size of the periods.

    Returns:
        One point per period that had sales, in time order, with the totals.
    """
    periods: dict[date, list[Any]] = {}
    for day, units, revenue, events in _daily_sales(session, selection):
        period = periods.setdefault(
            _period_start(day, selection.granularity), [Decimal(0), Decimal(0), 0]
        )
        period[0] += units
        period[1] += revenue
        period[2] += events
    points = [
        SalesPoint(
            period=start,
            units_sold=_round(units, UNIT_PLACES),
            revenue=_round(revenue, MONEY_PLACES),
            events=events,
        )
        for start, (units, revenue, events) in sorted(periods.items())
    ]
    return SalesSeries(
        points=points,
        total_units=sum((point.units_sold for point in points), Decimal(0)),
        total_revenue=sum((point.revenue for point in points), Decimal(0)),
    )


def price_series(session: Session, selection: AnalyticsFilter) -> PriceSeries:
    """Summarize the recorded prices of every period of a slice.

    The average is taken over the recorded states, not over time: a price that
    stayed unchanged for a month appears once, at the day it was recorded.

    Args:
        session: Open database session.
        selection: The slice of the history and the size of the periods.

    Returns:
        One point per period that has a price, in time order.
    """
    periods: dict[date, list[Any]] = {}
    for day, total, count, lowest, highest in _daily_prices(session, selection):
        period = periods.setdefault(
            _period_start(day, selection.granularity),
            [Decimal(0), 0, lowest, highest],
        )
        period[0] += total
        period[1] += count
        period[2] = min(period[2], lowest)
        period[3] = max(period[3], highest)
    return PriceSeries(
        points=[
            PricePoint(
                period=start,
                avg_price=_round(total / count, MONEY_PLACES),
                min_price=_round(lowest, MONEY_PLACES),
                max_price=_round(highest, MONEY_PLACES),
                changes=count,
            )
            for start, (total, count, lowest, highest) in sorted(periods.items())
        ]
    )


def _correlation(points: list[ScatterPoint]) -> float | None:
    """Pearson correlation between price and units sold, if it is defined."""
    if len(points) < 3:
        return None
    prices = [float(point.avg_price) for point in points]
    units = [float(point.units_sold) for point in points]
    try:
        value = correlation(prices, units)
    except StatisticsError:
        return None
    return max(-1.0, min(1.0, value))


def price_vs_sales(session: Session, query: ScatterQuery) -> PriceSalesScatter:
    """Pair the average selling price of each product with its units sold.

    Args:
        session: Open database session.
        query: The slice of the history and the largest number of points.

    Returns:
        The best-selling products with their correlation coefficient.
    """
    units_total = func.sum(UNITS_SOLD)
    statement = (
        select(
            CatalogEvent.article,
            Product.name,
            units_total.label("units"),
            func.avg(CatalogEvent.price_new).label("price"),
        )
        .select_from(CatalogEvent)
        .join(Product, Product.article == CatalogEvent.article)
        .where(
            UNITS_SOLD > 0,
            CatalogEvent.price_new.is_not(None),
            *_conditions(query.filter),
        )
        .group_by(CatalogEvent.article, Product.name)
        .order_by(units_total.desc(), CatalogEvent.article)
        .limit(query.limit)
    )
    points = [
        ScatterPoint(
            article=row.article,
            name=row.name,
            avg_price=_round(_decimal(row.price), MONEY_PLACES),
            units_sold=_round(_decimal(row.units), UNIT_PLACES),
        )
        for row in session.execute(statement)
    ]
    return PriceSalesScatter(points=points, correlation=_correlation(points))


def seasonality(session: Session, query: SeasonalityQuery) -> Seasonality:
    """Group sales and prices by month of the year or by day of the week.

    Args:
        session: Open database session.
        query: The slice of the history and the kind of grouping.

    Returns:
        One bucket per month (1 to 12) or weekday (0 for Monday) with data.
    """

    def key_of(day: date) -> int:
        return day.month if query.kind == "month" else day.weekday()

    sales: dict[int, list[Any]] = {}
    for day, units, _revenue, events in _daily_sales(session, query.filter):
        bucket = sales.setdefault(key_of(day), [Decimal(0), 0])
        bucket[0] += units
        bucket[1] += events
    prices: dict[int, list[Any]] = {}
    for day, total, count, _lowest, _highest in _daily_prices(session, query.filter):
        bucket = prices.setdefault(key_of(day), [Decimal(0), 0])
        bucket[0] += total
        bucket[1] += count

    buckets = []
    for key in sorted(set(sales) | set(prices)):
        units, events = sales.get(key, [Decimal(0), 0])
        total, count = prices.get(key, [Decimal(0), 0])
        buckets.append(
            SeasonBucket(
                key=key,
                units_sold=_round(units, UNIT_PLACES),
                avg_price=_round(total / count, MONEY_PLACES) if count else None,
                events=events,
            )
        )
    return Seasonality(kind=query.kind, buckets=buckets)


def filter_options(session: Session) -> FilterOptions:
    """List what the dashboard may offer in its filters.

    Args:
        session: Open database session.

    Returns:
        Known brands and folders, the number of products and the extremes of
        the recorded times and prices.
    """
    brands = session.scalars(
        select(Product.brand)
        .where(Product.brand != "")
        .distinct()
        .order_by(Product.brand)
    )
    categories = session.scalars(
        select(Product.category)
        .where(Product.category != "")
        .distinct()
        .order_by(Product.category)
    )
    first, last, lowest, highest = session.execute(
        select(
            func.min(CatalogEvent.observed_at),
            func.max(CatalogEvent.observed_at),
            func.min(CatalogEvent.price_new),
            func.max(CatalogEvent.price_new),
        )
    ).one()
    return FilterOptions(
        brands=list(brands),
        categories=list(categories),
        products_count=session.scalar(select(func.count()).select_from(Product)) or 0,
        first_observed=_aware(first) if first else None,
        last_observed=_aware(last) if last else None,
        price_min=_decimal(lowest) if lowest is not None else None,
        price_max=_decimal(highest) if highest is not None else None,
    )


def products_page(session: Session, query: ProductsQuery) -> ProductsPage:
    """Return one page of the products with their latest state.

    Args:
        session: Open database session.
        query: Search text, brand, folder and the page to return.

    Returns:
        The page, ordered by article, and the number of matching products.
    """
    conditions: list[ColumnElement[bool]] = []
    if query.search:
        conditions.append(
            or_(
                Product.article.icontains(query.search, autoescape=True),
                Product.name.icontains(query.search, autoescape=True),
            )
        )
    if query.brand:
        conditions.append(Product.brand == query.brand)
    if query.category:
        conditions.append(Product.category == query.category)

    total = session.scalar(select(func.count()).select_from(Product).where(*conditions))
    rows = session.scalars(
        select(Product)
        .where(*conditions)
        .order_by(Product.article)
        .offset((query.page - 1) * query.page_size)
        .limit(query.page_size)
    )
    return ProductsPage(
        items=[
            ProductSummary(
                article=row.article,
                name=row.name,
                brand=row.brand,
                category=row.category,
                price=row.price,
                amount=row.amount,
                hidden=row.hidden,
                last_seen_at=_aware(row.last_seen_at),
            )
            for row in rows
        ],
        total=total or 0,
        page=query.page,
        page_size=query.page_size,
    )
