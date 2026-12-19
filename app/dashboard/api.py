"""HTTP API of the dashboard: analytics from the database service and monitoring."""

import logging
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Annotated, Any

from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import ValidationError
from realclimate_contracts.analytics import (
    MAX_PRODUCTS_PER_PAGE,
    MAX_SCATTER_POINTS,
    AnalyticsFilter,
    Granularity,
    ProductsQuery,
    ScatterQuery,
    SeasonalityQuery,
    SeasonKind,
)

from app.dashboard.encoding import encode
from app.dashboard.exceptions import ReportBusyError, ReportError
from app.dashboard.monitoring import MonitoringService
from app.dashboard.reports import ReportService
from app.messaging.db_client import DbClient
from app.messaging.exceptions import (
    MessagingError,
    RemoteServiceError,
    RetryableMessageError,
)

logger = logging.getLogger(__name__)
EXCLUDED_CSV_NAME = "for_zalivka_excluded.csv"
STATIC_DIR = Path(__file__).parent / "static"


def invalid_query(error: ValidationError) -> HTTPException:
    """Describe a rejected query as an HTTP 422 error.

    Args:
        error: Validation failure of the contract model built from the query.

    Returns:
        The exception to raise.
    """
    problems = [
        {"field": ".".join(str(part) for part in item["loc"]), "message": item["msg"]}
        for item in error.errors(include_url=False, include_context=False)
    ]
    return HTTPException(status_code=422, detail=problems)


def analytics_filter(
    date_from: date | None = None,
    date_to: date | None = None,
    article: Annotated[list[str] | None, Query()] = None,
    brand: Annotated[list[str] | None, Query()] = None,
    category: Annotated[list[str] | None, Query()] = None,
    price_min: Decimal | None = None,
    price_max: Decimal | None = None,
    in_stock_only: bool = False,
    include_hidden: bool = False,
    granularity: Granularity = "day",
) -> AnalyticsFilter:
    """Build the slice of the history from the query parameters.

    The list filters may be repeated (``?brand=A&brand=B``).

    Raises:
        HTTPException: With status 422 if the combination is invalid, for
            example when ``date_from`` is after ``date_to``.
    """
    try:
        return AnalyticsFilter(
            date_from=date_from,
            date_to=date_to,
            articles=article or [],
            brands=brand or [],
            categories=category or [],
            price_min=price_min,
            price_max=price_max,
            in_stock_only=in_stock_only,
            include_hidden=include_hidden,
            granularity=granularity,
        )
    except ValidationError as error:
        raise invalid_query(error) from error


SliceFilter = Annotated[AnalyticsFilter, Depends(analytics_filter)]


def create_app(
    db_client: DbClient,
    monitoring: MonitoringService,
    excluded_csv_path: Path,
    static_dir: Path | None = STATIC_DIR,
    reports: ReportService | None = None,
) -> FastAPI:
    """Build the dashboard application.

    The endpoints are plain functions, so FastAPI runs them in its thread pool
    and one slow answer from the database service does not block the others.

    Args:
        db_client: Client of the database service.
        monitoring: Source of the monitoring report.
        excluded_csv_path: Manual-review CSV that the core worker writes.
        static_dir: Folder with the dashboard page, served at ``/``; ``None``
            serves the API only.
        reports: Creates and stores PDF reports; without it the PDF endpoints
            are not offered.

    Returns:
        The configured application.
    """
    app = FastAPI(title="realclimate dashboard", docs_url="/api/docs")

    def failure(status: int, detail: str):
        return JSONResponse(status_code=status, content={"detail": detail})

    @app.exception_handler(RetryableMessageError)
    def on_unavailable(request: Request, error: RetryableMessageError) -> JSONResponse:
        logger.warning(
            "The database is unavailable for %s: %s", request.url.path, error
        )
        return failure(503, "The database is temporarily unavailable")

    @app.exception_handler(RemoteServiceError)
    def on_remote_error(request: Request, error: RemoteServiceError) -> JSONResponse:
        logger.error("The database service failed %s: %s", request.url.path, error)
        return failure(502, "The database service could not answer the query")

    @app.exception_handler(MessagingError)
    def on_messaging_error(request: Request, error: MessagingError) -> JSONResponse:
        logger.error("Messaging failed for %s: %s", request.url.path, error)
        return failure(503, "The message broker is unavailable")

    @app.exception_handler(ReportBusyError)
    def on_report_busy(request: Request, error: ReportBusyError) -> JSONResponse:
        return failure(429, "A report is already being created, try again shortly")

    @app.exception_handler(ReportError)
    def on_report_error(request: Request, error: ReportError) -> JSONResponse:
        logger.error("Creating a report failed: %s", error)
        return failure(500, "The PDF report could not be created")

    @app.get("/api/health")
    def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/api/filters")
    def filters() -> dict[str, Any]:
        """List the brands, folders and limits the filters can offer."""
        return encode(db_client.analytics_filters())

    @app.get("/api/products")
    def products(
        search: str = "",
        brand: str = "",
        category: str = "",
        page: Annotated[int, Query(ge=1)] = 1,
        page_size: Annotated[int, Query(ge=1, le=MAX_PRODUCTS_PER_PAGE)] = 50,
    ) -> dict[str, Any]:
        """Return one page of the product list."""
        try:
            query = ProductsQuery(
                search=search,
                brand=brand,
                category=category,
                page=page,
                page_size=page_size,
            )
        except ValidationError as error:
            raise invalid_query(error) from error
        return encode(db_client.analytics_products(query))

    @app.get("/api/sales")
    def sales(selection: SliceFilter) -> dict[str, Any]:
        """Return the estimated sales of every period of a slice."""
        return encode(db_client.analytics_sales_series(selection))

    @app.get("/api/prices")
    def prices(selection: SliceFilter) -> dict[str, Any]:
        """Return the recorded prices of every period of a slice."""
        return encode(db_client.analytics_price_series(selection))

    @app.get("/api/price-vs-sales")
    def price_vs_sales(
        selection: SliceFilter,
        limit: Annotated[int, Query(ge=1, le=MAX_SCATTER_POINTS)] = 300,
    ) -> dict[str, Any]:
        """Return price against sales of the best-selling products."""
        query = ScatterQuery(filter=selection, limit=limit)
        return encode(db_client.analytics_price_vs_sales(query))

    @app.get("/api/seasonality")
    def seasonality(
        selection: SliceFilter, kind: SeasonKind = "month"
    ) -> dict[str, Any]:
        """Return sales by month of the year or by day of the week."""
        query = SeasonalityQuery(filter=selection, kind=kind)
        return encode(db_client.analytics_seasonality(query))

    @app.get("/api/monitoring")
    def monitoring_report() -> dict[str, Any]:
        """Return service states from heartbeats and consumer group lag."""
        return encode(monitoring.report())

    @app.get("/api/exports/excluded")
    def excluded_csv() -> FileResponse:
        """Download the CSV of records the core left out of the last run."""
        if not excluded_csv_path.is_file():
            raise HTTPException(status_code=404, detail="The file does not exist yet")
        return FileResponse(
            excluded_csv_path, media_type="text/csv", filename=EXCLUDED_CSV_NAME
        )

    if reports is not None:

        @app.post("/api/exports/pdf", status_code=201)
        def create_pdf(selection: SliceFilter) -> dict[str, Any]:
            """Create a PDF report for a slice and keep it on disk."""
            report = reports.create(selection)
            return {
                "name": report.name,
                "size_bytes": report.size_bytes,
                "created_at": report.created_at.isoformat(),
                "url": f"/api/exports/pdf/{report.name}",
            }

        @app.get("/api/exports/pdf/{name}")
        def download_pdf(name: str) -> FileResponse:
            """Download a stored report."""
            path = reports.path_of(name)
            if path is None:
                raise HTTPException(status_code=404, detail="No such report")
            return FileResponse(path, media_type="application/pdf", filename=name)

    if static_dir is not None:
        # Mounted last: the API routes above take precedence over the files.
        app.mount("/", StaticFiles(directory=static_dir, html=True), name="page")
    return app
