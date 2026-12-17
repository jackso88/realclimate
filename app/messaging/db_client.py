"""Typed client for the database service's Kafka request/reply protocol."""

from collections.abc import Iterable
from typing import Any, Protocol

from pydantic import BaseModel
from realclimate_contracts import Envelope
from realclimate_contracts.analytics import (
    ANALYTICS_FILTERS,
    ANALYTICS_PRICE_SERIES,
    ANALYTICS_PRICE_VS_SALES,
    ANALYTICS_PRODUCTS,
    ANALYTICS_SALES_SERIES,
    ANALYTICS_SEASONALITY,
    AnalyticsFilter,
    FilterOptions,
    PriceSalesScatter,
    PriceSeries,
    ProductsPage,
    ProductsQuery,
    SalesSeries,
    ScatterQuery,
    Seasonality,
    SeasonalityQuery,
)
from realclimate_contracts.db import (
    ABSENT_ARTICLES_GET,
    ABSENT_ARTICLES_IMPORT_LEGACY,
    ABSENT_ARTICLES_REPLACE,
    CATALOG_INGEST,
    REFERENCE_SNAPSHOT_GET,
    REFERENCE_SNAPSHOT_SET,
    AbsentArticlesImportLegacy,
    AbsentArticlesReplace,
    AbsentArticlesState,
    CatalogChunk,
    ReferenceSnapshotSet,
    ReferenceSnapshotState,
)
from realclimate_contracts.topics import DB_REQUESTS, DB_RESPONSES

from app.messaging.exceptions import (
    RemoteServiceError,
    RequestTimeoutError,
    RetryableMessageError,
)

# Prefix of the error the database service returns when PostgreSQL fails.
DATABASE_UNAVAILABLE = "DB_BACKEND_UNAVAILABLE"
DEFAULT_TIMEOUT_SECONDS = 30.0


class RequestReplyBus(Protocol):
    """Anything that can send a request and wait for its correlated reply.

    ``KafkaBus`` is one implementation. ``ReplyRouter`` is another, for callers
    that make several requests at once.
    """

    def request(
        self,
        request_topic: str,
        response_topic: str,
        command: str,
        payload: dict,
        *,
        timeout: float,
        response_group: str,
    ) -> Envelope:
        """Publish a request and return the matching reply."""


class DbClient:
    """Run database commands by asking the database service over Kafka.

    Services never open a database connection. Every method sends one command
    to ``db.requests`` and waits for the correlated answer on ``db.responses``.
    A timeout or a database outage raises :class:`RetryableMessageError`, so the
    Kafka consumer redelivers the message that needed the answer.

    Args:
        bus: Kafka bus, or a reply router, used for the request/reply exchange.
        response_group: Consumer group of the answer subscription; it must be
            unique to the calling service.
        timeout: Longest wait for one answer, in seconds.
    """

    def __init__(
        self,
        bus: RequestReplyBus,
        *,
        response_group: str,
        timeout: float = DEFAULT_TIMEOUT_SECONDS,
    ) -> None:
        self.bus = bus
        self.response_group = response_group
        self.timeout = timeout

    def _call(self, command: str, payload: BaseModel | None = None) -> dict[str, Any]:
        """Send one command and return the payload of its answer.

        Args:
            command: Database command name.
            payload: Optional validated request body.

        Returns:
            The payload of the reply envelope.

        Raises:
            RetryableMessageError: If the service does not answer in time or
                reports that the database is unavailable.
            RemoteServiceError: If the service rejects the command otherwise.
        """
        body = payload.model_dump(mode="json") if payload is not None else {}
        try:
            response = self.bus.request(
                DB_REQUESTS,
                DB_RESPONSES,
                command,
                body,
                timeout=self.timeout,
                response_group=self.response_group,
            )
        except RequestTimeoutError as error:
            raise RetryableMessageError(
                f"The database service did not answer {command} in time"
            ) from error
        except RemoteServiceError as error:
            if DATABASE_UNAVAILABLE in str(error):
                raise RetryableMessageError(
                    f"The database service could not run {command}: {error}"
                ) from error
            raise
        return response.payload

    def get_absent_articles(self) -> AbsentArticlesState:
        """Read the articles hidden because the supplier dropped them.

        Returns:
            The tracked articles and whether the legacy Kafka import is done.
        """
        return AbsentArticlesState.model_validate(self._call(ABSENT_ARTICLES_GET))

    def replace_absent_articles(self, articles: Iterable[str]) -> None:
        """Replace the tracked absent articles with the given complete set.

        Args:
            articles: Every article that should be tracked afterwards.
        """
        self._call(
            ABSENT_ARTICLES_REPLACE, AbsentArticlesReplace(articles=list(articles))
        )

    def import_legacy_absent_articles(self, articles: Iterable[str]) -> None:
        """Store the state read from the old Kafka topic, once.

        Args:
            articles: Articles tracked by the Kafka-based state of earlier
                versions. The service ignores the call after the first import.
        """
        self._call(
            ABSENT_ARTICLES_IMPORT_LEGACY,
            AbsentArticlesImportLegacy(articles=list(articles)),
        )

    def get_reference_digest(self) -> str | None:
        """Read the fingerprint of the last fully processed reference CSV.

        Returns:
            The SHA-256 hex digest, or ``None`` when none is stored yet.
        """
        state = ReferenceSnapshotState.model_validate(
            self._call(REFERENCE_SNAPSHOT_GET)
        )
        return state.sha256

    def set_reference_digest(self, digest: str) -> None:
        """Store the fingerprint of a reference CSV the pipeline has processed.

        Args:
            digest: Lowercase hexadecimal SHA-256 of the reference CSV.

        Raises:
            pydantic.ValidationError: If the digest is not a SHA-256 hex string.
        """
        self._call(REFERENCE_SNAPSHOT_SET, ReferenceSnapshotSet(sha256=digest))

    def ingest_catalog_chunk(self, chunk: CatalogChunk) -> None:
        """Record one part of a catalogue snapshot in the analytics history.

        Args:
            chunk: The part of the snapshot to apply. Sending a chunk again
                records nothing new.
        """
        self._call(CATALOG_INGEST, chunk)

    def analytics_filters(self) -> FilterOptions:
        """Read what the dashboard may offer in its filters."""
        return FilterOptions.model_validate(self._call(ANALYTICS_FILTERS))

    def analytics_products(self, query: ProductsQuery) -> ProductsPage:
        """Read one page of the product list.

        Args:
            query: Search text, brand, folder and the page to return.
        """
        return ProductsPage.model_validate(self._call(ANALYTICS_PRODUCTS, query))

    def analytics_sales_series(self, selection: AnalyticsFilter) -> SalesSeries:
        """Read the estimated sales of every period of a slice.

        Args:
            selection: The slice of the history and the size of the periods.
        """
        payload = self._call(ANALYTICS_SALES_SERIES, selection)
        return SalesSeries.model_validate(payload)

    def analytics_price_series(self, selection: AnalyticsFilter) -> PriceSeries:
        """Read the recorded prices of every period of a slice.

        Args:
            selection: The slice of the history and the size of the periods.
        """
        payload = self._call(ANALYTICS_PRICE_SERIES, selection)
        return PriceSeries.model_validate(payload)

    def analytics_price_vs_sales(self, query: ScatterQuery) -> PriceSalesScatter:
        """Read the price against sales of the best-selling products.

        Args:
            query: The slice of the history and the largest number of points.
        """
        payload = self._call(ANALYTICS_PRICE_VS_SALES, query)
        return PriceSalesScatter.model_validate(payload)

    def analytics_seasonality(self, query: SeasonalityQuery) -> Seasonality:
        """Read sales grouped by month of the year or day of the week.

        Args:
            query: The slice of the history and the kind of grouping.
        """
        return Seasonality.model_validate(self._call(ANALYTICS_SEASONALITY, query))
