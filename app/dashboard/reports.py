"""Create PDF reports of the dashboard analytics and keep them on disk."""

import json
import logging
import re
import tempfile
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from string import Template
from threading import Lock
from typing import Any

from realclimate_contracts.analytics import (
    MAX_SCATTER_POINTS,
    AnalyticsFilter,
    ScatterQuery,
    SeasonalityQuery,
)

from app.dashboard.encoding import encode
from app.dashboard.exceptions import PdfRenderError, ReportBusyError
from app.dashboard.pdf import PdfRenderer
from app.messaging.db_client import DbClient

logger = logging.getLogger(__name__)
TEMPLATE_PATH = Path(__file__).parent / "templates" / "report.html"
REPORT_NAME_PATTERN = re.compile(r"^report-\d{8}-\d{6}(?:-\d+)?\.pdf$")
GRANULARITY_LABELS = {"day": "по дням", "week": "по неделям", "month": "по месяцам"}
LISTED_VALUES = 10
SCATTER_POINTS = 300


@dataclass(frozen=True)
class ReportFile:
    """A report stored on disk.

    Args:
        name: File name, also the identifier used to download it.
        size_bytes: Size of the PDF.
        created_at: When the report was created.
    """

    name: str
    size_bytes: int
    created_at: datetime


def format_date(value: date) -> str:
    """Format a date the way the page shows it."""
    return value.strftime("%d.%m.%Y")


def describe_values(label: str, values: list[str]) -> str:
    """Name the chosen values of a list filter, shortening long lists.

    Args:
        label: What the values are, for example ``Бренды``.
        values: The chosen values.

    Returns:
        A one-line description.
    """
    shown = ", ".join(values[:LISTED_VALUES])
    rest = len(values) - LISTED_VALUES
    return f"{label}: {shown}" + (f" и ещё {rest}" if rest > 0 else "")


def describe_filter(selection: AnalyticsFilter) -> list[str]:
    """Describe a slice of the history in words, one line per restriction.

    Args:
        selection: The slice used for the report.

    Returns:
        The lines for the report header; a single line when nothing is
        restricted.
    """
    lines = [f"Группировка: {GRANULARITY_LABELS[selection.granularity]}"]
    if selection.date_from and selection.date_to:
        lines.append(
            f"Период: с {format_date(selection.date_from)} "
            f"по {format_date(selection.date_to)}"
        )
    elif selection.date_from:
        lines.append(f"Период: с {format_date(selection.date_from)}")
    elif selection.date_to:
        lines.append(f"Период: по {format_date(selection.date_to)}")
    if selection.articles:
        lines.append(describe_values("Артикулы", selection.articles))
    if selection.brands:
        lines.append(describe_values("Бренды", selection.brands))
    if selection.categories:
        lines.append(describe_values("Папки каталога", selection.categories))
    if selection.price_min is not None or selection.price_max is not None:
        low = f"от {selection.price_min}" if selection.price_min is not None else ""
        high = f"до {selection.price_max}" if selection.price_max is not None else ""
        lines.append(f"Цена: {' '.join(part for part in (low, high) if part)}")
    if selection.in_stock_only:
        lines.append("Только товары в наличии")
    if selection.include_hidden:
        lines.append("Включая скрытые товары")
    if len(lines) == 1:
        lines.append("Без других ограничений")
    return lines


def embed_json(data: dict[str, Any]) -> str:
    """Serialize data for a ``<script type="application/json">`` element.

    Catalogue text is untrusted, so characters that could end the script
    element or start an HTML comment are written as escapes.

    Args:
        data: JSON-compatible report data.

    Returns:
        JSON text that is safe inside an HTML script element.
    """
    text = json.dumps(data, ensure_ascii=False)
    for character, escape in (
        ("<", "\\u003c"),
        (">", "\\u003e"),
        ("&", "\\u0026"),
        ("\u2028", "\\u2028"),
        ("\u2029", "\\u2029"),
    ):
        text = text.replace(character, escape)
    return text


class ReportService:
    """Build analytics reports as PDF files.

    The service asks the database service for the figures, writes a finished
    HTML page that carries them, and lets headless Chromium print that page. The
    figures travel inside the page, so nothing has to be fetched while it is
    rendered and a database failure is reported before the browser starts.

    Args:
        db_client: Client of the database service.
        renderer: Turns the page into a PDF.
        reports_dir: Folder where finished reports are kept.
        base_url: Address at which this server's own scripts and styles can be
            fetched by the browser.
        static_dir: Folder with the page files, checked for the charts library.
        clock: Source of the current local time; replaceable in tests.
    """

    def __init__(
        self,
        db_client: DbClient,
        renderer: PdfRenderer,
        reports_dir: Path,
        base_url: str,
        static_dir: Path,
        clock: Callable[[], datetime] = lambda: datetime.now().astimezone(),
    ) -> None:
        self.db_client = db_client
        self.renderer = renderer
        self.reports_dir = reports_dir
        self.base_url = base_url.rstrip("/")
        self.static_dir = static_dir
        self._clock = clock
        self._lock = Lock()

    def create(self, selection: AnalyticsFilter) -> ReportFile:
        """Create a report for a slice of the history.

        Only one report is built at a time, because each one starts a browser.

        Args:
            selection: The slice of the history to report on.

        Returns:
            The stored report.

        Raises:
            ReportBusyError: If another report is being built.
            PdfRenderError: If the charts library is missing or rendering
                fails.
            RetryableMessageError: If the database service is unavailable.
        """
        if not self._lock.acquire(blocking=False):
            raise ReportBusyError("A report is already being created")
        try:
            if not (self.static_dir / "vendor" / "chart.umd.js").is_file():
                raise PdfRenderError("The charts library is missing from the image")
            created_at = self._clock()
            page = self._page(self._gather(selection, created_at))
            destination = self._free_path(created_at)
            with tempfile.TemporaryDirectory(prefix="report-page-") as folder:
                source = Path(folder) / "report.html"
                source.write_text(page, encoding="utf-8")
                self.renderer.render(source.as_uri(), destination)
            logger.info("Created report %s", destination.name)
            return ReportFile(
                name=destination.name,
                size_bytes=destination.stat().st_size,
                created_at=created_at,
            )
        finally:
            self._lock.release()

    def path_of(self, name: str) -> Path | None:
        """Find a stored report by its name.

        Args:
            name: File name received from a client.

        Returns:
            The file path, or ``None`` when the name is not a report name or
            the file does not exist. Names are matched against a strict
            pattern, so a client can never reach another folder.
        """
        if not REPORT_NAME_PATTERN.fullmatch(name):
            return None
        path = self.reports_dir / name
        return path if path.is_file() else None

    def _gather(self, selection: AnalyticsFilter, created_at: datetime) -> dict:
        """Ask the database service for everything the report shows."""
        db = self.db_client
        return {
            "generated_at": created_at.strftime("%d.%m.%Y %H:%M"),
            "granularity": selection.granularity,
            "filters": describe_filter(selection),
            "products_count": db.analytics_filters().products_count,
            "sales": encode(db.analytics_sales_series(selection)),
            "prices": encode(db.analytics_price_series(selection)),
            "scatter": encode(
                db.analytics_price_vs_sales(
                    ScatterQuery(
                        filter=selection, limit=min(SCATTER_POINTS, MAX_SCATTER_POINTS)
                    )
                )
            ),
            "season_month": encode(
                db.analytics_seasonality(
                    SeasonalityQuery(filter=selection, kind="month")
                )
            ),
            "season_weekday": encode(
                db.analytics_seasonality(
                    SeasonalityQuery(filter=selection, kind="weekday")
                )
            ),
        }

    def _page(self, data: dict) -> str:
        """Fill the report template with the figures."""
        template = Template(TEMPLATE_PATH.read_text(encoding="utf-8"))
        return template.substitute(base=self.base_url, data=embed_json(data))

    def _free_path(self, created_at: datetime) -> Path:
        """Pick a file name that no earlier report uses."""
        self.reports_dir.mkdir(parents=True, exist_ok=True)
        stem = f"report-{created_at:%Y%m%d-%H%M%S}"
        path = self.reports_dir / f"{stem}.pdf"
        counter = 2
        while path.exists():
            path = self.reports_dir / f"{stem}-{counter}.pdf"
            counter += 1
        return path
