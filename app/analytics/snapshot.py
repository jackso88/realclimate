"""Turn the processed CMS catalogue CSV into catalogue snapshot chunks."""

import csv
import io
import logging
from datetime import datetime
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation

from pydantic import ValidationError
from realclimate_contracts.db import CatalogChunk, CatalogProduct

logger = logging.getLogger(__name__)

# Well below the contract's per-chunk maximum, so that even products with long
# names keep every message far from the Kafka size limit.
CHUNK_SIZE = 500
CSV_DELIMITER = ";"
PRICE_PLACES = Decimal("0.01")
AMOUNT_PLACES = Decimal("0.001")


def _column_key(header: str) -> str:
    """Return the short English key of a CMS column such as ``price : Цена``."""
    return header.split(":", 1)[0].strip()


def _parse_decimal(raw: str, places: Decimal) -> Decimal | None:
    """Parse a number from a CSV cell.

    Args:
        raw: Cell text; a decimal comma is accepted.
        places: Quantum the result is rounded to, for example ``0.01``.

    Returns:
        The rounded value, or ``None`` for an empty, malformed, negative or
        non-finite cell.
    """
    text = raw.strip().replace(",", ".")
    if not text:
        return None
    try:
        value = Decimal(text)
        if not value.is_finite() or value < 0:
            return None
        return value.quantize(places, rounding=ROUND_HALF_UP)
    except InvalidOperation:
        return None


def parse_catalogue_csv(content: bytes) -> list[CatalogProduct]:
    """Read the products of the processed catalogue CSV.

    The CSV is the CMS import format: semicolon separated, with column headers
    such as ``article : Артикул``. Only the short key before the colon is
    used, so the Russian captions may change. Rows without an article are
    skipped; when an article is listed twice the last row wins; cells that
    cannot be read as a number become ``None``.

    Args:
        content: CSV bytes, with or without a UTF-8 byte order mark.

    Returns:
        One product per distinct article, in the order of first appearance.

    Raises:
        ValueError: If the CSV has no article column.
    """
    reader = csv.DictReader(
        io.StringIO(content.decode("utf-8-sig"), newline=""),
        delimiter=CSV_DELIMITER,
    )
    columns = {_column_key(header): header for header in reader.fieldnames or []}
    if "article" not in columns:
        raise ValueError("The catalogue CSV has no article column")

    def cell(row: dict[str, str], key: str) -> str:
        header = columns.get(key)
        return (row.get(header) or "").strip() if header else ""

    products: dict[str, CatalogProduct] = {}
    skipped = 0
    for row in reader:
        article = cell(row, "article")
        if not article:
            skipped += 1
            continue
        try:
            products[article] = CatalogProduct(
                article=article,
                name=cell(row, "name"),
                brand=cell(row, "vendor"),
                category=cell(row, "folder"),
                price=_parse_decimal(cell(row, "price"), PRICE_PLACES),
                amount=_parse_decimal(cell(row, "amount"), AMOUNT_PLACES),
                hidden=cell(row, "hidden") == "1",
            )
        except ValidationError:
            skipped += 1
    if skipped:
        logger.warning("Skipped %d unusable catalogue rows", skipped)
    return list(products.values())


def build_chunks(
    run_id: str, observed_at: datetime, products: list[CatalogProduct]
) -> list[CatalogChunk]:
    """Split a snapshot into chunks that fit comfortably into Kafka messages.

    Args:
        run_id: Identifier of the pipeline run that produced the snapshot.
        observed_at: Timezone-aware time of the snapshot.
        products: Every product of the snapshot.

    Returns:
        The chunks in order; empty when there are no products.
    """
    count = -(-len(products) // CHUNK_SIZE)
    return [
        CatalogChunk(
            run_id=run_id,
            observed_at=observed_at,
            chunk_index=index,
            chunk_count=count,
            products=products[index * CHUNK_SIZE : (index + 1) * CHUNK_SIZE],
        )
        for index in range(count)
    ]
