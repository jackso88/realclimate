"""Pure row-cleaning operations for supplier catalogue data."""

from __future__ import annotations

from typing import Iterable, Optional

from app.core.models import ExcludedRecord, ProcessResult, ProductRecord
from app.core.utils import (
    REASON_DUPLICATE_ARTICLE,
    REASON_DUPLICATE_MODEL,
    REASON_UNRESOLVED_GROUP,
    category_exclusion_reason,
    map_category_to_folder,
    normalize_ws,
    parse_price,
    price_exclusion_reason,
)
from app.core.manual_included import MANUAL_INCLUDED


def _storable_price(price: Optional[float]) -> float:
    """Return a price that a kept ``ProductRecord`` can hold.

    Only used for manually included rows, which are kept even when their
    price is missing or invalid. ``ProductRecord`` requires a non-negative
    number, so such a price becomes ``0.0``, the catalogue's "not for sale"
    value: the merge step then hides the article (``hidden = 1``).

    Args:
        price: Parsed price; ``None`` when the source cell has no usable number.

    Returns:
        ``price`` when it is a non-negative number, otherwise ``0.0``.
    """
    if price is None or price < 0:
        return 0.0
    return price


def _article_key(code: str) -> str:
    """Return the form of an article in which two spellings compare equal.

    Args:
        code: A нс-код, already whitespace-normalized.

    Returns:
        The code folded to lower case, so ``НС-1`` and ``нс-1`` match.
    """
    return code.casefold()


def _excluded_from(record: ProductRecord, reason: str) -> ExcludedRecord:
    """Describe a kept-candidate record as an excluded row.

    Args:
        record: The record being dropped.
        reason: Why it is dropped.

    Returns:
        The row as it appears in the manual-review CSV.
    """
    return ExcludedRecord(
        code=record.code,
        model=record.model,
        availability=record.availability,
        retail_price=record.retail_price,
        dealer_price=record.dealer_price,
        series=record.series,
        brand=record.brand,
        type_=record.type_,
        reason=reason,
        category=record.category,
    )


def _drop_duplicate_articles(
    provisional: list[ProductRecord],
    excluded: list[ExcludedRecord],
    article_counts: dict[str, int],
) -> tuple[list[ProductRecord], list[ExcludedRecord]]:
    """Drop every record whose article occurs more than once in the sheet.

    An article is the identity of a product in the CMS, so a нс-код that the
    supplier lists twice cannot be trusted to mean either row: ALL rows that
    share it are dropped, the first one included. Spellings that differ only
    in letter case count as the same article.

    The count covers every row of the sheet, also rows that were already
    excluded for another reason: such a row keeps its original reason, but the
    clean row that shares its article is still dropped.

    An article listed in ``MANUAL_INCLUDED`` is the exception: its first row in
    the sheet is kept, because two products cannot share one article. Its other
    rows are dropped like any duplicate.

    Args:
        provisional: Records that passed every other check.
        excluded: The excluded-rows list so far; records dropped here are
            appended to it.
        article_counts: How many sheet rows carry each article (keyed by
            ``_article_key``), counting excluded rows too.

    Returns:
        ``(kept, excluded)``; each dropped record is appended to ``excluded``
        with reason ``REASON_DUPLICATE_ARTICLE``.
    """
    kept: list[ProductRecord] = []
    manual_kept: set[str] = set()
    for record in provisional:
        key = _article_key(record.code)
        if article_counts[key] <= 1:
            kept.append(record)
        elif record.code in MANUAL_INCLUDED and key not in manual_kept:
            manual_kept.add(key)
            kept.append(record)
        else:
            excluded.append(_excluded_from(record, REASON_DUPLICATE_ARTICLE))
    return kept, excluded


def _drop_duplicate_models(
    provisional: list[ProductRecord], excluded: list[ExcludedRecord]
) -> tuple[list[ProductRecord], list[ExcludedRecord]]:
    """Drop every record whose "Модель" repeats among the provisional kept set.

    A duplicated model is a data problem we don't try to resolve
    automatically — per the client's request, ALL rows sharing that
    model are excluded, not just the extras.

    Comparison is case-insensitive (whitespace-normalized, lower-
    cased), matching every other check in this pipeline.

    Articles listed in ``MANUAL_INCLUDED`` are never dropped here: they
    are kept whatever their model. Other rows that share their model are
    still excluded.

    Args:
        provisional: Records that passed every other check (type,
            series, price, resolvable category) and are otherwise
            ready to be kept.
        excluded: The excluded-rows list so far; records dropped here
            are appended to it (not replaced).

    Returns:
        ``(kept, excluded)`` — ``kept`` has the duplicate-model
        records removed; ``excluded`` has them appended, each with
        reason ``REASON_DUPLICATE_MODEL``.
    """
    model_counts: dict[str, int] = {}
    for record in provisional:
        key = record.model.lower()
        model_counts[key] = model_counts.get(key, 0) + 1

    kept: list[ProductRecord] = []
    for record in provisional:
        key = record.model.lower()
        if model_counts[key] > 1 and record.code not in MANUAL_INCLUDED:
            excluded.append(_excluded_from(record, REASON_DUPLICATE_MODEL))
        else:
            kept.append(record)

    return kept, excluded


def process_rows(rows: Iterable[tuple]) -> ProcessResult:
    """Run the full cleaning pipeline over already-loaded sheet rows.

    Articles listed in ``MANUAL_INCLUDED`` are kept whatever the reason
    they would otherwise be excluded for (category, price, unresolved
    group, duplicate model, duplicate article). Fields they cannot
    supply are filled with safe values: a missing or invalid price
    becomes ``0.0`` (the article is then hidden downstream) and an
    unresolved folder stays empty.

    Args:
        rows: Sheet rows (as returned by
            ``worksheet.iter_rows(values_only=True)``), NOT including
            the header row. Each row is expected to have at least 9
            columns in this order: нс-код, Модель, Наличие, Розница,
            Дилер, (unused), Серия, Бренд, Тип. Any columns beyond
            index 8 are ignored. A row with an empty нс-код is either
            a section-divider row (its "Модель"-position cell holds
            the new current category) or a blank spacer row.

    Returns:
        A ``ProcessResult`` with the kept records, the excluded
        records (each with a reason), and how many divider rows were
        skipped.
    """
    provisional: list[ProductRecord] = []
    excluded: list[ExcludedRecord] = []
    article_counts: dict[str, int] = {}
    skipped_divider_rows = 0
    current_category = ""

    for row in rows:
        code_raw = row[0]
        code = normalize_ws(code_raw)
        if code == "":
            # Section-divider / blank row — not a real product line.
            # If it carries text where "Модель" would be, it names
            # the category for every product row that follows.
            divider_text = normalize_ws(row[1])
            if divider_text:
                current_category = divider_text
            skipped_divider_rows += 1
            continue

        key = _article_key(code)
        article_counts[key] = article_counts.get(key, 0) + 1

        model = normalize_ws(row[1])
        availability = normalize_ws(row[2])
        retail_price = parse_price(row[3])
        dealer_price = parse_price(row[4])
        series = normalize_ws(row[6])
        brand = normalize_ws(row[7])
        type_value = row[8]
        type_normalized = normalize_ws(type_value)

        reason = category_exclusion_reason(type_value, series)
        if reason is None:
            reason = price_exclusion_reason(retail_price, dealer_price)

        # Resolved for every row, not only for rows without a reason: a
        # manually included row skips the exclusion below and still needs
        # its folder.
        folder = map_category_to_folder(current_category)
        if reason is None and folder is None:
            reason = REASON_UNRESOLVED_GROUP

        manually_included = code in MANUAL_INCLUDED
        if reason is not None and not manually_included:
            excluded.append(
                ExcludedRecord(
                    code=code,
                    model=model,
                    availability=availability,
                    retail_price=retail_price,
                    dealer_price=dealer_price,
                    series=series,
                    brand=brand,
                    type_=type_normalized,
                    reason=reason,
                    category=current_category,
                )
            )
            continue

        if manually_included:
            retail_price = _storable_price(retail_price)
            dealer_price = _storable_price(dealer_price)

        provisional.append(
            ProductRecord(
                code=code,
                model=model,
                availability=availability,
                retail_price=retail_price,  # type: ignore[arg-type]  # not None: reason would be set otherwise
                dealer_price=dealer_price,  # type: ignore[arg-type]
                series=series,
                brand=brand,
                type_=type_normalized,
                category=current_category,
                folder=folder or "",
            )
        )

    kept, excluded = _drop_duplicate_articles(provisional, excluded, article_counts)
    kept, excluded = _drop_duplicate_models(kept, excluded)

    return ProcessResult(
        kept=kept,
        excluded=excluded,
        skipped_divider_rows=skipped_divider_rows,
    )
