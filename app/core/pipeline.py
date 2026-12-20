"""In-memory core catalogue processing pipeline."""

from app.core.clean_reference import process_rows
from app.core.merge_current import (
    format_merge_report,
    merge_records_into_current,
    parse_current_csv,
    serialize_current_csv,
)
from app.core.models import CorePipelineOutput
from app.core.source_io import parse_source_csv, serialize_excluded_csv


def decode_absent_articles(payload: dict) -> set[str]:
    """Restore the set of absent articles from a legacy Kafka payload.

    The state is stored in PostgreSQL now; this decoder remains only for the
    one-time import of the topic written by earlier versions.

    Args:
        payload: Dictionary of the form ``{"articles": [...]}``.

    Returns:
        The set of tracked article codes; empty when the payload has none.
    """
    return {str(article) for article in payload.get("articles", [])}


def process_catalogue(
    reference_csv: bytes,
    current_csv: bytes,
    absent_articles: set[str] | None = None,
) -> CorePipelineOutput:
    """Clean supplier rows, merge them into the current CMS export, and serialize.

    Args:
        reference_csv: Source spreadsheet rows serialized as CSV bytes.
        current_csv: Current CMS catalogue serialized as CSV bytes.
        absent_articles: Articles hidden by earlier runs because the
            supplier catalogue no longer listed them; ``None`` means none.

    Returns:
        Processed catalogue bytes, excluded-row CSV bytes, change summaries,
        and the updated absent-article state.

    Raises:
        SourceDataError: If the supplier CSV cannot be decoded or parsed.
        CurrentCatalogError: If the current CMS CSV cannot be parsed.
    """
    rows = parse_source_csv(reference_csv)
    process_result = process_rows(rows)
    header, current_rows = parse_current_csv(current_csv)
    merge_result = merge_records_into_current(
        process_result.kept,
        header,
        current_rows,
        excluded=process_result.excluded,
        absent_articles=absent_articles,
    )
    return CorePipelineOutput(
        processed_csv=serialize_current_csv(merge_result.header, merge_result.rows),
        excluded_csv=serialize_excluded_csv(process_result.excluded),
        detailed_changes=format_merge_report(merge_result),
        updated_absent_articles=merge_result.absent_articles,
    )
