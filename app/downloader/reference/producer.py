"""Publish changed reference snapshots as Kafka events."""

import hashlib

from realclimate_contracts import Envelope
from realclimate_contracts.topics import REFERENCE_DOWNLOADS
from app.messaging.db_client import DbClient
from app.messaging.kafka import KafkaBus
from app.messaging.payloads import encode_bytes

DB_RESPONSE_GROUP = "downloader-reference-db-responses"


def publish_reference_if_changed(
    bus: KafkaBus,
    request: Envelope,
    content: bytes,
    db_client: DbClient | None = None,
) -> bool:
    """Publish a new reference snapshot only when its bytes have changed.

    Args:
        bus: Kafka producer; also carries the database service requests.
        request: Scheduled synchronization event carrying the pipeline ID.
        content: Serialized CSV bytes downloaded from Google Sheets.
        db_client: Database service client; created from ``bus`` when omitted.

    Returns:
        ``True`` when a changed snapshot was published, otherwise ``False``.

    Raises:
        RetryableMessageError: If the database service cannot be reached.
    """
    db_client = db_client or DbClient(bus, response_group=DB_RESPONSE_GROUP)
    digest = hashlib.sha256(content).hexdigest()
    if db_client.get_reference_digest() == digest:
        return False

    bus.publish(
        REFERENCE_DOWNLOADS,
        Envelope.create(
            "reference_downloaded",
            {
                "reference_sha256": digest,
                "reference_csv_gzip_base64": encode_bytes(content),
            },
            correlation_id=request.correlation_id,
        ),
        key=request.correlation_id,
    )
    return True


def checkpoint_completed_reference(
    bus: KafkaBus,
    completion_event: Envelope,
    db_client: DbClient | None = None,
) -> None:
    """Persist the reference digest after the full pipeline succeeds.

    Args:
        bus: Kafka bus that carries the database service requests.
        completion_event: Completion event containing a digest and correlation ID.
        db_client: Database service client; created from ``bus`` when omitted.

    Raises:
        ValueError: If the event is not a completion or carries no digest.
        RetryableMessageError: If the database service cannot be reached.
    """
    if completion_event.command != "pipeline_completed":
        raise ValueError(
            f"Unsupported reference completion command: {completion_event.command}"
        )
    digest = completion_event.payload.get("reference_sha256")
    if not isinstance(digest, str) or not digest:
        raise ValueError("Pipeline completion is missing reference_sha256")
    db_client = db_client or DbClient(bus, response_group=DB_RESPONSE_GROUP)
    db_client.set_reference_digest(digest)
