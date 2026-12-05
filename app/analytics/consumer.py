"""Kafka worker that records catalogue history from the core's results."""

import logging

from realclimate_contracts import Envelope
from realclimate_contracts.topics import CORE_PROCESS_RESULTS

from app.analytics.config import configure_logging, load_settings
from app.analytics.snapshot import build_chunks, parse_catalogue_csv
from app.messaging.db_client import DbClient
from app.messaging.exceptions import RetryableMessageError
from app.messaging.kafka import publish_failure, run_consumer
from app.messaging.payloads import decode_bytes

logger = logging.getLogger(__name__)

CONSUMER_GROUP = "analytics-service"
DB_RESPONSE_GROUP = "analytics-db-responses"


def handle_results(message: Envelope, bus, db_client: DbClient | None = None) -> None:
    """Record the catalogue state of one processed run in the history.

    The core publishes the processed catalogue only when a run changed
    something, so runs without changes are skipped. The snapshot is sent to the
    database service in chunks. Sending is idempotent, which is what makes it
    safe to repeat the whole message after a failure part way through.

    Args:
        message: Result event published by the core.
        bus: Kafka bus used to talk to the database service.
        db_client: Database service client; created from ``bus`` when omitted.

    Raises:
        RetryableMessageError: If the database service is unavailable, so the
            message is delivered again.
    """
    if message.command != "catalogue_processed":
        logger.debug("Ignoring %s event", message.command)
        return
    encoded = message.payload.get("processed_csv_gzip_base64")
    if not encoded:
        logger.info("The run changed nothing; there is nothing to record")
        return

    run_id = message.correlation_id or message.message_id
    try:
        products = parse_catalogue_csv(decode_bytes(encoded))
        chunks = build_chunks(run_id, message.created_at, products)
        client = db_client or DbClient(bus, response_group=DB_RESPONSE_GROUP)
        for chunk in chunks:
            client.ingest_catalog_chunk(chunk)
    except RetryableMessageError:
        logger.warning("Database service unavailable; run %s will be retried", run_id)
        raise
    except Exception as error:
        logger.exception("Recording the catalogue history failed run=%s", run_id)
        publish_failure(bus, "analytics", error, message.correlation_id)
        return
    logger.info(
        "Recorded catalogue snapshot run=%s products=%d chunks=%d",
        run_id,
        len(products),
        len(chunks),
    )


def main() -> None:
    """Run the analytics worker as a Kafka consumer of the core's results."""
    configure_logging()
    settings = load_settings()
    run_consumer(
        settings.bootstrap_servers,
        CORE_PROCESS_RESULTS,
        CONSUMER_GROUP,
        handle_results,
        service_name="analytics",
    )


if __name__ == "__main__":
    main()
