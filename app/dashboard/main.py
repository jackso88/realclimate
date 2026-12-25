"""Entry point of the dashboard service."""

import logging

import uvicorn
from realclimate_contracts.topics import DB_RESPONSES

from app.dashboard.api import STATIC_DIR, create_app
from app.dashboard.config import configure_logging, load_settings
from app.dashboard.monitoring import (
    HeartbeatBoard,
    HeartbeatListener,
    LagReader,
    MonitoringService,
)
from app.dashboard.pdf import PdfRenderer
from app.dashboard.reports import ReportService
from app.messaging.db_client import DbClient
from app.messaging.kafka import KafkaBus
from app.messaging.reply_router import ReplyRouter
from app.messaging.shutdown import GracefulShutdown

logger = logging.getLogger(__name__)
DB_RESPONSE_GROUP = "dashboard-db-responses"


def main() -> None:
    """Start the heartbeat listener, the reply router and the HTTP server."""
    configure_logging()
    settings = load_settings()
    bus = KafkaBus(settings.bootstrap_servers)
    router = ReplyRouter(bus, DB_RESPONSES)
    board = HeartbeatBoard(
        settings.monitored_services,
        settings.heartbeat_timeout_seconds,
        settings.max_busy_seconds,
        settings.busy_limit_overrides,
    )
    listener = HeartbeatListener(bus.client_configuration, board)
    monitoring = MonitoringService(
        board,
        listener,
        LagReader(bus.client_configuration, settings.lag_groups),
        lag_cache_seconds=settings.lag_cache_seconds,
    )
    db_client = DbClient(
        router,
        response_group=DB_RESPONSE_GROUP,
        timeout=settings.db_timeout_seconds,
    )
    reports = ReportService(
        db_client,
        PdfRenderer(settings.chromium_binary, settings.pdf_timeout_seconds),
        settings.reports_dir,
        # The browser fetches the page's scripts from this very server.
        f"http://127.0.0.1:{settings.port}",
        STATIC_DIR,
    )
    app = create_app(db_client, monitoring, settings.excluded_csv_path, reports=reports)

    router.start()
    listener.start()
    try:
        logger.info("Dashboard listening on %s:%s", settings.host, settings.port)
        # uvicorn raises SIGTERM again after it has shut down. Without a handler
        # of ours that would end the process before the cleanup below.
        with GracefulShutdown():
            uvicorn.run(app, host=settings.host, port=settings.port, log_config=None)
    finally:
        listener.stop()
        router.stop()


if __name__ == "__main__":
    main()
