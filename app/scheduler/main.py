"""Weekday hourly daemon that triggers the catalogue workflow."""

import logging
from functools import partial

from apscheduler.schedulers.blocking import BlockingScheduler
from apscheduler.triggers.cron import CronTrigger

from app.scheduler.config import configure_logging, load_settings
from app.messaging.health import HeartbeatReporter
from app.messaging.kafka import KafkaBus
from app.messaging.shutdown import GracefulShutdown
from app.scheduler.producer import publish_reference_sync

logger = logging.getLogger(__name__)


def main() -> None:
    """Start the blocking scheduler for weekday catalogue updates.

    The job runs at minute zero of each hour from 09:00 through 17:00 in the
    configured timezone. It allows one active run and coalesces missed runs.
    """
    configure_logging()
    shutdown = GracefulShutdown().install()
    settings = load_settings()
    timezone = settings.timezone
    sync_job = partial(publish_reference_sync, settings=settings)
    scheduler = BlockingScheduler(timezone=timezone)
    scheduler.add_job(
        sync_job,
        CronTrigger(day_of_week="mon-fri", hour="9-17", minute=0, timezone=timezone),
        id="hourly-catalogue-run",
        max_instances=1,
        coalesce=True,
        misfire_grace_time=300,
    )
    logger.info("Scheduler active: weekdays 09:00–17:00 (%s)", timezone)
    bus = KafkaBus(settings.bootstrap_servers)
    heartbeat = HeartbeatReporter(bus, "scheduler")
    heartbeat.start()
    try:
        shutdown.run_interruptible(scheduler.start)
    finally:
        # Waits for a job that is running, then stops the scheduler.
        if scheduler.running:
            scheduler.shutdown()
        heartbeat.stop()
        shutdown.restore()


if __name__ == "__main__":
    main()
