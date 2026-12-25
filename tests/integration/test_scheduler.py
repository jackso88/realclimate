"""The weekday schedule, the published request and the heartbeat."""

import os
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import pytest
from apscheduler.schedulers.blocking import BlockingScheduler
from realclimate_contracts import topics

from app.scheduler import main as scheduler_main
from tests.integration.kafka_support import end_offsets, records_since, skip_to_end
from tests.integration.support import wait_until


@pytest.mark.parametrize("zone", ["Europe/Minsk", "Asia/Tokyo"])
def test_runs_hourly_from_9_to_17_on_weekdays(pipeline_topics, monkeypatch, zone):
    jobs = []

    class RecordingScheduler(BlockingScheduler):
        def start(self, *_args, **_kwargs):
            jobs.extend(self.get_jobs())

    monkeypatch.setattr(scheduler_main, "BlockingScheduler", RecordingScheduler)
    monkeypatch.setenv("SCHEDULE_TIMEZONE", zone)
    scheduler_main.main()

    [job] = jobs
    start = datetime(2026, 12, 21, tzinfo=ZoneInfo(zone))  # a Monday
    fired, previous, now = [], None, start
    while (moment := job.trigger.get_next_fire_time(previous, now)) < (
        start + timedelta(days=7)
    ):
        fired.append(moment)
        previous, now = moment, moment + timedelta(seconds=1)

    assert [(m.weekday(), m.hour, m.minute) for m in fired] == [
        (day, hour, 0) for day in range(5) for hour in range(9, 18)
    ]
    assert str(job.trigger.timezone) == zone
    assert (job.max_instances, job.coalesce, job.misfire_grace_time) == (1, True, 300)


def test_the_due_job_publishes_a_sync_request_and_heartbeats(
    catalogue_topics, start_service
):
    requests_start = end_offsets(topics.REFERENCE_SYNC_REQUESTS)
    heartbeats_start = end_offsets(topics.HEALTH_HEARTBEATS)
    service = start_service(
        "tests.integration.scheduler_clock",
        {
            "SCHEDULE_TIMEZONE": "Europe/Minsk",
            "FAKE_SCHEDULER_NOW": "2026-12-21T08:59:55+03:00",
        },
    )
    try:
        service.wait_for("Published reference sync request")

        [request] = records_since(topics.REFERENCE_SYNC_REQUESTS, requests_start)
        assert request.command == "sync_reference"
        assert request.payload == {"source": "scheduler"}
        assert request.correlation_id in service.output()

        def beats():
            return [
                record
                for record in records_since(topics.HEALTH_HEARTBEATS, heartbeats_start)
                if record.payload["service"] == "scheduler"
            ]

        wait_until(beats, message="The scheduler sent no heartbeat")
        assert service.terminate() == 0, service.output()
    finally:
        service.stop()
        # The downloader of another test must not act on this request.
        skip_to_end("reference-downloader-service", topics.REFERENCE_SYNC_REQUESTS)
