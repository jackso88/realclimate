"""The scheduler with a clock that starts at a chosen moment.

Run as ``python -m tests.integration.scheduler_clock``. The real service runs;
only the time APScheduler reads is shifted, so that it starts at
``FAKE_SCHEDULER_NOW`` (ISO 8601 with an offset) and then advances normally.
"""

import os
from datetime import datetime, timedelta

from apscheduler.executors import base as executors_base
from apscheduler.schedulers import base as schedulers_base

from app.scheduler import main as scheduler_main


def _shift_clock(start: datetime) -> None:
    offset: timedelta = start - datetime.now(start.tzinfo)

    class ShiftedDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime.now(tz) + offset

    schedulers_base.datetime = ShiftedDatetime
    executors_base.datetime = ShiftedDatetime


if __name__ == "__main__":
    _shift_clock(datetime.fromisoformat(os.environ["FAKE_SCHEDULER_NOW"]))
    scheduler_main.main()
