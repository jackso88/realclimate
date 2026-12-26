"""One scenario through every service: from the schedule to the dashboard.

Only what is outside the project is faked: Google Sheets, the CMS, Telegram,
SMTP and the clock of the scheduler.
"""

import pytest
from realclimate_contracts import topics

from tests.integration import cms_fake
from tests.integration.catalogue_support import (
    CORE_GROUP,
    DOWNLOADER_GROUP,
    current_csv,
    current_row,
    item,
    read_csv,
    sheet,
)
from tests.integration.kafka_support import (
    end_offsets,
    ensure_topics,
    records_since,
    skip_to_end,
    wait_until_consumed,
)
from tests.integration.support import wait_until

# Consumers that cms_services does not move past the records of earlier tests.
EARLIER_RECORDS = (
    (CORE_GROUP, topics.REFERENCE_DOWNLOADS),
    (CORE_GROUP, topics.CURRENT_DOWNLOADS),
    (DOWNLOADER_GROUP, topics.REFERENCE_SYNC_REQUESTS),
    (DOWNLOADER_GROUP, topics.REFERENCE_PIPELINE_COMPLETED),
    ("analytics-service", topics.CORE_PROCESS_RESULTS),
    ("telegram-notifications", topics.CORE_NOTIFICATIONS),
    ("email-notifications", topics.CORE_NOTIFICATIONS),
)
PRICE = "price : Цена"
AMOUNT = "amount : Количество"


class Chain:
    """Every service of the pipeline, apart from the scheduler."""

    def __init__(self, start_service, telegram, smtp) -> None:
        self.start_service = start_service
        self.telegram = telegram
        self.smtp = smtp
        self.started = []

    def start(self, module: str, env: dict | None = None, command=None):
        service = self.start_service(module, env, command)
        service.wait_for("Kafka consumer subscribed")
        self.started.append(service)
        return service

    def scheduled_run(self, time: str) -> str:
        """Let the real scheduler fire at a time and return the run it starts.

        Args:
            time: A full hour of a Monday, as ``HH``.
        """
        before = end_offsets(topics.REFERENCE_SYNC_REQUESTS)
        previous = f"{int(time) - 1:02d}:59:57"
        scheduler = self.start_service(
            "tests.integration.scheduler_clock",
            {
                "SCHEDULE_TIMEZONE": "Europe/Minsk",
                "FAKE_SCHEDULER_NOW": f"2026-12-21T{previous}+03:00",
            },
        )
        scheduler.wait_for("Published reference sync request")
        assert scheduler.terminate() == 0, scheduler.output()
        [request] = records_since(topics.REFERENCE_SYNC_REQUESTS, before)
        return request.correlation_id


@pytest.fixture
def chain(
    cms_services,
    make_database,
    start_db_service,
    start_core,
    start_service,
    fake_sheet,
    telegram,
    smtp,
):
    """Start the whole pipeline on a new database."""
    ensure_topics(topics.REFERENCE_SYNC_REQUESTS)
    for group, topic in EARLIER_RECORDS:
        skip_to_end(group, topic)

    chain = Chain(start_service, telegram, smtp)
    chain.started.append(start_db_service(make_database(migrated=True)))
    cms_services.limiter(
        RATE_LIMIT_GOOGLE_SHEETS_MIN_INTERVAL_MS="1",
        RATE_LIMIT_TELEGRAM_CHAT_MIN_INTERVAL_MS="1",
    )
    cms_services.auth()
    cms_services.downloader()
    cms_services.uploader()
    chain.started.append(start_core())
    chain.start("tests.integration.google_fake", fake_sheet.env)
    chain.start("app.analytics.consumer")
    chain.start(
        "app.notifications.bot.consumer",
        telegram.env,
        telegram.command("app.notifications.bot.consumer"),
    )
    chain.start("app.notifications.email.consumer", smtp.env)
    yield chain
    # Before cms_services moves the groups, their members have to be gone.
    for service in reversed(chain.started):
        service.stop()


def test_a_scheduled_sync_reaches_the_cms_the_channels_and_the_dashboard(
    chain, cms, cms_services, fake_sheet, start_dashboard, excluded_csv, monkeypatch
):
    accessory = item("X-9", kind="Аксессуары")

    def run(time: str, amount: str) -> str:
        row = item("A-1", price="110")
        row[2] = amount
        fake_sheet.show(sheet(row, accessory))
        return chain.scheduled_run(time)

    def delivered(run_id: str, count: int) -> None:
        """Wait until every consumer of the result is done with the run."""
        wait_until(
            lambda: cms_services.completions(run_id),
            timeout=90,
            message=f"The catalogue of {run_id} was not uploaded",
        )
        wait_until(
            lambda: len(chain.smtp.emails) == count,
            timeout=60,
            message="No email about the changes",
        )
        wait_until_consumed("analytics-service", topics.CORE_PROCESS_RESULTS)
        wait_until_consumed("telegram-notifications", topics.CORE_NOTIFICATIONS)
        wait_until_consumed(DOWNLOADER_GROUP, topics.REFERENCE_PIPELINE_COMPLETED)

    monkeypatch.setattr(cms_fake, "CSV", current_csv([current_row("A-1")]))
    first = run("09", amount="5")
    delivered(first, 1)

    [imported] = cms.imported
    [row] = read_csv(imported)
    # The core writes quantities as decimal numbers.
    assert (row[PRICE], row[AMOUNT]) == ("110.00", "5.0")

    # The CMS now exports what it imported; the supplier has sold three units.
    monkeypatch.setattr(cms_fake, "CSV", imported)
    second = run("10", amount="2")
    delivered(second, 2)

    [_, imported] = cms.imported
    [row] = read_csv(imported)
    assert (row[PRICE], row[AMOUNT]) == ("110.00", "2.0")
    assert cms.files == {}
    # The notifications topic holds the change reports and no failure.
    for run_id in (first, second):
        assert [m.command for m in cms_services.failures(run_id)] == [
            "detailed_changes"
        ]

    assert [m["X-Correlation-ID"] for m, _ in chain.smtp.emails] == [first, second]
    assert len(chain.telegram.messages) == 2
    assert all(t.startswith("Изменения каталога:") for t in chain.telegram.messages)

    dashboard = start_dashboard()
    sales = dashboard.get("/api/sales")
    assert (sales["total_units"], sales["total_revenue"]) == (3, 330)
    [product] = dashboard.get("/api/products")["items"]
    assert (product["article"], product["amount"], product["price"]) == ("A-1", 2, 110)
    download = dashboard.http.get("/api/exports/excluded")
    assert [r["нс-код"] for r in read_csv(download.content)] == ["X-9"]
    assert download.content == excluded_csv.read_bytes()

    # The next hour the sheet is the same: nothing reaches the CMS or the people.
    downloader = chain.started[2]
    assert downloader.module == "tests.integration.google_fake"
    unchanged = chain.scheduled_run("11")
    wait_until_consumed(DOWNLOADER_GROUP, topics.REFERENCE_SYNC_REQUESTS)
    assert "unchanged" in downloader.output()
    assert cms_services.downloads(unchanged) == []
    assert len(cms.imported) == len(chain.smtp.emails) == 2

    for service in [*chain.started, dashboard.service]:
        assert service.terminate() == 0, service.output()
