"""downloader_current with admin_auth and rate_limiter against the fake CMS."""

import pytest
import requests

from app.downloader.current.exceptions import ExportNotReadyError, QueueResponseError
from app.downloader.current.models import Settings
from app.downloader.current.queue_processor import (
    download_latest_export_content,
    fetch_queue,
)
from app.messaging.payloads import decode_bytes
from app.messaging.retry import is_retryable_transport_error
from tests.integration.cms_fake import ACCESS, API, CSV, EXPORT, Fault

EXPIRED_SESSION_BUG = (
    "Known bug: admin_auth keeps serving a session the CMS has expired until "
    "the cache TTL ends"
)
RETRY_BUG = (
    "Known bug: a requests.Response with an error status is falsy, so "
    "is_retryable_transport_error never sees the status code"
)


@pytest.fixture
def downloader(cms_services):
    cms_services.limiter()
    cms_services.auth()
    return cms_services.downloader()


def session_of(cms) -> requests.Session:
    """A logged-in session for calling the downloader's functions directly."""
    session = requests.Session()
    cms.sessions.add("direct")
    session.cookies.set("sid", "direct")
    return session


def settings_of(cms) -> Settings:
    return Settings(cms_url=cms.origin + API, shop_id=3, ver_id=1, access=ACCESS)


def test_the_new_export_is_downloaded_and_removed(cms, cms_services, downloader):
    old = cms.add_task(EXPORT, status="done", data={"file": {"link": "/files/old.zip"}})
    cms.task_polls = 2  # Still running when the downloader looks first.

    run = cms_services.download()

    [event] = cms_services.downloads(run)
    assert decode_bytes(event.payload["current_csv_gzip_base64"]) == CSV
    assert event.payload["current_cron_num"] > old.queue_id
    assert event.payload["current_filename"] == "products.csv"
    assert cms.files == {}
    assert len(cms.calls("export")) == 1
    assert cms_services.failures(run) == []


def test_two_downloads_share_one_login(cms, cms_services, downloader):
    first = cms_services.download()
    second = cms_services.download()

    assert cms_services.downloads(first) and cms_services.downloads(second)
    assert len(cms.calls("login")) == 1


@pytest.mark.parametrize(
    ("route", "fault", "error_type"),
    [
        ("export", Fault(403), "HTTPError"),
        ("queue", Fault(body="<html></html>"), "QueueResponseError"),
        ("archive", Fault(body="not a zip"), "ExportArchiveError"),
        ("listing", Fault(body="<html></html>"), "AdminFileNotFoundError"),
    ],
)
def test_a_cms_error_is_reported_and_not_retried(
    cms, cms_services, downloader, route, fault, error_type
):
    cms.fail(route, fault)

    run = cms_services.download()

    [failure] = cms_services.failures(run)
    assert failure.payload["service"] == "downloader_current"
    assert failure.payload["error_type"] == error_type
    assert cms_services.downloads(run) == []
    assert "Retrying Kafka record" not in downloader.output()


def test_a_dropped_connection_is_retried(cms, cms_services, downloader):
    cms.fail("export", Fault(0))

    run = cms_services.download()

    assert len(cms_services.downloads(run)) == 1
    assert "Retrying Kafka record" in downloader.output()


@pytest.mark.xfail(strict=True, reason=RETRY_BUG)
@pytest.mark.parametrize("status", [429, 503])
def test_a_temporary_http_error_is_retried(cms, cms_services, downloader, status):
    cms.fail("export", Fault(status))

    run = cms_services.download()

    assert len(cms_services.downloads(run)) == 1


@pytest.mark.xfail(strict=True, reason=EXPIRED_SESSION_BUG)
@pytest.mark.parametrize("expired_status", [403, 200])
def test_an_expired_session_is_replaced(cms, cms_services, downloader, expired_status):
    cms.expired_status = expired_status
    assert cms_services.downloads(cms_services.download())
    cms.expire_sessions()
    cms_services.download()  # May fail, but has to drop the dead session.

    run = cms_services.download()

    assert len(cms_services.downloads(run)) == 1


def test_a_slow_cms_times_out_as_a_retryable_error(cms):
    cms.fail("queue", Fault(delay=1))

    with pytest.raises(requests.Timeout) as failure:
        fetch_queue(session_of(cms), settings_of(cms), timeout=0.2)

    assert is_retryable_transport_error(failure.value)


def test_a_failed_export_is_waited_for_until_the_deadline(cms):
    cms.add_task(EXPORT, status="done", error=1)

    with pytest.raises(ExportNotReadyError):
        download_latest_export_content(
            session_of(cms),
            settings_of(cms),
            after_cron_num=0,
            wait_timeout=0.3,
            poll_interval=0.1,
        )


def test_an_expired_session_shows_as_a_bad_queue_answer(cms):
    cms.expired_status = 200
    session = session_of(cms)
    cms.expire_sessions()

    with pytest.raises(QueueResponseError):
        fetch_queue(session, settings_of(cms))
