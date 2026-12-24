"""uploader with admin_auth and rate_limiter against the fake CMS."""

import pytest
import requests

from app.uploader.exceptions import ImportQueueError
from app.uploader.models import Settings
from app.uploader.queue_processor import (
    upload_processed_content,
    wait_for_import_completion,
)
from tests.integration.cms_fake import ACCESS, API, IMPORT, Fault

CONTENT = "article : Артикул;price : Цена\r\nA-1;110.00\r\n".encode("utf-8-sig")


@pytest.fixture
def uploader(cms_services):
    cms_services.limiter()
    cms_services.auth()
    return cms_services.uploader()


def session_of(cms) -> requests.Session:
    session = requests.Session()
    cms.sessions.add("direct")
    session.cookies.set("sid", "direct")
    return session


def settings_of(cms) -> Settings:
    return Settings(cms_url=cms.origin + API, shop_id=3, ver_id=1, access=ACCESS)


def test_a_changed_catalogue_is_uploaded_imported_and_removed(
    cms, cms_services, uploader
):
    # An older finished import must not pass for the new one.
    cms.add_task(IMPORT, status="done")
    cms.task_polls = 1

    run = cms_services.upload(CONTENT)

    assert cms.imported == [CONTENT]
    assert cms.files == {}
    assert len(cms.calls("queue")) == 3  # Baseline, running, done.
    [completed] = cms_services.completions(run)
    assert completed.payload == {"reference_sha256": "b" * 64}
    assert cms_services.failures(run) == []


def test_a_result_without_changes_does_not_touch_the_cms(cms, cms_services, uploader):
    run = cms_services.upload(CONTENT, changes=())

    assert cms.requests == []
    assert cms_services.completions(run) == []


def test_a_failed_import_is_reported_and_the_file_removed(cms, cms_services, uploader):
    cms.import_error = 7

    run = cms_services.upload(CONTENT)

    [failure] = cms_services.failures(run)
    assert failure.payload["error_type"] == "ImportQueueError"
    assert "error code 7" in failure.payload["error"]
    assert cms.files == {}
    assert cms_services.completions(run) == []


@pytest.mark.parametrize(
    ("route", "fault", "error_type"),
    [
        ("upload", Fault(body="<html></html>"), "UploadResponseError"),
        ("import", Fault(400), "HTTPError"),
    ],
)
def test_a_cms_error_is_reported_and_not_retried(
    cms, cms_services, uploader, route, fault, error_type
):
    cms.fail(route, fault)

    run = cms_services.upload(CONTENT)

    [failure] = cms_services.failures(run)
    assert failure.payload["error_type"] == error_type
    assert cms_services.completions(run) == []
    assert "Retrying Kafka record" not in uploader.output()


def test_a_dropped_connection_is_retried_without_leftovers(cms, cms_services, uploader):
    cms.fail("import", Fault(0))

    run = cms_services.upload(CONTENT)

    assert len(cms.calls("upload")) == 2
    assert cms.imported == [CONTENT]
    assert cms.files == {}
    assert len(cms_services.completions(run)) == 1


def test_a_slow_upload_times_out(cms):
    cms.fail("upload", Fault(delay=1))

    with pytest.raises(requests.Timeout):
        upload_processed_content(
            session_of(cms), settings_of(cms), CONTENT, timeout=0.2
        )


def test_an_import_that_never_finishes_times_out(cms):
    cms.add_task(IMPORT, polls=1000)

    with pytest.raises(ImportQueueError, match="did not reach 'done'"):
        wait_for_import_completion(
            session_of(cms),
            settings_of(cms),
            0,
            wait_timeout=0.3,
            poll_interval=0.1,
        )


@pytest.mark.parametrize("expired_status", [403, 200])
def test_an_expired_session_is_replaced_before_the_upload(
    cms, cms_services, uploader, expired_status
):
    cms.expired_status = expired_status
    cms_services.upload(CONTENT)
    cms.expire_sessions()

    run = cms_services.upload(CONTENT)

    assert len(cms_services.completions(run)) == 1
    assert len(cms.calls("login")) == 2
    assert len(cms.calls("upload")) == 2
    assert cms_services.failures(run) == []
