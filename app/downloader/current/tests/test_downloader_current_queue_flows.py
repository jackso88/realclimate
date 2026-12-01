"""Additional edge-case tests for CMS export polling, parsing and cleanup."""

import json
from io import BytesIO
from unittest.mock import Mock
from zipfile import ZipFile

import pytest
import requests

from app.downloader.current import queue_processor
from app.downloader.current.models import Settings
from app.downloader.current.exceptions import (
    AdminFileNotFoundError,
    ExportArchiveError,
    ExportNotReadyError,
    QueueResponseError,
)
from app.downloader.current.queue_processor import (
    EXTRA_FIELDS,
    delete_archive_from_admin,
    download_latest_export_content,
    fetch_queue,
    find_latest_export_archive,
    get_latest_export_cron_num,
    start_product_export,
)

SETTINGS = Settings(
    ver_id=21,
    access="u%3Btest",
    shop_id=11,
    cms_url="https://cms.example/-/cms/v1/",
)


def item(number, link="/files/export.zip", **overrides):
    """Build one product export entry of the CMS queue response."""
    entry = {
        "queue_id": str(number),
        "status": "done",
        "error": "0",
        "code": "export_shop2_products",
        "data": {"file": {"filename": "export.zip", "link": link}},
    }
    entry.update(overrides)
    return entry


def queue_response(*items):
    """Return a mocked HTTP response carrying a queue document."""
    reply = Mock()
    reply.json.return_value = {"items": {"queues": list(items), "count_non_ready": 0}}
    reply.raise_for_status = Mock(side_effect=None)
    return reply


def zip_bytes(files):
    buffer = BytesIO()
    with ZipFile(buffer, "w") as archive:
        for name, content in files.items():
            archive.writestr(name, content)
    return buffer.getvalue()


def response(text="", content=b"", error=None):
    reply = Mock(text=text, content=content)
    reply.raise_for_status = Mock(side_effect=error)
    return reply


def test_entries_without_a_valid_id_or_a_link_are_skipped():
    queues = [
        {"queue_id": "1", "code": "export_shop2_products", "status": "done"},
        item("abc"),
        item(0),
        {"code": "export_shop2_products", "status": "done"},
        item(5),
    ]

    assert find_latest_export_archive(queues, SETTINGS)[0] == 5


def test_only_finished_error_free_product_exports_are_candidates():
    queues = [
        item(9, status="process"),
        item(8, error="1"),
        item(7, code="shop2_product_import"),
        item(6, link="/files/export.csv"),
        item(3),
    ]

    assert find_latest_export_archive(queues, SETTINGS)[0] == 3


def test_entries_with_empty_data_do_not_break_the_search():
    queues = [item(8, data=[]), item(7, data={"file": []}), item(4)]

    assert find_latest_export_archive(queues, SETTINGS)[0] == 4


def test_zip_links_with_query_strings_are_recognised():
    queues = [item(4, link="/files/export.ZIP?download=1")]

    number, url = find_latest_export_archive(queues, SETTINGS)

    assert number == 4
    assert url == "https://cms.example/files/export.ZIP?download=1"


def test_the_queue_is_read_from_the_v2_endpoint_of_the_shop():
    session = Mock()
    session.get.return_value = queue_response(item(8), item(12))

    assert get_latest_export_cron_num(session, SETTINGS) == 12

    args, kwargs = session.get.call_args
    params = dict(kwargs["params"])
    assert args == ("https://cms.example/-/cms/v2/cron-queue/list",)
    assert params == {
        "ver_id": "21",
        "access": "u;test",
        "module": "shop2",
        "mode": "products",
        "object_id": "11",
    }
    assert kwargs["headers"] == {"Accept": "application/json"}


def test_latest_number_counts_running_jobs_of_any_type():
    running_import = item(30, status="process", code="shop2_product_import")
    session = Mock()
    session.get.return_value = queue_response(item(8), running_import)

    assert get_latest_export_cron_num(session, SETTINGS) == 30


def test_latest_export_number_is_zero_for_an_empty_queue():
    session = Mock()
    session.get.return_value = queue_response()

    assert get_latest_export_cron_num(session, SETTINGS) == 0


def test_latest_export_number_propagates_http_errors():
    session = Mock()
    session.get.return_value = response(error=requests.HTTPError("503"))

    with pytest.raises(requests.HTTPError):
        get_latest_export_cron_num(session, SETTINGS)


def test_a_response_that_is_not_json_is_reported_clearly():
    reply = Mock()
    reply.raise_for_status.return_value = None
    reply.json.side_effect = ValueError("not json")
    session = Mock()
    session.get.return_value = reply

    with pytest.raises(QueueResponseError, match="items.queues"):
        fetch_queue(session, SETTINGS)


@pytest.mark.parametrize(
    "document",
    [{}, {"items": []}, {"items": {"queues": "x"}}, [1, 2]],
)
def test_a_response_with_an_unexpected_shape_is_reported_clearly(document):
    reply = Mock()
    reply.raise_for_status.return_value = None
    reply.json.return_value = document
    session = Mock()
    session.get.return_value = reply

    with pytest.raises(QueueResponseError):
        fetch_queue(session, SETTINGS)


def test_non_object_queue_entries_are_ignored():
    session = Mock()
    session.get.return_value = queue_response(item(3), "junk", None)

    assert fetch_queue(session, SETTINGS) == [item(3)]


def test_export_request_asks_for_a_semicolon_csv_including_hidden_items():
    session = Mock()
    session.post.return_value = response()

    start_product_export(session, SETTINGS)

    args, kwargs = session.post.call_args
    form = kwargs["data"]
    options = dict(pair for pair in form if pair[0].startswith("options["))
    assert args == ("https://cms.example/-/cms/v1/shop2/export/",)
    assert options["options[field_delim]"] == "semicolon"
    assert options["options[encoding]"] == "utf8-bom"
    assert options["options[ignore_hidden]"] == "-1"
    requested = [value for key, value in form if key == "extra_fields[]"]
    assert tuple(requested) == EXTRA_FIELDS


def test_export_request_propagates_http_errors():
    session = Mock()
    session.post.return_value = response(error=requests.HTTPError("500"))

    with pytest.raises(requests.HTTPError):
        start_product_export(session, SETTINGS)


def test_download_polls_until_a_newer_export_appears(current_no_sleep):
    archive = zip_bytes({"folder/export.csv": b"a;b\n"})
    session = Mock()
    session.get.side_effect = [
        queue_response(item(5)),
        queue_response(),
        queue_response(item(5), item(6)),
        response(content=archive),
    ]

    downloaded = download_latest_export_content(session, SETTINGS, after_cron_num=5)

    assert downloaded.cron_num == 6
    assert downloaded.filename == "export.csv"
    assert downloaded.archive_filename == "export.zip"
    assert downloaded.content == b"a;b\n"
    assert current_no_sleep == [5, 5]


def test_download_ignores_a_finished_export_that_is_still_running_elsewhere(
    current_no_sleep,
):
    archive = zip_bytes({"export.csv": b"a\n"})
    session = Mock()
    session.get.side_effect = [
        queue_response(item(5), item(6, status="process", data=[])),
        queue_response(item(5), item(6)),
        response(content=archive),
    ]

    downloaded = download_latest_export_content(session, SETTINGS, after_cron_num=5)

    assert downloaded.cron_num == 6
    assert current_no_sleep == [5]


def test_download_times_out_when_no_newer_export_appears(monkeypatch, current_no_sleep):
    clock = iter([0, 10_000])
    monkeypatch.setattr(queue_processor, "monotonic", lambda: next(clock))
    session = Mock()
    session.get.return_value = queue_response(item(5))

    with pytest.raises(ExportNotReadyError, match="cron #5"):
        download_latest_export_content(
            session, SETTINGS, after_cron_num=5, wait_timeout=30
        )


def test_download_rejects_a_response_that_is_not_a_zip(current_no_sleep):
    session = Mock()
    session.get.side_effect = [queue_response(item(6)), response(content=b"<html>")]

    with pytest.raises(ExportArchiveError, match="not a valid ZIP"):
        download_latest_export_content(session, SETTINGS, after_cron_num=5)


def test_download_rejects_a_zip_with_several_csv_files(current_no_sleep):
    archive = zip_bytes({"a.csv": b"1", "b.csv": b"2"})
    session = Mock()
    session.get.side_effect = [queue_response(item(6)), response(content=archive)]

    with pytest.raises(ExportArchiveError, match="found 2"):
        download_latest_export_content(session, SETTINGS, after_cron_num=5)


def file_listing(*records, raw=""):
    inputs = "".join(
        f"<input name='file_json' value='{json.dumps(record)}'>" for record in records
    )
    return response(f"<html>{raw}{inputs}</html>")


def test_delete_matches_the_archive_by_filename_and_removes_it():
    other = {"file_id": 1, "filename": "other.zip"}
    wanted = {"file_id": 2, "name": "x.zip"}
    session = Mock()
    session.get.side_effect = [file_listing(other, wanted), response()]

    file_id = delete_archive_from_admin(session, SETTINGS, "x.zip")

    assert file_id == "2"
    delete_call = session.get.call_args_list[1]
    params = dict(delete_call.kwargs["params"])
    assert params["act"] == "delete"
    assert params["object_id"] == "2"
    assert params["access"] == "u;test"


def test_delete_skips_unreadable_and_id_less_records():
    broken = "<input name='file_json' value='{broken'>"
    without_id = {"filename": "x.zip"}
    with_id = {"file_id": 8, "filename": "x.zip"}
    session = Mock()
    session.get.side_effect = [
        file_listing(without_id, with_id, raw=broken),
        response(),
    ]

    assert delete_archive_from_admin(session, SETTINGS, "x.zip") == "8"


def test_delete_fails_when_the_archive_is_not_listed():
    session = Mock()
    session.get.return_value = file_listing({"file_id": 1, "filename": "other.zip"})

    with pytest.raises(AdminFileNotFoundError, match="x.zip"):
        delete_archive_from_admin(session, SETTINGS, "x.zip")

    assert session.get.call_count == 1


def test_delete_propagates_http_errors_from_the_listing():
    session = Mock()
    session.get.return_value = response(error=requests.HTTPError("403"))

    with pytest.raises(requests.HTTPError):
        delete_archive_from_admin(session, SETTINGS, "x.zip")
