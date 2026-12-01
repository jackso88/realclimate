"""Tests for the uploader's URL, upload-response and queue helpers."""

import json

import pytest

from app.uploader import utils
from app.uploader.exceptions import ImportQueueError, UploadResponseError
from app.uploader.models import ImportQueueItem, Settings
from app.uploader.utils import (
    access_value,
    admin_url,
    ensure_import_succeeded,
    extract_uploaded_file_id,
    is_import_done,
    latest_cron_num,
    newest_task_after,
    parse_import_queue,
    queue_list_params,
    queue_list_url,
    random_query_value,
)


def make_settings(**overrides):
    values = {
        "ver_id": 1,
        "access": "u%3B123",
        "shop_id": 5,
        "cms_url": "https://cms.example/-/cms/v1",
    }
    values.update(overrides)
    return Settings(**values)


def file_input(**record):
    """Render the hidden input the CMS uses to describe an uploaded file."""
    return f"<input name='file_json' value='{json.dumps(record)}'>"


def entry(number, status="done", error="0", code="shop2_product_import"):
    """Build one entry of the CMS v2 queue response."""
    return {
        "queue_id": str(number),
        "status": status,
        "error": error,
        "code": code,
    }


def test_admin_url_joins_the_endpoint_to_the_base_url():
    url = admin_url(make_settings(), "file/")

    assert url == "https://cms.example/-/cms/v1/file/"


def test_admin_url_normalizes_slashes_at_the_boundary():
    settings = make_settings(cms_url="https://cms.example/-/cms/v1/")

    assert admin_url(settings, "/shop2/") == "https://cms.example/-/cms/v1/shop2/"


def test_access_value_is_decoded_exactly_once():
    assert access_value(make_settings(access="u%3B123")) == "u;123"
    assert access_value(make_settings(access="u%253B123")) == "u%3B123"


def test_queue_url_points_at_the_v2_endpoint_of_the_site():
    assert queue_list_url(make_settings()) == (
        "https://cms.example/-/cms/v2/cron-queue/list"
    )


def test_queue_params_select_the_product_queue_of_the_shop():
    params = queue_list_params(make_settings())

    assert dict(params) == {
        "ver_id": "1",
        "access": "u;123",
        "module": "shop2",
        "mode": "products",
        "object_id": "5",
    }


@pytest.mark.parametrize(("raw", "expected"), [(0, "1000"), (8999, "9999")])
def test_random_query_value_spans_four_digits(monkeypatch, raw, expected):
    requested = []

    def fake_randbelow(limit):
        requested.append(limit)
        return raw

    monkeypatch.setattr(utils.secrets, "randbelow", fake_randbelow)

    assert random_query_value() == expected
    assert requested == [9000]


def test_extract_uploaded_file_id_matches_the_filename():
    html = file_input(file_id=77, filename="processed.csv", name="processed")

    assert extract_uploaded_file_id(html, "processed.csv") == "77"


def test_extract_uploaded_file_id_also_matches_the_name_without_extension():
    html = file_input(file_id="88", name="processed")

    assert extract_uploaded_file_id(html, "processed.csv") == "88"


def test_extract_uploaded_file_id_picks_the_matching_record():
    html = file_input(file_id=1, filename="other.csv") + file_input(
        file_id=2, filename="processed.csv"
    )

    assert extract_uploaded_file_id(html, "processed.csv") == "2"


def test_extract_uploaded_file_id_ignores_unreadable_records():
    html = "<input name='file_json' value='{broken'>" + file_input(
        file_id=5, filename="processed.csv"
    )

    assert extract_uploaded_file_id(html, "processed.csv") == "5"


def test_extract_uploaded_file_id_skips_records_without_an_id():
    html = file_input(filename="processed.csv") + file_input(
        file_id=9, filename="processed.csv"
    )

    assert extract_uploaded_file_id(html, "processed.csv") == "9"


def test_extract_uploaded_file_id_fails_when_nothing_matches():
    html = file_input(file_id=1, filename="other.csv")

    with pytest.raises(UploadResponseError, match="processed.csv"):
        extract_uploaded_file_id(html, "processed.csv")


def test_parse_import_queue_reads_numbers_statuses_and_errors():
    queues = [entry(7), entry(8, "process"), entry(9, "error", error="2")]

    assert parse_import_queue(queues) == [
        ImportQueueItem(cron_num=7, status="done"),
        ImportQueueItem(cron_num=8, status="process"),
        ImportQueueItem(cron_num=9, status="error", error=2),
    ]


def test_parse_import_queue_skips_other_kinds_of_tasks():
    queues = [entry(7, code="export_shop2_products"), entry(8)]

    assert parse_import_queue(queues) == [ImportQueueItem(cron_num=8, status="done")]


@pytest.mark.parametrize("empty_error", [None, "", 0, "0"])
def test_parse_import_queue_treats_a_missing_error_as_no_error(empty_error):
    task = parse_import_queue([entry(7, error=empty_error)])[0]

    assert task.error == 0


def test_parse_import_queue_skips_incomplete_and_malformed_entries():
    queues = [
        {"code": "shop2_product_import", "status": "done"},
        entry("abc"),
        entry(0),
        entry(3, error="-1"),
        entry(4, error="oops"),
        "junk",
        None,
        entry(5),
    ]

    assert parse_import_queue(queues) == [ImportQueueItem(cron_num=5, status="done")]


def test_parse_import_queue_tolerates_a_missing_status():
    task = parse_import_queue([entry(7, status=None)])[0]

    assert task.status == ""


def test_latest_cron_num_is_the_highest_import_number():
    queues = [entry(3), entry(11), entry(9), entry(50, code="export_shop2_products")]

    assert latest_cron_num(queues) == 11


def test_latest_cron_num_is_zero_for_an_empty_queue():
    assert latest_cron_num([]) == 0


def test_newest_task_after_returns_the_highest_newer_task():
    queues = [entry(5), entry(8, "process"), entry(7, "new")]

    assert newest_task_after(queues, 5) == ImportQueueItem(
        cron_num=8, status="process"
    )


def test_newest_task_after_ignores_tasks_at_or_below_the_baseline():
    queues = [entry(4), entry(5)]

    assert newest_task_after(queues, 5) is None


@pytest.mark.parametrize(
    ("status", "error", "expected"),
    [
        ("done", 0, True),
        ("DONE", 0, True),
        ("done", 1, False),
        ("process", 0, False),
        ("", 0, False),
    ],
)
def test_an_import_is_done_only_with_the_done_status_and_no_error(
    status, error, expected
):
    task = ImportQueueItem(cron_num=7, status=status, error=error)

    assert is_import_done(task) is expected


@pytest.mark.parametrize(
    "status", ["Ошибка", "ОШИБКА импорта", "Error", "task FAILED", "Failed"]
)
def test_failure_statuses_raise(status):
    with pytest.raises(ImportQueueError, match="#7"):
        ensure_import_succeeded(ImportQueueItem(cron_num=7, status=status))


def test_a_non_zero_error_code_raises_even_with_a_harmless_status():
    task = ImportQueueItem(cron_num=7, status="done", error=2)

    with pytest.raises(ImportQueueError, match="error code 2"):
        ensure_import_succeeded(task)


@pytest.mark.parametrize("status", ["done", "new", "process", ""])
def test_non_failure_statuses_pass(status):
    ensure_import_succeeded(ImportQueueItem(cron_num=7, status=status))
