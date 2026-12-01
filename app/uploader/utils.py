"""URL, upload response, and import-queue helpers for the uploader."""

import json
from collections.abc import Iterable
from pathlib import Path
import secrets
from typing import Any
from urllib.parse import unquote, urljoin, urlsplit

from bs4 import BeautifulSoup

from app.uploader.exceptions import ImportQueueError, UploadResponseError
from app.uploader.models import ImportQueueItem, Settings

IMPORT_QUEUE_CODE = "shop2_product_import"
QUEUE_DONE_STATUS = "done"


def admin_url(settings: Settings, path: str) -> str:
    """Build an absolute CMS endpoint URL from the configured base URL.

    Args:
        settings: Uploader settings containing the CMS base URL.
        path: Absolute or relative path of the CMS endpoint.

    Returns:
        The joined endpoint URL, with duplicate boundary slashes normalized.
    """
    return urljoin(f"{settings.cms_url.rstrip('/')}/", path.lstrip("/"))


def access_value(settings: Settings) -> str:
    """Decode the configured URL-encoded CMS access token exactly once.

    Args:
        settings: Uploader settings containing the encoded access token.

    Returns:
        The access token decoded once for use as a request parameter.
    """
    return unquote(settings.access)


def random_query_value() -> str:
    """Generate a four-digit cache-busting request parameter.

    Returns:
        A decimal string from ``1000`` through ``9999``.
    """
    return str(secrets.randbelow(9000) + 1000)


def queue_list_url(settings: Settings) -> str:
    """Build the URL of the CMS v2 task queue endpoint.

    The queue lives under the v2 API even though the rest of the configured CMS
    URL points at v1, so it is derived from the site origin.

    Args:
        settings: Uploader settings containing the CMS base URL.

    Returns:
        Absolute URL of the ``cron-queue/list`` endpoint.
    """
    parts = urlsplit(settings.cms_url)
    origin = f"{parts.scheme}://{parts.netloc}/"
    return urljoin(origin, "-/cms/v2/cron-queue/list")


def queue_list_params(settings: Settings) -> list[tuple[str, str]]:
    """Build the query string that selects the shop's product task queue.

    Args:
        settings: CMS version, access, and shop identifiers.

    Returns:
        Ordered query parameter pairs.
    """
    return [
        ("ver_id", str(settings.ver_id)),
        ("access", access_value(settings)),
        ("module", "shop2"),
        ("mode", "products"),
        ("object_id", str(settings.shop_id)),
    ]


def extract_uploaded_file_id(html: str, filename: str) -> str:
    """Find the CMS file ID matching an uploaded filename in the response HTML.

    Args:
        html: HTML returned by the CMS file upload endpoint.
        filename: Local filename submitted for upload. The full name and stem
            are both checked against the CMS file records.

    Returns:
        The matching file ID converted to a string.

    Raises:
        UploadResponseError: If no matching upload record contains a file ID.
    """
    soup = BeautifulSoup(html, "html.parser")
    requested_name = Path(filename).name
    requested_stem = Path(filename).stem

    for input_element in soup.select('input[name="file_json"][value]'):
        try:
            record = json.loads(input_element["value"])
        except (KeyError, json.JSONDecodeError):
            continue

        record_names = {record.get("filename"), record.get("name")}
        if requested_name not in record_names and requested_stem not in record_names:
            continue
        file_id = record.get("file_id")
        if file_id is not None:
            return str(file_id)

    raise UploadResponseError(
        f"Upload response did not contain file_id for {requested_name!r}"
    )


def parse_import_queue(queues: Iterable[Any]) -> list[ImportQueueItem]:
    """Pick the product import tasks out of the CMS queue entries.

    Args:
        queues: Entries of ``items.queues`` from the CMS queue endpoint.

    Returns:
        Import tasks with their number, status code and error code. Entries of
        other kinds (for example exports) and entries without a valid number
        or error code are skipped.
    """
    tasks: list[ImportQueueItem] = []
    for entry in queues:
        if not isinstance(entry, dict) or entry.get("code") != IMPORT_QUEUE_CODE:
            continue
        try:
            cron_num = int(entry["queue_id"])
            error = int(entry.get("error") or 0)
        except (KeyError, TypeError, ValueError):
            continue
        if cron_num <= 0 or error < 0:
            continue
        tasks.append(
            ImportQueueItem(
                cron_num=cron_num,
                status=str(entry.get("status") or ""),
                error=error,
            )
        )
    return tasks


def latest_cron_num(queues: Iterable[Any]) -> int:
    """Return the highest import task number present in the queue.

    Args:
        queues: Entries of ``items.queues`` from the CMS queue endpoint.

    Returns:
        The largest import task number, or ``0`` when there are none.
    """
    tasks = parse_import_queue(queues)
    return max((task.cron_num for task in tasks), default=0)


def newest_task_after(
    queues: Iterable[Any], baseline_cron_num: int
) -> ImportQueueItem | None:
    """Find the highest-numbered import task newer than a previous one.

    Args:
        queues: Entries of ``items.queues`` from the CMS queue endpoint.
        baseline_cron_num: Task number observed before the new import was queued.

    Returns:
        The import task with the greatest number above the baseline, or
        ``None`` if the queue holds no newer import task.
    """
    tasks = [
        task for task in parse_import_queue(queues) if task.cron_num > baseline_cron_num
    ]
    if not tasks:
        return None
    return max(tasks, key=lambda task: task.cron_num)


def is_import_done(task: ImportQueueItem) -> bool:
    """Tell whether an import task finished successfully.

    Args:
        task: Parsed queue item.

    Returns:
        ``True`` when the CMS reports the ``done`` status without an error code.
    """
    return task.error == 0 and task.status.casefold() == QUEUE_DONE_STATUS


def ensure_import_succeeded(task: ImportQueueItem) -> None:
    """Raise an error if an import task reports a failure.

    Args:
        task: Parsed queue item whose status and error code should be checked.

    Returns:
        ``None`` when the task does not indicate failure.

    Raises:
        ImportQueueError: If the task has a non-zero error code or its status
            contains a recognized failure marker.
    """
    if task.error:
        raise ImportQueueError(
            f"Import task #{task.cron_num} failed with error code {task.error} "
            f"(status: {task.status})"
        )
    lowered_status = task.status.casefold()
    if (
        "ошиб" in lowered_status
        or "error" in lowered_status
        or "failed" in lowered_status
    ):
        raise ImportQueueError(
            f"Import task #{task.cron_num} failed with status: {task.status}"
        )
