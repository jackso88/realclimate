"""Submit exports and manage their files in the admin queue."""

from io import BytesIO
import json
import logging
from pathlib import Path
import secrets
from time import monotonic, sleep
from typing import Any
from urllib.parse import unquote, urljoin, urlparse, urlsplit
from zipfile import BadZipFile, ZipFile

import requests
from bs4 import BeautifulSoup

from app.downloader.current.models import Settings
from app.downloader.current.exceptions import (
    AdminFileNotFoundError,
    ExportArchiveError,
    ExportFailedError,
    ExportNotReadyError,
    QueueResponseError,
)
from app.downloader.current.models import DownloadedCsv

logger = logging.getLogger(__name__)

EXPORT_QUEUE_CODE = "export_shop2_products"
QUEUE_DONE_STATUS = "done"

EXTRA_FIELDS = (
    "vendor",
    "supplier",
    "image",
    "article",
    "code_1c",
    "folder",
    "hidden",
    "note",
    "body",
    "amount",
    "amount_min",
    "amount_multiplicity",
    "unit",
    "currency",
    "seo_noindex",
    "seo_title",
    "seo_description",
    "seo_keywords",
    "sef_url",
    "smt_title",
    "smt_description",
    "smt_image",
    "smt_type",
)


def _admin_url(settings: Settings, path: str) -> str:
    """Build an absolute CMS URL for an endpoint path.

    Args:
        settings: CMS settings containing the base API URL.
        path: Relative endpoint path, with or without a leading slash.

    Returns:
        Absolute URL rooted at the configured CMS endpoint.
    """
    return urljoin(f"{settings.cms_url.rstrip('/')}/", path.lstrip("/"))


def _site_origin(settings: Settings) -> str:
    """Return the scheme and host of the CMS with a trailing slash.

    Args:
        settings: CMS settings containing the base API URL.

    Returns:
        For example ``https://shop.example/``; used to resolve relative links.
    """
    parts = urlsplit(settings.cms_url)
    return f"{parts.scheme}://{parts.netloc}/"


def _queue_list_url(settings: Settings) -> str:
    """Build the URL of the CMS v2 task queue endpoint.

    The queue lives under the v2 API even though the rest of the configured CMS
    URL points at v1, so it is derived from the site origin.

    Args:
        settings: CMS settings containing the base API URL.

    Returns:
        Absolute URL of the ``cron-queue/list`` endpoint.
    """
    return urljoin(_site_origin(settings), "-/cms/v2/cron-queue/list")


def _queue_list_params(settings: Settings) -> list[tuple[str, str]]:
    """Build the query string that selects the shop's product task queue.

    Args:
        settings: Shop, version, and access values for the CMS request.

    Returns:
        Ordered query parameter pairs.
    """
    return [
        ("ver_id", str(settings.ver_id)),
        ("access", _access_value(settings)),
        ("module", "shop2"),
        ("mode", "products"),
        ("object_id", str(settings.shop_id)),
    ]


def _access_value(settings: Settings) -> str:
    """Normalize the access value, decoding URL-escaped input once.

    Args:
        settings: CMS settings containing the raw or URL-encoded access value.

    Returns:
        The decoded access value for use as an HTTP parameter.
    """
    return unquote(settings.access)


def fetch_queue(
    session: requests.Session,
    settings: Settings,
    timeout: float = 30,
) -> list[dict[str, Any]]:
    """Read the shop's product task queue from the CMS.

    Args:
        session: Authenticated CMS session.
        settings: CMS URL, shop ID, version ID, and access settings.
        timeout: Maximum number of seconds to wait for the HTTP request.

    Returns:
        The queue entries, newest first as the CMS lists them.

    Raises:
        requests.RequestException: If the CMS request fails.
        QueueResponseError: If the response is not the expected JSON document.
    """
    response = session.get(
        _queue_list_url(settings),
        params=_queue_list_params(settings),
        headers={"Accept": "application/json"},
        timeout=timeout,
    )
    response.raise_for_status()
    try:
        queues = response.json()["items"]["queues"]
    except (ValueError, KeyError, TypeError) as error:
        raise QueueResponseError(
            "The CMS queue response does not contain items.queues"
        ) from error
    if not isinstance(queues, list):
        raise QueueResponseError("The CMS queue response has no list of queues")
    return [item for item in queues if isinstance(item, dict)]


def _queue_id(item: dict[str, Any]) -> int | None:
    """Return a queue entry's numeric ID, or ``None`` when it has no valid one."""
    try:
        queue_id = int(item["queue_id"])
    except (KeyError, TypeError, ValueError):
        return None
    return queue_id if queue_id > 0 else None


def _archive_link(item: dict[str, Any]) -> str | None:
    """Return the file link of a queue entry, tolerating empty ``data``.

    The CMS encodes an empty ``data`` as ``[]`` instead of ``{}``, so every
    level is checked before it is read.
    """
    data = item.get("data")
    file_info = data.get("file") if isinstance(data, dict) else None
    link = file_info.get("link") if isinstance(file_info, dict) else None
    return link if isinstance(link, str) else None


def find_latest_export_archive(
    queues: list[dict[str, Any]], settings: Settings
) -> tuple[int, str]:
    """Find the newest finished product export that has a ZIP link.

    Args:
        queues: Queue entries returned by :func:`fetch_queue`.
        settings: Settings used to resolve a relative archive link.

    Returns:
        Queue number and absolute archive URL of the newest finished export.

    Raises:
        ExportNotReadyError: If no product export is finished without an error
            and carries a ZIP link.
    """
    candidates: list[tuple[int, str]] = []
    origin = _site_origin(settings)

    for item in queues:
        queue_id = _queue_id(item)
        if queue_id is None or item.get("code") != EXPORT_QUEUE_CODE:
            continue
        if item.get("status") != QUEUE_DONE_STATUS:
            continue
        if str(item.get("error") or "0") != "0":
            continue
        link = _archive_link(item)
        if link is None or not urlparse(link).path.lower().endswith(".zip"):
            continue
        candidates.append((queue_id, urljoin(origin, link)))

    if not candidates:
        raise ExportNotReadyError("No completed ZIP export was found in the queue")

    return max(candidates, key=lambda candidate: candidate[0])


def find_latest_queue_cron_num(queues: list[dict[str, Any]]) -> int:
    """Find the highest queue number, including jobs still running.

    Args:
        queues: Queue entries returned by :func:`fetch_queue`.

    Returns:
        Highest queue number of any entry, or zero when the queue is empty.
    """
    numbers = [number for item in queues if (number := _queue_id(item)) is not None]
    return max(numbers, default=0)


def ensure_export_not_failed(queues: list[dict[str, Any]], after_cron_num: int) -> None:
    """Stop waiting when every newer export has failed.

    Another export that is newer and still running may be the awaited one, so
    a single failed entry next to it is not enough.

    Args:
        queues: Queue entries returned by :func:`fetch_queue`.
        after_cron_num: Queue number observed before the export was submitted.

    Raises:
        ExportFailedError: If there are newer exports and all carry an error.
    """
    errors = {
        queue_id: str(item.get("error") or "0")
        for item in queues
        if item.get("code") == EXPORT_QUEUE_CODE
        and (queue_id := _queue_id(item)) is not None
        and queue_id > after_cron_num
    }
    if errors and all(error != "0" for error in errors.values()):
        number = max(errors)
        raise ExportFailedError(
            f"Export task #{number} failed with error code {errors[number]}"
        )


def get_latest_export_cron_num(
    session: requests.Session,
    settings: Settings,
    timeout: float = 30,
) -> int:
    """Read the current highest queue number before queueing an export.

    Includes unfinished jobs, which do not have ZIP links yet. The CLI uses
    this snapshot so it will not mistake an older, still-running export for
    the newly queued job.

    Args:
        session: Authenticated CMS session used to fetch the queue.
        settings: CMS URL, shop ID, version ID, and access settings.
        timeout: Maximum number of seconds to wait for the HTTP request.

    Returns:
        Highest numeric queue number, or zero if no queue entries are listed.

    Raises:
        requests.RequestException: If the CMS request fails.
        QueueResponseError: If the queue response has an unexpected format.
    """
    return find_latest_queue_cron_num(fetch_queue(session, settings, timeout))


def start_product_export(
    session: requests.Session,
    settings: Settings,
    timeout: float = 30,
) -> requests.Response:
    """Submit a product CSV export request to the server-side queue.

    Args:
        session: Authenticated requests session.
        settings: CMS, shop, version, and access settings.
        timeout: Maximum time in seconds to wait for the response.

    Returns:
        The HTTP response returned after the export request is submitted.

    Raises:
        requests.HTTPError: If the endpoint returns an unsuccessful status.
        requests.RequestException: For connection and timeout errors.
    """
    access = _access_value(settings)
    query_params = [
        ("shop_id", str(settings.shop_id)),
        ("ver_id", str(settings.ver_id)),
        ("access", access),
        ("popup", "1"),
        ("rnd", str(secrets.randbelow(9000) + 1000)),
        ("xhr", "1"),
        ("mode", "queue"),
    ]
    form_data = [
        ("mode", "queue"),
        ("shop_id", str(settings.shop_id)),
        ("access", access),
        ("ver_id", str(settings.ver_id)),
        ("format", "csv"),
        ("folder_ids", ""),
        *(("extra_fields[]", field) for field in EXTRA_FIELDS),
        ("options[field_delim]", "semicolon"),
        ("options[values_delim]", "comma"),
        ("options[prices_delim]", "dot"),
        ("options[encoding]", "utf8-bom"),
        ("options[line_ending]", "lf"),
        ("options[ignore_hidden]", "-1"),
        ("options[fvs_key]", "name"),
        ("xhr", "1"),
        ("rnd", str(secrets.randbelow(9000) + 1000)),
    ]

    response = session.post(
        _admin_url(settings, "shop2/export/"),
        params=query_params,
        data=form_data,
        timeout=timeout,
    )
    response.raise_for_status()
    logger.info("Export request accepted by the admin queue")
    return response


def download_latest_export_content(
    session: requests.Session,
    settings: Settings,
    after_cron_num: int,
    timeout: float = 30,
    wait_timeout: float = 300,
    poll_interval: float = 5,
) -> DownloadedCsv:
    """Wait for a newly queued export, download its ZIP, and extract the CSV.

    Args:
        session: Authenticated CMS session used for polling and downloading.
        settings: CMS URL, shop ID, version ID, and access settings.
        after_cron_num: Queue number observed before the export was submitted;
            only a newer export is accepted.
        timeout: Maximum wait for each individual HTTP request, in seconds.
        wait_timeout: Maximum total time to wait for a new export to finish.
        poll_interval: Delay between checks of the export queue, in seconds.

    Returns:
        CSV content and its source archive metadata as a ``DownloadedCsv``.

    Raises:
        requests.RequestException: If a CMS request fails.
        QueueResponseError: If the queue response has an unexpected format.
        ExportNotReadyError: If no newer completed export appears in time.
        ExportFailedError: If the CMS reports that the export has failed.
        ExportArchiveError: If the ZIP is invalid or does not contain exactly
            one CSV file.
    """
    deadline = monotonic() + wait_timeout
    while True:
        queues = fetch_queue(session, settings, timeout)
        try:
            cron_num, archive_url = find_latest_export_archive(queues, settings)
        except ExportNotReadyError:
            cron_num, archive_url = 0, ""

        if cron_num > after_cron_num:
            break
        ensure_export_not_failed(queues, after_cron_num)
        if monotonic() >= deadline:
            raise ExportNotReadyError(
                f"No completed export newer than cron #{after_cron_num} appeared "
                f"within {wait_timeout:g} seconds"
            )
        sleep(poll_interval)

    archive_response = session.get(archive_url, timeout=timeout)
    archive_response.raise_for_status()
    archive_filename = Path(urlparse(archive_url).path).name
    if not archive_filename:
        raise ExportArchiveError("The ZIP download URL has no filename")
    try:
        with ZipFile(BytesIO(archive_response.content)) as archive:
            csv_members = [
                member
                for member in archive.infolist()
                if not member.is_dir() and member.filename.lower().endswith(".csv")
            ]
            if len(csv_members) != 1:
                raise ExportArchiveError(
                    f"Expected exactly one CSV in ZIP, found {len(csv_members)}"
                )
            csv_member = csv_members[0]
            content = archive.read(csv_member)
    except BadZipFile as error:
        raise ExportArchiveError("The export response was not a valid ZIP") from error

    logger.info("Downloaded export cron #%s into memory", cron_num)
    return DownloadedCsv(
        cron_num=cron_num,
        filename=Path(csv_member.filename).name,
        content=content,
        archive_filename=archive_filename,
    )


def delete_archive_from_admin(
    session: requests.Session,
    settings: Settings,
    archive_filename: str,
    timeout: float = 30,
) -> str:
    """Delete a named export archive from the admin file manager.

    The file manager returns file records in ``file_json`` hidden inputs. This
    function matches the requested filename, extracts its ``file_id``, and
    invokes the corresponding delete endpoint through the configured CMS URL.

    Args:
        session: Authenticated requests session.
        settings: CMS version and access settings.
        archive_filename: Exact archive filename to locate and delete.
        timeout: Timeout in seconds for each HTTP request.

    Returns:
        The deleted file's admin ``file_id``.

    Raises:
        requests.HTTPError: If the file listing or deletion request fails.
        AdminFileNotFoundError: If no file record matches ``archive_filename``.
    """
    access = _access_value(settings)
    file_url = _admin_url(settings, "file/")
    listing_params = [
        ("popup", "1"),
        ("selector", "1"),
        ("multiple", "false"),
        ("ver_id", str(settings.ver_id)),
        ("access", access),
        ("type_group_id", "0"),
        ("rnd", str(secrets.randbelow(9000) + 1000)),
        ("xhr", "1"),
    ]
    listing_response = session.get(file_url, params=listing_params, timeout=timeout)
    listing_response.raise_for_status()

    soup = BeautifulSoup(listing_response.text, "html.parser")
    file_id = None
    for file_json in soup.select('input[name="file_json"][value]'):
        try:
            record = json.loads(file_json["value"])
        except (KeyError, json.JSONDecodeError):
            continue

        record_names = {record.get("filename"), record.get("name")}
        if archive_filename in record_names:
            candidate_id = record.get("file_id")
            if candidate_id is not None:
                file_id = str(candidate_id)
                break

    if file_id is None:
        raise AdminFileNotFoundError(
            f"Archive {archive_filename!r} was not found in the admin file manager"
        )

    delete_params = [
        ("act", "delete"),
        ("ver_id", str(settings.ver_id)),
        ("access", access),
        ("popup", "1"),
        ("object_id", file_id),
        ("rnd", str(secrets.randbelow(9000) + 1000)),
        ("xhr", "1"),
    ]
    delete_response = session.get(file_url, params=delete_params, timeout=timeout)
    delete_response.raise_for_status()
    logger.info("Deleted admin archive %s (file_id=%s)", archive_filename, file_id)
    return file_id
