"""Supplier sheets, CMS exports and the roles of the services not under test."""

import csv
import io
import json
import uuid
from pathlib import Path

from realclimate_contracts import Envelope, topics

from app.messaging.payloads import decode_bytes, encode_bytes
from tests.integration.google_fake import SHEET_NAME
from tests.integration.kafka_support import (
    end_offsets,
    records_since,
    wait_until_consumed,
)

CORE_GROUP = "core-service"
DOWNLOADER_GROUP = "reference-downloader-service"
SPLIT = "Сплит-системы"
SHEET_HEADER = [
    "нс-код",
    "Модель",
    "Наличие",
    "Розница",
    "Дилер",
    "",
    "Серия",
    "Бренд",
    "Тип",
]
CURRENT_HEADER = [
    "name : Название",
    "article : Артикул",
    "hidden : Скрыт",
    "amount : Количество",
    "price : Цена",
    "sef_url : Адрес",
]


def item(article: str, model: str = "", price: str = "100", kind: str = SPLIT) -> list:
    """Build one product row of the supplier sheet.

    Args:
        article: The нс-код of the product.
        model: Model name; derived from the article when empty.
        price: Retail and dealer price.
        kind: Value of the «Тип» column.
    """
    model = model or f"Model {article}"
    return [article, model, "5", price, price, "", "Series", "Brand", kind]


def sheet(*rows: list, group: str = SPLIT) -> list[list[str]]:
    """Build a whole sheet: the header, one group divider and the products."""
    return [SHEET_HEADER, ["", group, "", "", "", "", "", "", ""], *rows]


def current_row(article: str, hidden: str = "0", price: str = "100.00") -> dict:
    """Build one row of the CMS export."""
    values = [f"Name {article}", article, hidden, "5", price, f"sef/{article}"]
    return dict(zip(CURRENT_HEADER, values))


def current_csv(rows: list[dict]) -> bytes:
    """Serialize a CMS export the way the CMS does."""
    buffer = io.StringIO(newline="")
    writer = csv.DictWriter(buffer, CURRENT_HEADER, delimiter=";")
    writer.writeheader()
    writer.writerows(rows)
    return buffer.getvalue().encode("utf-8-sig")


def read_csv(content: bytes) -> list[dict]:
    """Parse a CSV file written by the core."""
    text = content.decode("utf-8-sig")
    return list(csv.DictReader(io.StringIO(text), delimiter=";"))


def rows_by_article(result: Envelope) -> dict[str, dict]:
    """Return the processed catalogue of a core result by article."""
    content = decode_bytes(result.payload["processed_csv_gzip_base64"])
    return {row["article : Артикул"]: row for row in read_csv(content)}


class FakeSheet:
    """The file behind the fake Google Sheets API.

    Args:
        path: Where the fake reads the sheet from.
    """

    def __init__(self, path: Path) -> None:
        self.path = path
        self.env = {
            "FAKE_SHEET_FILE": str(path),
            "GOOGLE_SHEET_URL": "fake-spreadsheet-id",
            "GOOGLE_SHEET_NAME": SHEET_NAME,
            "GOOGLE_AUTH_MODE": "user",
            "GOOGLE_CREDENTIALS_FILE": str(path.with_name("client.json")),
            "GOOGLE_TOKEN_FILE": str(path.with_name("token.json")),
        }
        # A token that never expires: no OAuth flow and no refresh.
        token = dict.fromkeys(("token", "refresh_token"), "dummy")
        token |= {"client_id": "dummy", "client_secret": "dummy"}
        token["expiry"] = "2099-01-01T00:00:00Z"
        path.with_name("client.json").write_text("{}", "utf-8")
        path.with_name("token.json").write_text(json.dumps(token), "utf-8")

    def show(self, rows: list, status: int = 200) -> None:
        """Change what the API answers.

        Args:
            rows: Sheet content, header included.
            status: HTTP status of every following request.
        """
        temporary = self.path.with_suffix(".tmp")
        temporary.write_text(json.dumps({"rows": rows, "status": status}), "utf-8")
        temporary.replace(self.path)


class Pipeline:
    """Plays the scheduler, the current downloader and the uploader.

    Args:
        bus: Kafka bus of the test.
    """

    def __init__(self, bus) -> None:
        self.bus = bus
        self.results_start = end_offsets(topics.CORE_PROCESS_RESULTS)
        self.notifications_start = end_offsets(topics.CORE_NOTIFICATIONS)

    @staticmethod
    def new_run() -> str:
        """Return a correlation ID no other test has used."""
        return f"it-{uuid.uuid4().hex}"

    def send(self, topic: str, command: str, payload: dict, run: str) -> None:
        """Publish one event of a run."""
        message = Envelope.create(command, payload, correlation_id=run)
        self.bus.publish(topic, message, key=run)

    def request_sync(self, run: str) -> None:
        """Ask the reference downloader for the sheet, as the scheduler does."""
        self.send(topics.REFERENCE_SYNC_REQUESTS, "sync_reference", {}, run)

    def send_current(self, run: str, content: bytes) -> None:
        """Deliver a CMS export, as the current downloader does."""
        payload = {"current_csv_gzip_base64": encode_bytes(content)}
        self.send(topics.CURRENT_DOWNLOADS, "current_downloaded", payload, run)

    def send_reference(self, run: str, rows: list, digest: str = "a" * 64) -> None:
        """Deliver a supplier sheet, as the reference downloader does."""
        buffer = io.StringIO(newline="")
        csv.writer(buffer).writerows(rows)
        payload = {
            "reference_csv_gzip_base64": encode_bytes(buffer.getvalue().encode()),
            "reference_sha256": digest,
        }
        self.send(topics.REFERENCE_DOWNLOADS, "reference_downloaded", payload, run)

    def confirm_upload(self, result: Envelope) -> None:
        """Complete a run with changes, as the uploader does."""
        self.send(
            topics.REFERENCE_PIPELINE_COMPLETED,
            "pipeline_completed",
            {"reference_sha256": result.payload["reference_sha256"]},
            result.correlation_id,
        )
        wait_until_consumed(DOWNLOADER_GROUP, topics.REFERENCE_PIPELINE_COMPLETED)

    def settle(self) -> None:
        """Wait until the core has committed everything sent to it."""
        wait_until_consumed(CORE_GROUP, topics.REFERENCE_DOWNLOADS)
        wait_until_consumed(CORE_GROUP, topics.CURRENT_DOWNLOADS)

    def run(self, current: list[dict]) -> Envelope:
        """Run sheet and export through both services and return the result.

        Args:
            current: Rows of the CMS export of this run.
        """
        run = self.new_run()
        self.request_sync(run)
        self.send_current(run, current_csv(current))
        wait_until_consumed(DOWNLOADER_GROUP, topics.REFERENCE_SYNC_REQUESTS)
        self.settle()
        [result] = self.results(run)
        return result

    def results(self, run: str) -> list[Envelope]:
        """Return the core results published for a run."""
        records = records_since(topics.CORE_PROCESS_RESULTS, self.results_start)
        return [r for r in records if r.correlation_id == run]

    def notifications(self, run: str) -> list[Envelope]:
        """Return the notifications published for a run."""
        records = records_since(topics.CORE_NOTIFICATIONS, self.notifications_start)
        return [r for r in records if r.correlation_id == run]
