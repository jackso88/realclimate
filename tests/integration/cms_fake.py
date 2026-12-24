"""A fake CMS: a real HTTP server with the endpoints the services call."""

import html
import io
import json
import re
import threading
import time
import uuid
import zipfile
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

USERNAME = "admin@example.test"
PASSWORD = "dummy-password"
ACCESS = "dummy=access"
API = "/-/cms/v1"
QUEUE_PATH = "/-/cms/v2/cron-queue/list"
EXPORT = "export_shop2_products"
IMPORT = "shop2_product_import"
CSV = "article : Артикул;price : Цена\nA-1;100.00\n".encode("utf-8-sig")


@dataclass
class Request:
    """One request the server received."""

    route: str
    at: float
    query: dict[str, list[str]]
    body: bytes
    session: str | None


@dataclass
class Fault:
    """What the server does instead of the normal answer.

    ``status`` 0 closes the connection without an answer.
    """

    status: int = 200
    body: str = ""
    delay: float = 0.0


@dataclass
class Task:
    """A queue entry that finishes after a number of queue reads."""

    queue_id: int
    code: str
    polls_left: int
    status: str = "processing"
    error: int = 0
    data: object = field(default_factory=list)

    def entry(self) -> dict:
        return {
            "queue_id": str(self.queue_id),
            "code": self.code,
            "status": self.status,
            "error": str(self.error),
            "data": self.data,
        }


class FakeCms:
    """State of the fake CMS and the server that shows it.

    Routes are named ``login``, ``mosaic``, ``export``, ``queue``, ``archive``,
    ``listing``, ``delete``, ``upload`` and ``import``.
    """

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.requests: list[Request] = []
        self.faults: dict[str, list[Fault]] = {}
        self.sessions: set[str] = set()
        self.tasks: list[Task] = []
        self.files: dict[str, tuple[str, bytes]] = {}
        self.imported: list[bytes] = []
        self.next_id = 0
        # Queue reads a new task stays unfinished for.
        self.task_polls = 0
        self.import_error = 0
        # How an expired session is answered: a status, or 200 with a login page.
        self.expired_status = 403
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        self.server.cms = self
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.origin = f"http://127.0.0.1:{self.server.server_port}"

    @property
    def env(self) -> dict[str, str]:
        """Settings that point every CMS service at this server."""
        return {
            "TAPTOP_BASE_URL": self.origin,
            "TAPTOP_CMS_URL": self.origin + API,
            "TAPTOP_USERNAME": USERNAME,
            "TAPTOP_PASSWORD": PASSWORD,
            "TAPTOP_ACCESS": ACCESS,
            "TAPTOP_VER_ID": "1",
            "TAPTOP_DESIGN_ID": "2",
            "TAPTOP_SHOP_ID": "3",
        }

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()

    def fail(self, route: str, *faults: Fault) -> None:
        """Answer the next requests of a route with these faults, in order."""
        with self.lock:
            self.faults.setdefault(route, []).extend(faults)

    def expire_sessions(self) -> None:
        with self.lock:
            self.sessions.clear()

    def calls(self, route: str) -> list[Request]:
        with self.lock:
            return [r for r in self.requests if r.route == route]

    def add_file(self, name: str, content: bytes) -> str:
        self.next_id += 1
        self.files[str(self.next_id)] = (name, content)
        return str(self.next_id)

    def add_task(self, code: str, polls: int = 0, **values) -> Task:
        self.next_id += 1
        task = Task(self.next_id, code, polls, **values)
        self.tasks.append(task)
        return task

    def file_inputs(self) -> str:
        """The file manager page: one hidden input per file."""
        return "".join(
            '<input type="hidden" name="file_json" value="{}">'.format(
                html.escape(json.dumps({"file_id": file_id, "filename": name}))
            )
            for file_id, (name, _) in self.files.items()
        )

    def read_queue(self) -> str:
        for task in self.tasks:
            if task.status != "processing":
                continue
            if task.polls_left > 0:
                task.polls_left -= 1
                continue
            task.status = "done"
            if task.code == EXPORT:
                name = f"export-{task.queue_id}.zip"
                self.add_file(name, _zip(CSV))
                task.data = {"file": {"link": f"/files/{name}"}}
            else:
                task.error = self.import_error
        queues = [task.entry() for task in reversed(self.tasks)]
        return json.dumps({"items": {"queues": queues}})


def _zip(content: bytes) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr("products.csv", content)
    return buffer.getvalue()


class _Handler(BaseHTTPRequestHandler):
    def log_message(self, *_args) -> None:
        pass

    def do_GET(self) -> None:
        self._serve()

    def do_POST(self) -> None:
        self._serve()

    def _route(self, path: str, query: dict) -> str:
        if path == "/login":
            return "login"
        if path == "/auth/complete":
            return "redirect"
        if path == QUEUE_PATH:
            return "queue"
        if path.startswith("/files/"):
            return "archive"
        if path == f"{API}/file/":
            if self.command == "POST":
                return "upload"
            return "delete" if query.get("act") == ["delete"] else "listing"
        return {
            f"{API}/mosaic/": "mosaic",
            f"{API}/shop2/export/": "export",
            f"{API}/shop2/import/products/": "import",
        }.get(path, "unknown")

    def _serve(self) -> None:
        cms: FakeCms = self.server.cms
        parts = urlsplit(self.path)
        query = parse_qs(parts.query)
        body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
        route = self._route(parts.path, query)
        found = re.search(r"sid=(\w+)", self.headers.get("Cookie") or "")
        session = found.group(1) if found else None
        with cms.lock:
            cms.requests.append(Request(route, time.monotonic(), query, body, session))
            pending = cms.faults.get(route)
            fault = pending.pop(0) if pending else None
        if fault:
            time.sleep(fault.delay)
            if fault.status == 0:
                self.close_connection = True
                return
            if fault.status != 200 or fault.body:
                self._answer(fault.status, fault.body.encode())
                return
        with cms.lock:
            status, content, cookie = self._handle(cms, route, query, body, session)
        self._answer(status, content, cookie)

    def _handle(self, cms, route, query, body, session):
        if route == "login":
            form = parse_qs(body.decode())
            if (form.get("email"), form.get("password")) != ([USERNAME], [PASSWORD]):
                return 200, b"<html>Wrong password</html>", None
            script = "<script>window.document.location = '/auth/complete';</script>"
            return 200, script.encode(), None
        if route == "redirect":
            new = uuid.uuid4().hex
            cms.sessions.add(new)
            return 200, b"ok", new
        if route == "unknown":
            return 404, b"unknown", None
        if session not in cms.sessions:
            return cms.expired_status, b"<html><form id='login'></form></html>", None
        if route == "queue":
            return 200, cms.read_queue().encode(), None
        if route == "export":
            cms.add_task(EXPORT, cms.task_polls)
        elif route == "archive":
            name = self.path.rsplit("/", 1)[-1]
            for stored, content in cms.files.values():
                if stored == name:
                    return 200, content, None
            return 404, b"no file", None
        elif route == "listing":
            return 200, cms.file_inputs().encode(), None
        elif route == "delete":
            cms.files.pop(query["object_id"][0], None)
        elif route == "upload":
            match = re.search(
                rb'filename="([^"]+)"\r\n.*?\r\n\r\n(.*?)\r\n--', body, re.DOTALL
            )
            cms.add_file(match.group(1).decode(), match.group(2))
            return 200, cms.file_inputs().encode(), None
        elif route == "import":
            file_id = parse_qs(body.decode())["file_id"][0]
            cms.imported.append(cms.files[file_id][1])
            cms.add_task(IMPORT, cms.task_polls)
        return 200, b"ok", None

    def _answer(self, status: int, content: bytes, cookie: str | None = None) -> None:
        try:
            self.send_response(status)
            if cookie:
                self.send_header("Set-Cookie", f"sid={cookie}; Path=/")
            self.send_header("Content-Length", str(len(content)))
            self.end_headers()
            self.wfile.write(content)
        except (BrokenPipeError, ConnectionResetError):
            pass  # The client gave up waiting.
