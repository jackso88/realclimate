"""A fake Telegram Bot API and the launcher that points a service at it.

Run a service as ``python -m tests.integration.telegram_fake <module>``. The
real client, its TLS check and its transport retries stay in place; only the
address of ``api.telegram.org`` resolves to the fake HTTPS server.
"""

import json
import os
import runpy
import socket
import ssl
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Lock, Thread

API_HOST = "api.telegram.org"
TOKEN = "1:test"
CHAT_ID = "42"


class FakeTelegram:
    """HTTPS server that records ``sendMessage`` calls.

    Args:
        certificate: Certificate valid for ``api.telegram.org``.
        key: Private key of the certificate.
    """

    def __init__(self, certificate: Path, key: Path) -> None:
        self.certificate = certificate
        self.messages: list[str] = []
        self.attempts: list[str] = []
        self._statuses: list[int] = []
        self._lock = Lock()
        fake = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                length = int(self.headers["Content-Length"])
                body = json.loads(self.rfile.read(length))
                status = fake._receive(self.path, body)
                reply = {"ok": status == 200, "description": "fake answer"}
                data = json.dumps(reply).encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def log_message(self, *_args) -> None:
                pass

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(certificate, key)
        self._server.socket = context.wrap_socket(self._server.socket, server_side=True)
        Thread(target=self._server.serve_forever, daemon=True).start()

    def _receive(self, path: str, body: dict) -> int:
        with self._lock:
            if path != f"/bot{TOKEN}/sendMessage" or body["chat_id"] != CHAT_ID:
                return 404
            self.attempts.append(body["text"])
            status = self._statuses.pop(0) if self._statuses else 200
            if status == 200:
                self.messages.append(body["text"])
            return status

    def fail(self, *statuses: int) -> None:
        """Answer the next requests with these HTTP statuses, in order."""
        with self._lock:
            self._statuses.extend(statuses)

    @property
    def env(self) -> dict[str, str]:
        """Environment of a service that talks to this fake."""
        return {
            "TELEGRAM_BOT_TOKEN": TOKEN,
            "TELEGRAM_CHAT_ID": CHAT_ID,
            "FAKE_TELEGRAM_PORT": str(self._server.server_address[1]),
            "REQUESTS_CA_BUNDLE": str(self.certificate),
        }

    def command(self, module: str) -> list[str]:
        """Build the command that starts a service against this fake."""
        return [sys.executable, "-m", "tests.integration.telegram_fake", module]

    def close(self) -> None:
        """Stop the server."""
        self._server.shutdown()
        self._server.server_close()


def _redirect_telegram(port: int) -> None:
    """Resolve the Bot API host to the fake server in this process."""
    resolve = socket.getaddrinfo

    def getaddrinfo(host, requested_port, *args, **kwargs):
        if host == API_HOST:
            return resolve("127.0.0.1", port, *args, **kwargs)
        return resolve(host, requested_port, *args, **kwargs)

    socket.getaddrinfo = getaddrinfo


if __name__ == "__main__":
    _redirect_telegram(int(os.environ["FAKE_TELEGRAM_PORT"]))
    runpy.run_module(sys.argv[1], run_name="__main__", alter_sys=True)
