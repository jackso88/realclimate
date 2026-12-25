"""A fake SMTP server with STARTTLS, authentication and scripted failures."""

import socketserver
import ssl
from email import message_from_bytes, policy
from email.message import EmailMessage
from pathlib import Path
from threading import Event, Lock, Thread

SENDER = "shop@example.test"
RECIPIENTS = ["first@example.test", "second@example.test"]
USERNAME = "test-user"
PASSWORD = "test-password"
# Replies that replace the normal answer to a command.
FAILURES = {
    "temporary_data": ("DATA_END", "451 4.3.0 try again later"),
    "permanent_data": ("DATA_END", "554 5.6.0 message rejected"),
    "bad_credentials": ("AUTH", "535 5.7.8 bad credentials"),
    "refused_recipient": ("RCPT", "550 5.1.1 no such user"),
    "dropped": ("MAIL", None),
}


class _Session(socketserver.StreamRequestHandler):
    def _reply(self, line: str) -> None:
        self.wfile.write(f"{line}\r\n".encode("ascii"))
        self.wfile.flush()

    def handle(self) -> None:
        fake: FakeSmtp = self.server.fake
        failure = fake._next_failure()
        recipients: list[str] = []
        self._reply("220 fake ESMTP")
        while line := self.rfile.readline():
            verb = line.decode("ascii").split()[0].upper()
            if failure and failure[0] == verb:
                if failure[1] is None:
                    return
                self._reply(failure[1])
            elif verb == "EHLO":
                self._reply("250-fake")
                self._reply("250-STARTTLS")
                self._reply("250 AUTH PLAIN")
            elif verb == "STARTTLS":
                self._reply("220 go ahead")
                self.connection = fake.context.wrap_socket(
                    self.connection, server_side=True
                )
                self.rfile = self.connection.makefile("rb")
                self.wfile = self.connection.makefile("wb")
            elif verb == "AUTH":
                self._reply("235 authenticated")
            elif verb == "RCPT":
                recipients.append(line.decode("ascii").split("<")[1].split(">")[0])
                self._reply("250 ok")
            elif verb == "DATA":
                self._reply("354 send the message")
                content = bytearray()
                while (part := self.rfile.readline()) not in (b".\r\n", b""):
                    content += part[1:] if part.startswith(b".") else part
                fake.receiving.set()
                fake.released.wait(120)
                if failure and failure[0] == "DATA_END":
                    self._reply(failure[1])
                else:
                    fake._store(bytes(content), recipients)
                    self._reply("250 queued")
            elif verb == "QUIT":
                self._reply("221 bye")
                return
            else:
                self._reply("250 ok")


class FakeSmtp:
    """SMTP server that keeps the accepted emails.

    Args:
        certificate: Certificate valid for ``localhost``.
        key: Private key of the certificate.
    """

    def __init__(self, certificate: Path, key: Path) -> None:
        self.certificate = certificate
        self.context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        self.context.load_cert_chain(certificate, key)
        self.emails: list[tuple[EmailMessage, list[str]]] = []
        self.connections = 0
        self.receiving = Event()
        self.released = Event()
        self.released.set()
        self._failures: list[str] = []
        self._lock = Lock()
        self._server = socketserver.ThreadingTCPServer(("127.0.0.1", 0), _Session)
        self._server.daemon_threads = True
        self._server.fake = self
        Thread(target=self._server.serve_forever, daemon=True).start()

    def fail(self, *names: str) -> None:
        """Make the next connections fail, one name of ``FAILURES`` each."""
        with self._lock:
            self._failures.extend(names)

    def _next_failure(self) -> tuple[str, str | None] | None:
        with self._lock:
            self.connections += 1
            return FAILURES[self._failures.pop(0)] if self._failures else None

    def _store(self, content: bytes, recipients: list[str]) -> None:
        message = message_from_bytes(content, policy=policy.default)
        with self._lock:
            self.emails.append((message, list(recipients)))

    @property
    def env(self) -> dict[str, str]:
        """Environment of the email service that talks to this fake."""
        return {
            "EMAIL_SMTP_HOST": "localhost",
            "EMAIL_SMTP_PORT": str(self._server.server_address[1]),
            "EMAIL_SMTP_SECURITY": "starttls",
            "EMAIL_SMTP_USERNAME": USERNAME,
            "EMAIL_SMTP_PASSWORD": PASSWORD,
            "EMAIL_SMTP_TIMEOUT_SECONDS": "120",
            "EMAIL_SENDER": SENDER,
            "EMAIL_RECIPIENTS": ",".join(RECIPIENTS),
            "SSL_CERT_FILE": str(self.certificate),
        }

    def close(self) -> None:
        """Release a held message and stop the server."""
        self.released.set()
        self._server.shutdown()
        self._server.server_close()
