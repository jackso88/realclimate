"""A running dashboard and the catalogue history its tests look at."""

import socket
import subprocess
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

import httpx

from tests.integration.db_support import chunk, moment, product
from tests.integration.support import ServiceProcess, wait_until

# Text that would end the report's data element if it were not escaped.
HOSTILE_NAME = "</script><script>document.body.remove()</script> <b>&"


def free_port() -> int:
    """Return a TCP port that nothing listens on at the moment."""
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


@dataclass
class Dashboard:
    """The dashboard process of one test and an HTTP client for it."""

    service: ServiceProcess
    http: httpx.Client
    reports_dir: Path

    def get(self, path: str, **params) -> dict:
        """Return the JSON of a request that has to succeed."""
        response = self.http.get(path, params=params)
        assert response.status_code == 200, f"{response.text}\n{self.service.output()}"
        return response.json()


def wait_for_http(service: ServiceProcess, http: httpx.Client) -> None:
    """Wait until the HTTP server of a started dashboard answers."""

    def answers() -> bool:
        assert service.process.poll() is None, service.output()
        try:
            return http.get("/api/health").status_code == 200
        except httpx.TransportError:
            return False

    wait_until(answers, message="The dashboard did not start serving")


@contextmanager
def running_dashboards(start_service, reports_dir: Path, excluded_csv: Path):
    """Yield a factory of running dashboards and close their HTTP clients."""
    clients: list[httpx.Client] = []

    def factory(**env: str) -> Dashboard:
        port = free_port()
        service = start_service(
            "app.dashboard.main",
            {
                "DASHBOARD_HOST": "127.0.0.1",
                "DASHBOARD_PORT": str(port),
                "EXCLUDED_CSV_PATH": str(excluded_csv),
                "REPORTS_DIR": str(reports_dir),
                **env,
            },
        )
        client = httpx.Client(
            base_url=f"http://127.0.0.1:{port}", timeout=90, trust_env=False
        )
        clients.append(client)
        wait_for_http(service, client)
        return Dashboard(service, client, reports_dir)

    try:
        yield factory
    finally:
        for client in clients:
            client.close()


def slow_browser(folder: Path, seconds: float, chromium: str) -> Path:
    """Write a browser command that waits before it starts the real Chromium.

    Args:
        folder: Where the script is written.
        seconds: Delay before the browser starts.
        chromium: The real browser command.

    Returns:
        The path to use as ``CHROMIUM_BINARY``.
    """
    script = folder / "slow-chromium"
    script.write_text(f'#!/bin/sh\nsleep {seconds}\nexec {chromium} "$@"\n', "utf-8")
    script.chmod(0o755)
    return script


def pdf_text(path: Path) -> str:
    """Return the text of a PDF with whitespace collapsed."""
    result = subprocess.run(
        ["pdftotext", "-layout", str(path), "-"],
        capture_output=True,
        text=True,
        check=True,
    )
    return " ".join(result.stdout.split())


def pdf_images(path: Path) -> int:
    """Count the raster images of a PDF; every drawn chart canvas is one."""
    result = subprocess.run(
        ["pdfimages", "-list", str(path)], capture_output=True, text=True, check=True
    )
    # Two header lines; soft masks are listed as their own rows.
    return sum(line.split()[2] == "image" for line in result.stdout.splitlines()[2:])


def seed_history(db_client) -> None:
    """Record three snapshots with sales, a delivery and a hidden product.

    Visible sales: 12 units (2000) on 12 January and 11 units (2730) on
    3 February. The hidden ``H-4`` sold another 5 units (250) in January.
    """

    def item(article, price, amount, name, brand, category, hidden=False):
        return product(
            article,
            price,
            amount,
            name=name,
            brand=brand,
            category=category,
            hidden=hidden,
        )

    def snapshot(run, day, a, b, c, h):
        return chunk(
            run,
            day,
            item("A-1", a[0], a[1], "Кондиционер Север", "Daikin", "Split"),
            item("B-2", "200", b, HOSTILE_NAME, "Midea", "Multi"),
            item("C-3", "300", c, "Канальный блок", "Daikin", "Multi"),
            item("H-4", "50", h, "Снятая модель", "Midea", "Split", hidden=True),
        )

    for part in (
        snapshot("s-1", moment(1, 5), ("100", "10"), "10", "10", "10"),
        snapshot("s-2", moment(1, 12), ("100", "4"), "6", "8", "5"),
        snapshot("s-3", moment(2, 3), ("110", "1"), "20", "0", "5"),
    ):
        db_client.ingest_catalog_chunk(part)
