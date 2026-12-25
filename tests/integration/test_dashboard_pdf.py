"""PDF reports printed by a real Chromium from real analytics."""

import os
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from tests.integration.dashboard_support import (
    pdf_images,
    pdf_text,
    slow_browser,
)
from tests.integration.support import REPO_ROOT, wait_until

PDF = "/api/exports/pdf"
CHROMIUM = os.environ.get("CHROMIUM_BINARY", "chromium")


@pytest.fixture
def database(make_database, start_db_service) -> str:
    url = make_database(migrated=True)
    start_db_service(url)
    return url


def create(dashboard, **params) -> tuple[dict, Path]:
    """Create a report and return its description and downloaded file."""
    response = dashboard.http.post(PDF, params=params)
    assert response.status_code == 201, f"{response.text}\n{dashboard.service.output()}"
    report = response.json()
    download = dashboard.http.get(report["url"])
    assert download.status_code == 200
    assert download.headers["content-type"] == "application/pdf"
    assert download.content.startswith(b"%PDF")
    assert len(download.content) == report["size_bytes"]
    stored = dashboard.reports_dir / report["name"]
    assert stored.read_bytes() == download.content
    return report, stored


def test_a_report_shows_the_figures_and_draws_the_charts(
    seeded_database, start_dashboard
):
    _, path = create(start_dashboard(), granularity="month", brand=["Daikin", "Midea"])

    text = pdf_text(path)
    for expected in (
        "Аналитика каталога",
        "Группировка: по месяцам",
        "Бренды: Daikin, Midea",
        "Лидеры продаж",
        "Кондиционер Север",
        "Канальный блок",
        # Catalogue text stays text, it does not become markup.
        "</script>",
    ):
        assert expected in text
    assert "Нет данных" not in text
    assert "Библиотека графиков не загружена" not in text
    assert pdf_images(path) >= 5


def test_a_report_of_an_empty_slice_says_so(database, start_dashboard):
    _, path = create(start_dashboard())

    assert "Нет данных" in pdf_text(path)
    assert pdf_images(path) == 0


def test_reports_are_kept_and_never_overwritten(database, start_dashboard):
    first_dashboard = start_dashboard()
    first, _ = create(first_dashboard)
    second, _ = create(first_dashboard)
    assert first["name"] != second["name"]
    first_dashboard.service.stop()

    after_restart = start_dashboard()

    for report in (first, second):
        assert after_restart.http.get(report["url"]).status_code == 200
    assert not list(after_restart.reports_dir.glob("*.part"))


@pytest.mark.parametrize(
    "name", ["report-20200101-000000.pdf", "notes.pdf", "..%2F..%2Fetc%2Fpasswd"]
)
def test_only_existing_reports_can_be_downloaded(start_dashboard, name):
    assert start_dashboard().http.get(f"{PDF}/{name}").status_code == 404


def test_only_one_report_is_printed_at_a_time(database, start_dashboard, tmp_path):
    browser = slow_browser(tmp_path, 3, CHROMIUM)
    dashboard = start_dashboard(CHROMIUM_BINARY=str(browser))

    with ThreadPoolExecutor(1) as pool:
        running = pool.submit(dashboard.http.post, PDF)
        # The folder appears once the first request holds the lock.
        wait_until(dashboard.reports_dir.is_dir)
        refused = dashboard.http.post(PDF)

        assert refused.status_code == 429
        assert running.result().status_code == 201
    assert dashboard.http.post(PDF).status_code == 201


@pytest.mark.parametrize("failure", ["missing", "hanging"])
def test_a_broken_browser_leaves_no_file(database, start_dashboard, tmp_path, failure):
    browser = (
        tmp_path / "no-such-browser"
        if failure == "missing"
        else slow_browser(tmp_path, 5, CHROMIUM)
    )
    dashboard = start_dashboard(
        CHROMIUM_BINARY=str(browser), DASHBOARD_PDF_TIMEOUT_SECONDS="1"
    )

    response = dashboard.http.post(PDF)

    assert response.status_code == 500
    assert response.json() == {"detail": "The PDF report could not be created"}
    assert list(dashboard.reports_dir.iterdir()) == []


def test_no_browser_is_started_without_data(
    make_database, start_db_service, start_dashboard
):
    start_db_service(make_database())  # no tables yet: every query fails
    dashboard = start_dashboard()

    assert dashboard.http.post(PDF).status_code == 503
    assert not dashboard.reports_dir.exists()


def test_the_tests_draw_with_the_charts_library_of_the_dashboard_image():
    def assets_stage(name: str) -> str:
        text = (REPO_ROOT / "deploy" / "docker" / name).read_text("utf-8")
        return text.split("FROM python:")[0].strip()

    assert assets_stage("Dockerfile.test") == assets_stage("Dockerfile.dashboard")
