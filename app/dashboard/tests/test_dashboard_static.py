"""Tests for the dashboard page that the API serves at the root."""

import re
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from app.dashboard.api import STATIC_DIR, create_app
from app.dashboard.models import MonitoringReport

INDEX = (STATIC_DIR / "index.html").read_text(encoding="utf-8")
SCRIPT = (STATIC_DIR / "app.js").read_text(encoding="utf-8")


def make_client(static_dir=STATIC_DIR):
    monitoring = SimpleNamespace(
        report=lambda: MonitoringReport(
            generated_at=1.0, heartbeats_listening=True, services=[], lag=[]
        )
    )
    app = create_app(SimpleNamespace(), monitoring, STATIC_DIR / "none.csv", static_dir)
    return TestClient(app)


def test_the_root_serves_the_page():
    response = make_client().get("/")

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/html")
    assert "<title>Аналитика каталога" in response.text


@pytest.mark.parametrize(
    "path,content_type",
    [("/app.js", "javascript"), ("/style.css", "text/css")],
)
def test_page_assets_are_served(path, content_type):
    response = make_client().get(path)

    assert response.status_code == 200
    assert content_type in response.headers["content-type"]


def test_api_routes_win_over_the_page():
    response = make_client().get("/api/health")

    assert response.json() == {"status": "ok"}


def test_unknown_files_are_not_found():
    assert make_client().get("/missing.js").status_code == 404


def test_the_api_can_run_without_the_page():
    assert make_client(static_dir=None).get("/").status_code == 404


def test_the_page_loads_the_charts_library_before_its_own_script():
    scripts = re.findall(r'<script src="([^"]+)"', INDEX)

    assert scripts == ["vendor/chart.umd.js", "charts.js", "app.js"]


def test_every_element_the_script_looks_up_exists_in_the_page():
    ids = set(re.findall(r'(?:\$|showError)\("#([a-z][\w-]*)"', SCRIPT))
    ids |= {f"chart-{key}" for key in ("sales", "prices", "scatter", "season")}
    page_ids = set(re.findall(r'\bid="([^"]+)"', INDEX))

    assert ids
    assert ids - page_ids == set()


def test_every_form_field_the_script_reads_exists_in_the_page():
    fields = set(re.findall(r"elements\.(\w+)", SCRIPT))
    page_names = set(re.findall(r'\bname="([^"]+)"', INDEX))

    assert fields
    assert fields - page_names == set()


def test_the_script_never_writes_catalogue_text_as_html():
    assert "innerHTML" not in SCRIPT
    assert "insertAdjacentHTML" not in SCRIPT


REPORT = (STATIC_DIR.parent / "templates" / "report.html").read_text(encoding="utf-8")
REPORT_SCRIPT = (STATIC_DIR / "report.js").read_text(encoding="utf-8")


def test_the_report_loads_its_scripts_in_dependency_order():
    scripts = re.findall(r'<script src="\$base/([^"]+)"', REPORT)

    assert scripts == ["vendor/chart.umd.js", "charts.js", "report.js"]


def test_every_element_the_report_script_looks_up_exists_in_the_report():
    ids = set(re.findall(r'(?:byId|drawReportChart)\("([a-z][\w-]*)"', REPORT_SCRIPT))
    page_ids = set(re.findall(r'\bid="([^"]+)"', REPORT))

    assert ids
    assert ids - page_ids == set()


def test_the_report_stylesheet_and_scripts_are_served_to_the_browser():
    client = make_client()

    for path in ("/report.css", "/report.js", "/charts.js"):
        assert client.get(path).status_code == 200


def test_the_report_script_never_writes_catalogue_text_as_html():
    assert "innerHTML" not in REPORT_SCRIPT
