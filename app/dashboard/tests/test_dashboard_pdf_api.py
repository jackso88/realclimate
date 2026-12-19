"""Tests for the PDF endpoints of the dashboard API."""

from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from app.dashboard.api import STATIC_DIR, create_app
from app.dashboard.exceptions import PdfRenderError, ReportBusyError
from app.dashboard.models import MonitoringReport
from app.dashboard.reports import ReportFile

CREATED = datetime(2026, 12, 18, 9, 5, 7, tzinfo=timezone.utc)


class FakeReports:
    """Stand-in for the report service that records the requested slice."""

    def __init__(self, tmp_path):
        self.tmp_path = tmp_path
        self.selections = []
        self.failure = None

    def create(self, selection):
        self.selections.append(selection)
        if self.failure:
            raise self.failure
        path = self.tmp_path / "report-20261218-090507.pdf"
        path.write_bytes(b"%PDF-fake")
        return ReportFile("report-20261218-090507.pdf", 9, CREATED)

    def path_of(self, name):
        path = self.tmp_path / name
        return path if name == "report-20261218-090507.pdf" and path.is_file() else None


@pytest.fixture
def reports(tmp_path):
    return FakeReports(tmp_path)


@pytest.fixture
def client(reports):
    monitoring = SimpleNamespace(
        report=lambda: MonitoringReport(
            generated_at=1.0, heartbeats_listening=True, services=[], lag=[]
        )
    )
    app = create_app(
        SimpleNamespace(), monitoring, STATIC_DIR / "none.csv", reports=reports
    )
    return TestClient(app)


def test_creating_a_report_returns_where_to_download_it(client, reports):
    response = client.post(
        "/api/exports/pdf",
        params=[
            ("brand", "Haier"),
            ("granularity", "week"),
            ("date_from", "2026-11-01"),
        ],
    )

    assert response.status_code == 201
    assert response.json() == {
        "name": "report-20261218-090507.pdf",
        "size_bytes": 9,
        "created_at": "2026-12-18T09:05:07+00:00",
        "url": "/api/exports/pdf/report-20261218-090507.pdf",
    }
    selection = reports.selections[0]
    assert selection.brands == ["Haier"]
    assert selection.granularity == "week"


def test_an_invalid_slice_is_rejected_before_a_report_starts(client, reports):
    response = client.post(
        "/api/exports/pdf",
        params={"date_from": "2026-12-02", "date_to": "2026-12-01"},
    )

    assert response.status_code == 422
    assert reports.selections == []


def test_a_busy_service_answers_429(client, reports):
    reports.failure = ReportBusyError("busy")

    response = client.post("/api/exports/pdf")

    assert response.status_code == 429
    assert "already being created" in response.json()["detail"]


def test_a_rendering_failure_answers_500_without_internal_details(client, reports):
    reports.failure = PdfRenderError("chromium exploded at /secret/path")

    response = client.post("/api/exports/pdf")

    assert response.status_code == 500
    assert "secret" not in response.text


def test_a_stored_report_can_be_downloaded(client):
    created = client.post("/api/exports/pdf").json()

    response = client.get(created["url"])

    assert response.status_code == 200
    assert response.headers["content-type"] == "application/pdf"
    assert "report-20261218-090507.pdf" in response.headers["content-disposition"]
    assert response.content == b"%PDF-fake"


@pytest.mark.parametrize("name", ["report-20200101-000000.pdf", "nothing.pdf"])
def test_an_unknown_report_is_a_404(client, name):
    assert client.get(f"/api/exports/pdf/{name}").status_code == 404


def test_the_pdf_endpoints_are_not_offered_without_a_report_service():
    monitoring = SimpleNamespace()
    client = TestClient(create_app(SimpleNamespace(), monitoring, STATIC_DIR / "x.csv"))

    assert client.post("/api/exports/pdf").status_code in (404, 405)
    assert client.get("/api/exports/pdf/report-20261218-090507.pdf").status_code == 404
