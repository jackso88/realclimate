"""Dashboard scenarios that need a database service of their own, or none."""

from realclimate_contracts.topics import DB_REQUESTS

from tests.integration.catalogue_support import current_row, item, sheet
from tests.integration.kafka_support import skip_to_end
from tests.integration.support import migrate


def test_the_api_answers_again_once_the_database_recovers(
    make_database, start_db_service, start_dashboard
):
    url = make_database()  # no tables yet: every query fails
    start_db_service(url)
    dashboard = start_dashboard()

    assert dashboard.http.get("/api/filters").status_code == 503

    migrate(url)
    assert dashboard.get("/api/filters")["products_count"] == 0


def test_a_silent_database_service_gives_503(start_dashboard):
    dashboard = start_dashboard(DASHBOARD_DB_TIMEOUT_SECONDS="2")

    response = dashboard.http.get("/api/filters")
    # The unanswered request must not reach the service of a later test.
    skip_to_end("db-service", DB_REQUESTS)

    assert response.status_code == 503
    assert response.json() == {"detail": "The database is temporarily unavailable"}


def test_the_page_and_its_files_are_served(start_dashboard):
    dashboard = start_dashboard()

    assert "<html" in dashboard.http.get("/").text
    for name in ("app.js", "charts.js", "style.css", "vendor/chart.umd.js"):
        assert dashboard.http.get(f"/{name}").status_code == 200, name


def test_the_excluded_csv_of_a_real_run_is_downloaded(
    make_database,
    start_db_service,
    start_core,
    start_reference_downloader,
    start_dashboard,
    pipeline,
    fake_sheet,
    excluded_csv,
):
    start_db_service(make_database(migrated=True))
    dashboard = start_dashboard()
    assert dashboard.http.get("/api/exports/excluded").status_code == 404
    start_core()
    start_reference_downloader()
    fake_sheet.show(sheet(item("A-1"), item("ДУБЛЬ-1"), item("дубль-1")))

    pipeline.run([current_row("A-1")])
    response = dashboard.http.get("/api/exports/excluded")

    assert response.status_code == 200
    assert response.content == excluded_csv.read_bytes()
    assert "Дубль артикула" in response.content.decode("utf-8-sig")
    assert response.headers["content-type"].startswith("text/csv")
    assert "for_zalivka_excluded.csv" in response.headers["content-disposition"]


def test_no_browser_is_started_without_data(
    make_database, start_db_service, start_dashboard
):
    start_db_service(make_database())  # no tables yet: every query fails
    dashboard = start_dashboard()

    assert dashboard.http.post("/api/exports/pdf").status_code == 503
    assert not dashboard.reports_dir.exists()
