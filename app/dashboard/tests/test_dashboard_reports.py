"""Tests for the report service with a fake database client and renderer."""

import json
import re
from datetime import date, datetime, timezone
from pathlib import Path
from threading import Event, Thread

import pytest
from realclimate_contracts.analytics import AnalyticsFilter

from app.dashboard.exceptions import PdfRenderError, ReportBusyError
from app.dashboard.reports import (
    ReportService,
    describe_filter,
    embed_json,
)
from app.messaging.exceptions import RetryableMessageError

NOW = datetime(2026, 12, 18, 9, 5, 7, tzinfo=timezone.utc)


class FakeDb:
    """Return the same plain answers for every analytics query."""

    def __init__(self):
        self.calls = []
        self.failure = None

    def _answer(self, name, answer):
        self.calls.append(name)
        if self.failure:
            raise self.failure
        return answer

    def analytics_filters(self):
        return self._answer("filters", _Model({"products_count": 42}))

    def analytics_sales_series(self, selection):
        return self._answer(
            "sales",
            _Model({"points": [], "total_units": "0", "total_revenue": "0"}),
        )

    def analytics_price_series(self, selection):
        return self._answer("prices", _Model({"points": []}))

    def analytics_price_vs_sales(self, query):
        points = [
            {
                "article": "A-1",
                "name": "</script><b>Split</b>",
                "avg_price": "10.5",
                "units_sold": "3",
            }
        ]
        self.limit = query.limit
        return self._answer("scatter", _Model({"points": points, "correlation": 0.25}))

    def analytics_seasonality(self, query):
        return self._answer(
            f"season-{query.kind}", _Model({"kind": query.kind, "buckets": []})
        )


class _Model:
    """Stand-in for a contract model: ``model_dump`` returns the plain data."""

    def __init__(self, data):
        self.data = data
        self.products_count = data.get("products_count")

    def model_dump(self):
        return self.data


class FakeRenderer:
    """Record the page it is asked to print and write a fake PDF."""

    def __init__(self):
        self.pages = []
        self.failure = None

    def render(self, url, destination):
        if self.failure:
            raise self.failure
        path = Path(url.removeprefix("file://"))
        self.pages.append(path.read_text(encoding="utf-8"))
        destination.write_bytes(b"%PDF-fake")


@pytest.fixture
def static_dir(tmp_path):
    folder = tmp_path / "static"
    (folder / "vendor").mkdir(parents=True)
    (folder / "vendor" / "chart.umd.js").write_text("// chart", encoding="utf-8")
    return folder


@pytest.fixture
def db():
    return FakeDb()


@pytest.fixture
def renderer():
    return FakeRenderer()


@pytest.fixture
def service(tmp_path, static_dir, db, renderer):
    return ReportService(
        db,
        renderer,
        tmp_path / "reports",
        "http://127.0.0.1:6666/",
        static_dir,
        clock=lambda: NOW,
    )


def page_data(page):
    raw = re.search(
        r'<script type="application/json" id="report-data">(.*?)</script>',
        page,
        re.S,
    ).group(1)
    return json.loads(raw)


def test_create_stores_the_pdf_under_a_timestamped_name(service, tmp_path):
    report = service.create(AnalyticsFilter())

    assert report.name == "report-20261218-090507.pdf"
    assert report.size_bytes == len(b"%PDF-fake")
    assert report.created_at == NOW
    assert (tmp_path / "reports" / report.name).read_bytes() == b"%PDF-fake"


def test_a_second_report_in_the_same_second_gets_a_new_name(service):
    first = service.create(AnalyticsFilter())
    second = service.create(AnalyticsFilter())
    third = service.create(AnalyticsFilter())

    assert [first.name, second.name, third.name] == [
        "report-20261218-090507.pdf",
        "report-20261218-090507-2.pdf",
        "report-20261218-090507-3.pdf",
    ]


def test_the_page_points_the_browser_at_this_server_and_carries_the_data(
    service, renderer
):
    service.create(AnalyticsFilter(granularity="week"))

    page = renderer.pages[0]
    assert 'href="http://127.0.0.1:6666/report.css"' in page
    for script in ("vendor/chart.umd.js", "charts.js", "report.js"):
        assert f'src="http://127.0.0.1:6666/{script}"' in page
    data = page_data(page)
    assert data["generated_at"] == "18.12.2026 09:05"
    assert data["granularity"] == "week"
    assert data["products_count"] == 42
    assert data["scatter"]["correlation"] == 0.25
    assert data["season_month"]["kind"] == "month"
    assert data["season_weekday"]["kind"] == "weekday"


def test_untrusted_catalogue_text_cannot_break_out_of_the_page(service, renderer):
    service.create(AnalyticsFilter())

    page = renderer.pages[0]
    body = page.split('id="report-data">')[1].split("</script>")[0]
    assert "<" not in body and ">" not in body
    assert page_data(page)["scatter"]["points"][0]["name"] == "</script><b>Split</b>"
    assert "<b>Split</b>" not in page


def test_the_report_uses_the_scatter_limit_of_the_contract(service, db):
    service.create(AnalyticsFilter())

    assert db.limit == 300


def test_a_database_failure_is_raised_before_any_file_or_browser(
    service, db, renderer, tmp_path
):
    db.failure = RetryableMessageError("database down")

    with pytest.raises(RetryableMessageError):
        service.create(AnalyticsFilter())

    assert renderer.pages == []
    assert list((tmp_path / "reports").glob("*")) == []


def test_a_rendering_failure_is_raised_and_leaves_no_report(
    service, renderer, tmp_path
):
    renderer.failure = PdfRenderError("chromium crashed")

    with pytest.raises(PdfRenderError, match="chromium crashed"):
        service.create(AnalyticsFilter())

    assert list((tmp_path / "reports").glob("*")) == []


def test_a_missing_charts_library_is_reported_before_rendering(
    service, static_dir, renderer
):
    (static_dir / "vendor" / "chart.umd.js").unlink()

    with pytest.raises(PdfRenderError, match="charts library is missing"):
        service.create(AnalyticsFilter())

    assert renderer.pages == []


def test_only_one_report_is_built_at_a_time(service, renderer):
    started, release = Event(), Event()
    original = renderer.render

    def slow_render(url, destination):
        started.set()
        release.wait(5)
        original(url, destination)

    renderer.render = slow_render
    worker = Thread(target=service.create, args=(AnalyticsFilter(),))
    worker.start()
    assert started.wait(5)

    with pytest.raises(ReportBusyError):
        service.create(AnalyticsFilter())

    release.set()
    worker.join(5)
    assert service.create(AnalyticsFilter()).name.endswith("-2.pdf")


def test_the_lock_is_released_after_a_failure(service, renderer):
    renderer.failure = PdfRenderError("boom")
    with pytest.raises(PdfRenderError):
        service.create(AnalyticsFilter())

    renderer.failure = None

    assert service.create(AnalyticsFilter()).name


def test_path_of_finds_only_stored_reports(service):
    report = service.create(AnalyticsFilter())

    assert service.path_of(report.name).name == report.name
    assert service.path_of("report-20200101-000000.pdf") is None


@pytest.mark.parametrize(
    "name",
    [
        "../secret.pdf",
        "..%2Fsecret.pdf",
        "report-20261218-090507.pdf/../../x",
        "report-20261218-090507.txt",
        "report-2026.pdf",
        "other.pdf",
        "/etc/passwd",
        "",
        "report-20261218-090507.pdf\n",
    ],
)
def test_path_of_rejects_names_that_are_not_report_names(service, name):
    service.create(AnalyticsFilter())

    assert service.path_of(name) is None


def test_describe_filter_without_restrictions():
    assert describe_filter(AnalyticsFilter()) == [
        "Группировка: по дням",
        "Без других ограничений",
    ]


def test_describe_filter_names_every_restriction():
    selection = AnalyticsFilter(
        date_from=date(2026, 11, 1),
        date_to=date(2026, 12, 1),
        articles=["A-1", "A-2"],
        brands=["Haier"],
        categories=["Split"],
        price_min="10",
        price_max="20.5",
        in_stock_only=True,
        include_hidden=True,
        granularity="month",
    )

    assert describe_filter(selection) == [
        "Группировка: по месяцам",
        "Период: с 01.11.2026 по 01.12.2026",
        "Артикулы: A-1, A-2",
        "Бренды: Haier",
        "Папки каталога: Split",
        "Цена: от 10 до 20.5",
        "Только товары в наличии",
        "Включая скрытые товары",
    ]


def test_describe_filter_handles_open_ended_ranges_and_long_lists():
    selection = AnalyticsFilter(
        date_from=date(2026, 11, 1),
        articles=[f"A-{n}" for n in range(13)],
        price_max="5",
    )

    lines = describe_filter(selection)

    assert "Период: с 01.11.2026" in lines
    assert lines[2].endswith("A-9 и ещё 3")
    assert "Цена: до 5" in lines


def test_embed_json_escapes_everything_that_could_end_the_script():
    text = embed_json({"v": "</script><!-- & \u2028 \u2029 ёж"})

    for forbidden in ("<", ">", "&", "\u2028", "\u2029"):
        assert forbidden not in text
    assert json.loads(text)["v"] == "</script><!-- & \u2028 \u2029 ёж"


def test_describe_filter_with_only_an_end_date():
    lines = describe_filter(AnalyticsFilter(date_to=date(2026, 12, 1)))

    assert "Период: по 01.12.2026" in lines
