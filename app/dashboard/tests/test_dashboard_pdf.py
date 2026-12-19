"""Tests for the Chromium PDF renderer with a fake process runner."""

import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest

from app.dashboard.exceptions import PdfRenderError
from app.dashboard.pdf import PdfRenderer

PDF = b"%PDF-1.7 fake report"


class FakeRunner:
    """Behave like ``subprocess.run``: write the requested file or fail."""

    def __init__(self, content=PDF, returncode=0, stderr="", error=None):
        self.content = content
        self.returncode = returncode
        self.stderr = stderr
        self.error = error
        self.calls = []

    def __call__(self, command, **kwargs):
        self.calls.append((command, kwargs))
        if self.error:
            raise self.error
        target = next(
            part.split("=", 1)[1]
            for part in command
            if part.startswith("--print-to-pdf=")
        )
        if self.content is not None:
            Path(target).write_bytes(self.content)
        return SimpleNamespace(returncode=self.returncode, stderr=self.stderr)


def make_renderer(runner, **options):
    return PdfRenderer("chromium-test", 12.5, runner, **options)


def test_render_saves_the_pdf_and_leaves_no_partial_file(tmp_path):
    runner = FakeRunner()
    destination = tmp_path / "reports" / "out.pdf"

    make_renderer(runner).render("file:///tmp/page.html", destination)

    assert destination.read_bytes() == PDF
    assert [path.name for path in destination.parent.iterdir()] == ["out.pdf"]


def test_render_runs_headless_chromium_on_the_page(tmp_path):
    runner = FakeRunner()

    make_renderer(runner).render("file:///tmp/page.html", tmp_path / "out.pdf")

    command, options = runner.calls[0]
    assert command[0] == "chromium-test"
    assert command[-1] == "file:///tmp/page.html"
    for flag in ("--headless", "--no-sandbox", "--no-pdf-header-footer"):
        assert flag in command
    assert any(part.startswith("--user-data-dir=") for part in command)
    assert options["timeout"] == 12.5
    assert options["capture_output"] is True


def test_render_replaces_an_existing_file_only_after_success(tmp_path):
    destination = tmp_path / "out.pdf"
    destination.write_bytes(b"%PDF-old")

    with pytest.raises(PdfRenderError):
        make_renderer(FakeRunner(content=b"not a pdf")).render("x", destination)

    assert destination.read_bytes() == b"%PDF-old"
    assert not (tmp_path / "out.pdf.part").exists()


def test_a_missing_browser_is_reported(tmp_path):
    runner = FakeRunner(error=FileNotFoundError())

    with pytest.raises(PdfRenderError, match="was not found: chromium-test"):
        make_renderer(runner).render("x", tmp_path / "out.pdf")


def test_a_hung_browser_is_stopped_and_reported(tmp_path):
    runner = FakeRunner(error=subprocess.TimeoutExpired("chromium", 12.5))

    with pytest.raises(PdfRenderError, match="did not finish in 12.5 seconds"):
        make_renderer(runner).render("x", tmp_path / "out.pdf")


@pytest.mark.parametrize("content", [None, b"", b"<html>error</html>"])
def test_output_that_is_not_a_pdf_is_an_error(tmp_path, content):
    runner = FakeRunner(content=content, returncode=1, stderr="crashed")

    with pytest.raises(PdfRenderError, match="exit code 1"):
        make_renderer(runner).render("x", tmp_path / "out.pdf")

    assert list(tmp_path.iterdir()) == []


def test_browser_errors_are_logged_without_secrets(tmp_path, caplog):
    runner = FakeRunner(content=None, returncode=2, stderr="token=abc failed")

    with pytest.raises(PdfRenderError):
        make_renderer(runner).render("x", tmp_path / "out.pdf")

    assert "token=<redacted>" in caplog.text
    assert "abc" not in caplog.text


def test_a_leftover_partial_file_does_not_confuse_a_new_rendering(tmp_path):
    (tmp_path / "out.pdf.part").write_bytes(PDF)

    with pytest.raises(PdfRenderError):
        make_renderer(FakeRunner(content=None)).render("x", tmp_path / "out.pdf")

    assert list(tmp_path.iterdir()) == []
