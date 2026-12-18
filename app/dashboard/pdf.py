"""Turn an HTML page into a PDF file with headless Chromium."""

import logging
import os
import subprocess
import tempfile
from collections.abc import Callable
from pathlib import Path
from typing import Any

from app.dashboard.exceptions import PdfRenderError
from app.messaging.kafka import sanitize_error

logger = logging.getLogger(__name__)
PDF_SIGNATURE = b"%PDF"
STDERR_EXCERPT_CHARS = 500


class PdfRenderer:
    """Print a page to PDF by running the Chromium command line.

    The page must be complete when it finishes loading: the browser prints as
    soon as the ``load`` event fires and does not wait for later scripts.

    Args:
        binary: Chromium executable name or path.
        timeout_seconds: Longest time one rendering may take.
        runner: Function with the signature of ``subprocess.run``; replaceable
            in tests.
    """

    def __init__(
        self,
        binary: str = "chromium",
        timeout_seconds: float = 60,
        runner: Callable[..., Any] = subprocess.run,
    ) -> None:
        self.binary = binary
        self.timeout_seconds = timeout_seconds
        self._runner = runner

    def render(self, url: str, destination: Path) -> None:
        """Render a page and save the PDF atomically.

        The PDF is written next to its destination and renamed once complete,
        so a reader never sees a half-written file and a failed rendering
        leaves nothing behind.

        Args:
            url: Address of the page; ``file://`` and ``http://`` both work.
            destination: Where the finished PDF is stored.

        Raises:
            PdfRenderError: If the browser is missing, times out, fails, or
                produces something that is not a PDF.
        """
        destination.parent.mkdir(parents=True, exist_ok=True)
        partial = destination.with_name(destination.name + ".part")
        partial.unlink(missing_ok=True)
        with tempfile.TemporaryDirectory(prefix="chromium-profile-") as profile:
            command = [
                self.binary,
                "--headless",
                # The container runs as root, where Chromium refuses to start
                # with its own sandbox; the container is the isolation.
                "--no-sandbox",
                "--disable-gpu",
                "--disable-dev-shm-usage",
                "--disable-crash-reporter",
                "--hide-scrollbars",
                "--no-pdf-header-footer",
                f"--user-data-dir={profile}",
                f"--print-to-pdf={partial}",
                url,
            ]
            try:
                result = self._runner(
                    command,
                    capture_output=True,
                    text=True,
                    timeout=self.timeout_seconds,
                    check=False,
                )
            except FileNotFoundError as error:
                raise PdfRenderError(
                    f"Chromium was not found: {self.binary}"
                ) from error
            except subprocess.TimeoutExpired as error:
                partial.unlink(missing_ok=True)
                raise PdfRenderError(
                    f"Chromium did not finish in {self.timeout_seconds:g} seconds"
                ) from error
        if not self._is_pdf(partial):
            partial.unlink(missing_ok=True)
            excerpt = sanitize_error((result.stderr or "")[-STDERR_EXCERPT_CHARS:])
            logger.error("Chromium exited with %s: %s", result.returncode, excerpt)
            raise PdfRenderError(
                f"Chromium did not produce a PDF (exit code {result.returncode})"
            )
        os.replace(partial, destination)

    @staticmethod
    def _is_pdf(path: Path) -> bool:
        """Whether the file exists and starts with the PDF signature."""
        if not path.is_file():
            return False
        with path.open("rb") as stream:
            return stream.read(len(PDF_SIGNATURE)) == PDF_SIGNATURE
