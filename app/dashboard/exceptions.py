"""Exceptions raised while creating PDF reports."""


class ReportError(Exception):
    """A report could not be created."""


class ReportBusyError(ReportError):
    """Another report is being created; only one runs at a time."""


class PdfRenderError(ReportError):
    """The headless browser failed to turn the report page into a PDF."""
