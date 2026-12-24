"""The reference downloader with Google Sheets replaced by a local file.

Run as ``python -m tests.integration.google_fake``. The real service starts
with its real ``gspread`` client; only the HTTP transport to the Sheets API
answers from the JSON file named by ``FAKE_SHEET_FILE``. The file is read on
every request, so a test changes the sheet or the failure while the service
runs.
"""

import json
import os
from pathlib import Path

import requests
from requests.adapters import HTTPAdapter

from app.downloader.reference import consumer

SHEETS_API = "https://sheets.googleapis.com/v4/spreadsheets/"
SHEET_NAME = "Catalogue"


def _send(_adapter, request, **_kwargs) -> requests.Response:
    """Answer one Sheets API request; refuse any other address.

    Args:
        _adapter: Adapter the request was sent through.
        request: Prepared HTTP request.
        **_kwargs: Transport options, which the fake does not need.

    Returns:
        The response Google would give for the current state of the file.
    """
    if not request.url.startswith(SHEETS_API):
        raise requests.ConnectionError(f"Unexpected request to {request.url}")
    state = json.loads(Path(os.environ["FAKE_SHEET_FILE"]).read_text("utf-8"))
    status = state.get("status", 200)
    if status != 200:
        body = {"error": {"code": status, "message": "fake failure", "status": "X"}}
    elif "/values/" in request.url:
        body = {"values": state["rows"]}
    else:
        sheet = {"sheetId": 0, "title": SHEET_NAME, "index": 0}
        body = {
            "properties": {"title": "Supplier"},
            "sheets": [{"properties": sheet}],
        }
    response = requests.Response()
    response.status_code = status
    response._content = json.dumps(body).encode("utf-8")
    response.headers["Content-Type"] = "application/json"
    response.url = request.url
    response.request = request
    return response


if __name__ == "__main__":
    HTTPAdapter.send = _send
    consumer.main()
