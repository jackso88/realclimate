"""Tests for network failures while refreshing the Google token."""

from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from google.auth.exceptions import TransportError

from app.downloader.reference.google_oauth import get_credentials

MODULE = "app.downloader.reference.google_oauth"


def test_network_failure_on_refresh_does_not_start_the_flow(tmp_path: Path) -> None:
    """A dropped connection is raised so that the request is retried.

    Args:
        tmp_path: Directory for the credential and token files.
    """
    creds_file = tmp_path / "client_secrets.json"
    creds_file.write_text("{}", encoding="utf-8")
    token_file = tmp_path / "token.json"
    token_file.write_text("{}", encoding="utf-8")
    credentials = MagicMock(valid=False, expired=True, refresh_token="token")
    credentials.refresh.side_effect = TransportError("Connection reset by peer")

    with (
        patch(
            f"{MODULE}.UserCredentials.from_authorized_user_file",
            return_value=credentials,
        ),
        patch(f"{MODULE}.Request"),
        patch(f"{MODULE}.InstalledAppFlow.from_client_secrets_file") as flow,
        pytest.raises(TransportError),
    ):
        get_credentials(creds_file, token_file, ("scope",))

    flow.assert_not_called()
