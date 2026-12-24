"""Retry classification of real HTTP error responses."""

import pytest
import requests

from app.messaging.retry import is_retryable_transport_error


@pytest.mark.parametrize(
    ("status", "retryable"),
    [(403, False), (404, False), (429, True), (500, True), (503, True)],
)
def test_a_real_error_response_is_classified_by_its_status(status, retryable):
    response = requests.Response()
    response.status_code = status
    error = requests.HTTPError(response=response)

    assert is_retryable_transport_error(error) is retryable
