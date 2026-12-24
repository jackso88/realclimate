"""admin_auth against the fake CMS: login, session cache and expiry."""

import time
import uuid

import pytest
from realclimate_contracts import topics

from app.admin_auth.producer import request_session
from app.messaging.exceptions import (
    RemoteServiceError,
    RequestTimeoutError,
    RetryableMessageError,
)
from tests.integration.cms_fake import API, Fault


@pytest.fixture
def auth(cms_services):
    """The rate limiter and admin_auth; returns a way to ask for a session."""
    cms_services.limiter()

    def start(**env: str):
        cms_services.auth(**env)
        group = f"it-auth-{uuid.uuid4().hex}"
        return lambda: request_session(
            cms_services.bus, topics.ADMIN_AUTH_CURRENT_RESPONSES, group
        )

    return start


def test_a_login_is_cached_and_its_session_works(cms, auth):
    ask = auth()

    first = ask()
    second = ask()

    assert first.cookies.get("sid") == second.cookies.get("sid")
    assert len(cms.calls("login")) == 1
    [mosaic] = cms.calls("mosaic")
    assert mosaic.query["ver_id"] == ["1"] and mosaic.query["design_id"] == ["2"]
    # The restored session is accepted by the CMS from another process.
    assert first.get(f"{cms.origin}{API}/file/", timeout=5).status_code == 200


def test_the_session_is_renewed_after_the_cache_ttl(cms, auth):
    ask = auth(ADMIN_AUTH_SESSION_CACHE_TTL_SECONDS="1")
    first = ask()

    time.sleep(1.5)
    second = ask()

    assert first.cookies.get("sid") != second.cookies.get("sid")
    assert len(cms.calls("login")) == 2


@pytest.mark.parametrize(
    ("route", "fault", "message"),
    [
        ("login", Fault(503), "503"),
        ("login", Fault(body="<html>no redirect</html>"), "redirect"),
        ("mosaic", Fault(500), "500"),
        ("redirect", Fault(0), "Connection"),
    ],
)
def test_a_failed_login_is_reported_and_not_cached(cms, auth, route, fault, message):
    ask = auth()
    cms.fail(route, fault)

    # Only a failure that may clear by itself is marked for a retry.
    permanent = message == "redirect" and route == "login"
    error_type = RemoteServiceError if permanent else RetryableMessageError

    with pytest.raises(error_type, match=message) as failure:
        ask()

    assert "dummy=access" not in str(failure.value)
    assert ask().cookies.get("sid")
    assert len(cms.calls("login")) == 2


def test_a_wrong_password_is_reported(cms, auth):
    ask = auth(TAPTOP_PASSWORD="wrong")

    with pytest.raises(RemoteServiceError, match="redirect"):
        ask()


def test_a_silent_auth_service_times_out(cms_services):
    with pytest.raises(RequestTimeoutError):
        request_session(
            cms_services.bus,
            topics.ADMIN_AUTH_CURRENT_RESPONSES,
            f"it-auth-{uuid.uuid4().hex}",
            timeout=2,
        )
