"""The real rate limiter on Redis, and the spacing of requests to the CMS."""

import socket
from itertools import pairwise

import pytest

from app.messaging.exceptions import RemoteServiceError, RetryableMessageError
from app.messaging.rate_limit_client import RateLimitClient

INTERVAL = 0.3


def client(cms_services, timeout: float = 30) -> RateLimitClient:
    return RateLimitClient(cms_services.bus.bootstrap_servers, "it", timeout)


def test_all_cms_requests_of_all_services_share_one_quota(cms, cms_services):
    cms_services.limiter(interval_ms=int(INTERVAL * 1000))
    cms_services.auth()
    cms_services.downloader()

    run = cms_services.download()

    assert cms_services.downloads(run)
    # The JavaScript redirect is a request of its own and counts as well.
    times = sorted(request.at for request in cms.requests)
    assert len(times) >= 8
    # Permits are spaced in Redis; a little jitter is added on the way here.
    assert min(b - a for a, b in pairwise(times)) >= INTERVAL * 0.7
    assert times[-1] - times[0] >= INTERVAL * (len(times) - 1) * 0.9


def test_an_unknown_bucket_is_refused(cms_services):
    cms_services.limiter()

    with pytest.raises(RemoteServiceError, match="Unknown rate-limit bucket"):
        client(cms_services).acquire("unknown:bucket")


def test_a_missing_redis_is_a_retryable_error(cms_services):
    with socket.socket() as unused:
        unused.bind(("127.0.0.1", 0))
        port = unused.getsockname()[1]
    cms_services.limiter(redis_url=f"redis://127.0.0.1:{port}/0")

    with pytest.raises(RetryableMessageError, match="Redis backend"):
        client(cms_services).acquire("cms:account")


def test_a_silent_limiter_times_out(cms_services):
    with pytest.raises(RetryableMessageError, match="did not answer"):
        client(cms_services, timeout=2).acquire("cms:account")
