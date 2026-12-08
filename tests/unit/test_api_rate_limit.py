"""Tests for API request pacing (``rate_limit``)."""

import json
import logging
import threading
import time
from unittest.mock import patch

import pytest
import requests
from requests.adapters import HTTPAdapter

from dlt_saga.pipelines.api.base import BaseApiPipeline
from dlt_saga.pipelines.api.config import ApiConfig, RateLimit
from dlt_saga.pipelines.api.rate_limit import (
    RateLimitedHTTPAdapter,
    RequestRateLimiter,
)


class _Clock:
    def __init__(self):
        self.now = 100.0

    def __call__(self):
        return self.now


class _Pipeline(BaseApiPipeline):
    """Drives the real request path; tests stub the transport underneath it."""

    def __init__(self, **overrides):
        cfg = {"base_url": "https://api.example.com", "endpoint": "/data"}
        cfg.update(overrides)
        self.api_config = self._create_api_config(cfg)
        self.logger = logging.getLogger("test")


def _response(status=200):
    resp = requests.Response()
    resp.status_code = status
    resp._content = json.dumps({"data": []}).encode()
    resp.url = "https://api.example.com/data"
    return resp


@pytest.mark.unit
class TestRequestRateLimiter:
    def test_admits_up_to_the_limit_at_once(self):
        limiter = RequestRateLimiter(2, 10, clock=_Clock())
        limiter.acquire()
        limiter.acquire()
        assert limiter._delay(100.0) is None  # both in flight: wait for one to finish

    def test_slot_frees_per_seconds_after_the_response(self):
        clock = _Clock()
        limiter = RequestRateLimiter(2, 10, clock=clock)
        limiter.acquire()
        limiter.acquire()
        clock.now = 101.0
        limiter.release()
        clock.now = 103.0
        limiter.release()
        assert limiter._delay(105.0) == pytest.approx(6.0)  # 101 + 10 - 105
        assert limiter._delay(111.0) == 0

    def test_expired_completions_are_dropped(self):
        clock = _Clock()
        limiter = RequestRateLimiter(1, 5, clock=clock)
        limiter.acquire()
        limiter.release()
        assert limiter._delay(105.0) == 0
        assert not limiter._completed

    def test_blocks_across_threads_until_a_slot_frees(self):
        limiter = RequestRateLimiter(1, 0.2)
        limiter.acquire()
        admitted = threading.Event()

        def _second():
            limiter.acquire()
            admitted.set()

        thread = threading.Thread(target=_second)
        thread.start()
        assert not admitted.wait(0.05)  # first still in flight
        released_at = time.monotonic()
        limiter.release()
        assert admitted.wait(2)
        assert time.monotonic() - released_at >= 0.19
        thread.join()


@pytest.mark.unit
class TestRateLimitedTransport:
    def test_without_rate_limit_no_paced_adapter(self):
        session = _Pipeline()._http_session()
        assert not isinstance(session.get_adapter("https://"), RateLimitedHTTPAdapter)

    def test_every_attempt_waits_for_a_slot(self):
        pipeline = _Pipeline(rate_limit={"requests": 5, "per_seconds": 1})
        with (
            patch.object(
                HTTPAdapter, "send", side_effect=[_response(429), _response(200)]
            ) as send,
            patch("tenacity.nap.time.sleep"),
            patch.object(
                RequestRateLimiter, "acquire", autospec=True, return_value=None
            ) as acquire,
            patch.object(RequestRateLimiter, "release", autospec=True),
        ):
            pipeline._make_request()
        assert send.call_count == 2
        assert acquire.call_count == 2  # the retry is paced too

    def test_threads_share_one_limiter(self):
        pipeline = _Pipeline(rate_limit={"requests": 5, "per_seconds": 1})
        adapters = [pipeline._http_session().get_adapter("https://")]
        thread = threading.Thread(
            target=lambda: adapters.append(
                pipeline._http_session().get_adapter("http://")
            )
        )
        thread.start()
        thread.join()
        assert isinstance(adapters[0], RateLimitedHTTPAdapter)
        assert adapters[1] is adapters[0]


@pytest.mark.unit
class TestRateLimitConfig:
    def _make(self, rate_limit):
        return ApiConfig(
            base_url="https://api.example.com", endpoint="/data", rate_limit=rate_limit
        )

    def test_mapping_becomes_rate_limit(self):
        config = self._make({"requests": 10, "per_seconds": 0.5})
        assert config.rate_limit == RateLimit(requests=10, per_seconds=0.5)

    @pytest.mark.parametrize(
        "value, message",
        [
            ({"requests": 0, "per_seconds": 10}, "requests must be an integer >= 1"),
            ({"requests": 1.5, "per_seconds": 10}, "requests must be an integer >= 1"),
            ({"requests": True, "per_seconds": 10}, "requests must be an integer >= 1"),
            ({"per_seconds": 10}, r"requires \['requests'\]"),
            ({"requests": 10, "per_seconds": 0}, "per_seconds must be a finite number"),
            (
                {"requests": 10, "per_seconds": float("nan")},
                "per_seconds must be a finite number",
            ),
            (
                {"requests": 10, "per_seconds": float("inf")},
                "per_seconds must be a finite number",
            ),
            ({"requests": 10}, r"requires \['per_seconds'\]"),
            ({"requests": 10, "per_seconds": 10, "key": "x"}, "unknown key"),
            (10, "must be a mapping"),
        ],
    )
    def test_invalid_rate_limit_rejected(self, value, message):
        with pytest.raises(ValueError, match=message):
            self._make(value)
