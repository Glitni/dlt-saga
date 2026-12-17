"""Tests for API rate limits: pacing (``rate_limit``) and the wait after a 429."""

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
    seconds_until_reset,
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


def _response(status=200, headers=None):
    resp = requests.Response()
    resp.status_code = status
    resp.headers.update(headers or {})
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
    def test_without_rate_limit_adapter_has_no_limiter(self):
        adapter = _Pipeline()._http_session().get_adapter("https://")
        assert isinstance(adapter, RateLimitedHTTPAdapter)
        assert adapter.limiter is None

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
class TestSecondsUntilReset:
    NOW = 1_800_000_000.0

    @pytest.mark.parametrize(
        "headers, expected",
        [
            ({"X-RateLimit-Reset": "30"}, 30),
            ({"X-RateLimit-Reset": "3600"}, 3600),
            ({"X-RateLimit-Reset": "0"}, 0),
            ({"X-RateLimit-Reset": "12.5"}, 12.5),
            ({"X-RateLimit-Reset": "1800000045"}, 45),
            ({"X-RateLimit-Reset": "1800000045000"}, 45),
            ({"X-Rate-Limit-Reset": "20"}, 20),
            ({"RateLimit-Reset": "5", "X-RateLimit-Reset": "1800000045"}, 5),
            ({"RateLimit-Reset": "soon", "X-RateLimit-Reset": "8"}, 8),
            ({"X-RateLimit-Remaining": "0", "X-RateLimit-Reset": "30"}, 30),
            ({"X-RateLimit-Remaining": "n/a", "X-RateLimit-Reset": "30"}, 30),
            (
                {
                    "RateLimit-Remaining": "4",
                    "RateLimit-Reset": "5",
                    "X-RateLimit-Remaining": "0",
                    "X-RateLimit-Reset": "30",
                },
                30,
            ),
        ],
    )
    def test_reads_seconds_left_and_timestamps(self, headers, expected):
        assert seconds_until_reset(headers, self.NOW) == pytest.approx(expected)

    @pytest.mark.parametrize(
        "headers",
        [
            {},
            {"X-RateLimit-Remaining": "0"},
            {"X-RateLimit-Reset": ""},
            {"X-RateLimit-Reset": "6m0s"},
            {"X-RateLimit-Reset": "nan"},
            {"X-RateLimit-Reset": "inf"},
            {"X-RateLimit-Reset": "-3"},
            {"X-RateLimit-Reset": "1799999000"},
            {"X-RateLimit-Remaining": "12", "X-RateLimit-Reset": "30"},
        ],
    )
    def test_unusable_header_gives_none(self, headers):
        assert seconds_until_reset(headers, self.NOW) is None


@pytest.mark.unit
class TestRetryWaitFromResetHeader:
    def _waits(self, *responses):
        with (
            patch.object(HTTPAdapter, "send", side_effect=list(responses)),
            patch("tenacity.nap.time.sleep") as sleep,
        ):
            _Pipeline()._make_request()
        return [call.args[0] for call in sleep.call_args_list]

    def test_reset_header_sets_the_wait(self):
        limited = _response(429, headers={"X-RateLimit-Reset": "30"})
        assert self._waits(limited, _response(200)) == [31]

    def test_timestamp_is_measured_against_the_clock(self):
        limited = _response(429, headers={"X-RateLimit-Reset": "1800000045"})
        with patch(
            "dlt_saga.pipelines.api.rate_limit.time.time", return_value=1_800_000_000.0
        ):
            assert self._waits(limited, _response(200)) == [46]

    def test_wait_is_capped(self):
        limited = _response(429, headers={"X-RateLimit-Reset": "3600"})
        assert self._waits(limited, _response(200)) == [300]

    def test_retry_after_takes_precedence(self):
        limited = _response(
            429, headers={"Retry-After": "7", "X-RateLimit-Reset": "30"}
        )
        assert self._waits(limited, _response(200)) == [7]

    def test_unusable_reset_header_falls_back_to_backoff(self):
        limited = _response(429, headers={"X-RateLimit-Reset": "6m0s"})
        assert self._waits(limited, _response(200)) == [1]

    def test_reset_of_a_window_with_requests_left_falls_back_to_backoff(self):
        limited = _response(
            429, headers={"X-RateLimit-Remaining": "12", "X-RateLimit-Reset": "3000"}
        )
        assert self._waits(limited, _response(200)) == [1]

    def test_reset_header_ignored_on_other_statuses(self):
        down = _response(503, headers={"X-RateLimit-Reset": "30"})
        assert self._waits(down, _response(200)) == [1]

    def test_applies_with_rate_limit_set(self):
        limited = _response(429, headers={"X-RateLimit-Reset": "30"})
        with (
            patch.object(HTTPAdapter, "send", side_effect=[limited, _response(200)]),
            patch("tenacity.nap.time.sleep") as sleep,
        ):
            _Pipeline(rate_limit={"requests": 5, "per_seconds": 0.01})._make_request()
        assert [call.args[0] for call in sleep.call_args_list] == [31]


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
