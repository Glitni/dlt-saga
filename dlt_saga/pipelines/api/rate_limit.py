"""Rate limits of an API: pacing to a declared rate (``rate_limit``) and the
wait a 429 response asks for."""

import logging
import math
import threading
import time
from collections import deque
from typing import Any, Callable, Deque, Mapping, Optional

from requests import PreparedRequest, Response
from requests.adapters import HTTPAdapter

logger = logging.getLogger(__name__)

# Prefixes of the header families describing a rate limit window
# (``<prefix>-Reset``, ``<prefix>-Remaining``), in order of preference.
_RATE_LIMIT_HEADER_PREFIXES = ("RateLimit", "X-RateLimit", "X-Rate-Limit")
# A reset header holds either the seconds left or a Unix timestamp; a value this
# large can only be a timestamp, in seconds or in milliseconds.
_EPOCH_SECONDS_FROM = 1e9
_EPOCH_MILLISECONDS_FROM = 1e11
# Added to the wait: a timestamp is whole seconds on the server's clock.
_RESET_MARGIN_SECONDS = 1


class RequestRateLimiter:
    """Admits at most ``requests`` requests per ``per_seconds``, across threads.

    A request holds its slot from when it is sent until ``per_seconds`` after
    its response arrived. Counting from the response rather than the send keeps
    the server's count under the limit even when one request takes longer to
    arrive than a later one.
    """

    def __init__(
        self,
        requests: int,
        per_seconds: float,
        clock: Callable[[], float] = time.monotonic,
    ):
        self.requests = requests
        self.per_seconds = per_seconds
        self._clock = clock
        self._condition = threading.Condition()
        self._in_flight = 0
        self._completed: Deque[float] = deque()

    def acquire(self) -> None:
        """Block until a request may be sent."""
        with self._condition:
            while True:
                delay = self._delay(self._clock())
                if delay == 0:
                    self._in_flight += 1
                    return
                self._condition.wait(delay)

    def release(self) -> None:
        """Record that a request admitted by :meth:`acquire` has finished."""
        with self._condition:
            self._in_flight -= 1
            self._completed.append(self._clock())
            self._condition.notify_all()

    def _delay(self, now: float) -> Optional[float]:
        """Seconds until a slot frees up: 0 = free now, None = when a request finishes."""
        while self._completed and self._completed[0] <= now - self.per_seconds:
            self._completed.popleft()
        if self._in_flight + len(self._completed) < self.requests:
            return 0
        if not self._completed:
            return None
        return self._completed[0] + self.per_seconds - now


def seconds_until_reset(headers: Mapping[str, str], now: float) -> Optional[float]:
    """Seconds until the exhausted rate limit window reopens, from a reset header.

    The header carries either the seconds left or the time of the reset as a
    Unix timestamp (in seconds or milliseconds); ``now`` is the Unix time the
    timestamp forms are measured against. A window whose remaining count is
    above zero is not the limit the request ran into, so its reset is skipped.

    Returns:
        None when no reset header of an exhausted window holds a number, or
        the reset has passed.
    """
    for prefix in _RATE_LIMIT_HEADER_PREFIXES:
        remaining = _header_number(headers, f"{prefix}-Remaining")
        if remaining is not None and remaining > 0:
            continue
        value = _header_number(headers, f"{prefix}-Reset")
        if value is None:
            continue
        if value >= _EPOCH_MILLISECONDS_FROM:
            value = value / 1000 - now
        elif value >= _EPOCH_SECONDS_FROM:
            value -= now
        if value >= 0:
            return value
    return None


def _header_number(headers: Mapping[str, str], name: str) -> Optional[float]:
    """The header's value as a finite number, or None when it isn't one."""
    raw = headers.get(name)
    if raw is None:
        return None
    try:
        value = float(raw)
    except ValueError:
        return None
    return value if math.isfinite(value) else None


class RateLimitedHTTPAdapter(HTTPAdapter):
    """HTTP adapter applying an API's rate limit to the requests it sends.

    Mounted below the retry layer, so every attempt passes through it. With a
    ``limiter`` each attempt waits for a slot. A 429 that names the reset time
    of its exhausted limit only in a rate limit header gets a ``Retry-After``
    for it, which is the header the retry layer waits by.
    """

    def __init__(self, limiter: Optional[RequestRateLimiter] = None, **kwargs: Any):
        super().__init__(**kwargs)
        self.limiter = limiter

    def send(self, request: PreparedRequest, *args: Any, **kwargs: Any) -> Response:
        """Send the request, waiting for a slot first when paced."""
        if self.limiter is None:
            response = super().send(request, *args, **kwargs)
        else:
            self.limiter.acquire()
            try:
                response = super().send(request, *args, **kwargs)
            finally:
                self.limiter.release()
        _set_retry_after_from_reset(response)
        return response


def _set_retry_after_from_reset(response: Response) -> None:
    """Give a 429 without ``Retry-After`` one from its reset header."""
    if response.status_code != 429 or "Retry-After" in response.headers:
        return
    seconds = seconds_until_reset(response.headers, time.time())
    if seconds is None:
        return
    wait = math.ceil(seconds) + _RESET_MARGIN_SECONDS
    response.headers["Retry-After"] = str(wait)
    logger.debug(
        f"HTTP 429 without Retry-After: set to {wait}s from the rate limit reset header"
    )
