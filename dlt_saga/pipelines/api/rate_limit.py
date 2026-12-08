"""Pacing of API requests to a declared rate (``rate_limit``)."""

import threading
import time
from collections import deque
from typing import Any, Callable, Deque, Optional

from requests import PreparedRequest, Response
from requests.adapters import HTTPAdapter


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


class RateLimitedHTTPAdapter(HTTPAdapter):
    """HTTP adapter that sends each request through a :class:`RequestRateLimiter`.

    Mounted below the retry layer, so every attempt waits for a slot.
    """

    def __init__(self, limiter: RequestRateLimiter, **kwargs: Any):
        super().__init__(**kwargs)
        self.limiter = limiter

    def send(self, request: PreparedRequest, *args: Any, **kwargs: Any) -> Response:
        """Wait for a slot, then send the request."""
        self.limiter.acquire()
        try:
            return super().send(request, *args, **kwargs)
        finally:
            self.limiter.release()
