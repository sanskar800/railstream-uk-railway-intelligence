"""Per-client rate limit for the public API: a token bucket per IP address.

Each client may burst `burst` requests, then `per_s` a second. A page load makes 5-30 API
calls (the map's hour slider up to 24), so the default (burst 120, 2/s) never slows a person
but stops a script from taking the 2-OCPU VM. The client address comes from Caddy's
X-Forwarded-For (uvicorn --proxy-headers); Caddy drops any value the client sent itself.
"""

from __future__ import annotations

import math
import threading
import time
from collections.abc import Callable


class RateLimiter:
    def __init__(
        self,
        burst: float = 120,
        per_s: float = 2,
        max_clients: int = 10_000,
        clock: Callable[[], float] = time.monotonic,
    ):
        self.burst, self.per_s, self.max_clients, self.clock = burst, per_s, max_clients, clock
        self._buckets: dict[str, tuple[float, float]] = {}  # client -> (tokens, last time)
        self._lock = threading.Lock()

    def take(self, client: str) -> float:
        """0 if the request may go ahead, else the seconds until it may."""
        now = self.clock()
        with self._lock:
            tokens, last = self._buckets.get(client, (self.burst, now))
            tokens = min(self.burst, tokens + (now - last) * self.per_s)
            if tokens >= 1:
                self._buckets[client] = (tokens - 1, now)
                wait = 0.0
            else:
                self._buckets[client] = (tokens, now)
                wait = (1 - tokens) / self.per_s
            if len(self._buckets) > self.max_clients:  # forget clients whose bucket is full again
                full_after = self.burst / self.per_s
                self._buckets = {c: b for c, b in self._buckets.items() if now - b[1] < full_after}
        return wait

    @staticmethod
    def retry_after(wait: float) -> str:
        return str(max(1, math.ceil(wait)))
