"""A small time-based response cache. Gold changes every 15 minutes, so most requests never
reach the lake; one slow query is computed once even when many requests arrive together."""

from __future__ import annotations

import threading
import time
from collections.abc import Callable


class TTLCache:
    def __init__(
        self, ttl_s: float, max_entries: int = 512, clock: Callable[[], float] = time.monotonic
    ):
        self.ttl_s, self.max_entries, self.clock = ttl_s, max_entries, clock
        self._entries: dict[tuple, tuple[float, object]] = {}
        self._locks: dict[tuple, threading.Lock] = {}
        self._guard = threading.Lock()

    def get(self, key: tuple, compute: Callable[[], object]) -> object:
        entry = self._entries.get(key)
        if entry and self.clock() - entry[0] < self.ttl_s:
            return entry[1]
        with self._guard:
            lock = self._locks.setdefault(key, threading.Lock())
        with lock:  # one computation per key at a time; the others wait for its result
            entry = self._entries.get(key)
            if entry and self.clock() - entry[0] < self.ttl_s:
                return entry[1]
            value = compute()
            with self._guard:
                if len(self._entries) >= self.max_entries:
                    self._entries.pop(min(self._entries, key=lambda k: self._entries[k][0]))
                self._entries[key] = (self.clock(), value)
            return value
