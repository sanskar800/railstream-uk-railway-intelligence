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

    def get(self, key: tuple, compute: Callable[[], object], ttl_s: float | None = None) -> object:
        ttl = self.ttl_s if ttl_s is None else ttl_s
        entry = self._entries.get(key)
        if entry and self.clock() - entry[0] < ttl:
            return entry[1]
        with self._lock_for(key):  # one computation per key at a time; the others wait for it
            entry = self._entries.get(key)
            if entry and self.clock() - entry[0] < ttl:
                return entry[1]
            return self._store(key, compute())

    def refresh(self, key: tuple, compute: Callable[[], object]) -> object:
        """Compute and store now, whatever the age: the warmer keeps hot keys from going cold."""
        with self._lock_for(key):
            return self._store(key, compute())

    def drop(self, matches: Callable[[tuple], bool]) -> int:
        """Forget the entries whose key matches (new data arrived); returns how many."""
        with self._guard:
            gone = [k for k in self._entries if matches(k)]
            for key in gone:
                del self._entries[key]
        return len(gone)

    def _lock_for(self, key: tuple) -> threading.Lock:
        with self._guard:
            return self._locks.setdefault(key, threading.Lock())

    def _store(self, key: tuple, value: object) -> object:
        with self._guard:
            if key not in self._entries and len(self._entries) >= self.max_entries:
                self._entries.pop(min(self._entries, key=lambda k: self._entries[k][0]))
            self._entries[key] = (self.clock(), value)
        return value
