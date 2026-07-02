"""Lamport logical clock (adapted from the course's lamport/vector examples).

The master's sequence number already gives a total order over committed
operations, so the Lamport clock is not on the critical path. It is kept to tag
local events in logs and to demonstrate the course's "logical time" topic:
every send carries a timestamp, every receive advances the clock past it.
"""
from __future__ import annotations

import threading


class LamportClock:
    def __init__(self) -> None:
        self._time = 0
        self._lock = threading.Lock()

    def tick(self) -> int:
        """Advance for a local event and return the new timestamp."""
        with self._lock:
            self._time += 1
            return self._time

    def event_send(self) -> int:
        return self.tick()

    def event_receive(self, received_ts: int) -> int:
        """Merge a received timestamp: max(local, received) + 1."""
        with self._lock:
            self._time = max(self._time, int(received_ts)) + 1
            return self._time

    @property
    def time(self) -> int:
        with self._lock:
            return self._time
