"""In-order delivery of sequenced operations, with gap detection for NACKs.

Both backups and clients receive a stream of ``(seq, op)`` and must apply them
in sequence order. Out-of-order arrivals are buffered; a gap triggers a NACK so
the master can retransmit the missing range. This is the "reliable" half of
reliable totally-ordered multicast (the "ordered/total" half is the master's
single sequence-number stream).
"""
from __future__ import annotations

import threading
from typing import Any, Dict, List, Optional, Tuple

from ..state.oplog import OpLog
from ..state.todo_store import TodoStore


class OrderedDelivery:
    def __init__(self, store: TodoStore, oplog: OpLog) -> None:
        self._store = store
        self._oplog = oplog
        self._buffer: Dict[int, Dict[str, Any]] = {}
        self._lock = threading.RLock()

    @property
    def expected_seq(self) -> int:
        return self._oplog.last_seq + 1

    def deliver(self, seq: int, op: Dict[str, Any]
                ) -> Tuple[List[Tuple[int, Dict[str, Any]]], Optional[Tuple[int, int]]]:
        """Accept one sequenced op.

        Returns ``(applied, missing)`` where ``applied`` is the list of
        ``(seq, op)`` newly applied in order, and ``missing`` is an optional
        ``(from_seq, to_seq)`` gap the caller should NACK.
        """
        applied: List[Tuple[int, Dict[str, Any]]] = []
        with self._lock:
            if seq <= self._oplog.last_seq:
                return applied, None  # duplicate, already delivered
            self._buffer[seq] = op
            # Drain any now-contiguous prefix.
            nxt = self._oplog.last_seq + 1
            while nxt in self._buffer:
                o = self._buffer.pop(nxt)
                self._store.apply(o)
                self._oplog.record(nxt, o)
                applied.append((nxt, o))
                nxt += 1
            missing: Optional[Tuple[int, int]] = None
            if self._buffer:
                expected = self._oplog.last_seq + 1
                smallest = min(self._buffer)
                if smallest > expected:
                    missing = (expected, smallest - 1)
            return applied, missing

    def reset_to(self, snapshot_seq: int) -> None:
        """After a full state-transfer, drop buffered items below the snapshot."""
        with self._lock:
            self._buffer = {s: o for s, o in self._buffer.items() if s > snapshot_seq}
