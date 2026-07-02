"""The committed operation log: the authoritative ordered history.

Holds the contiguous sequence of committed operations. It enforces in-order,
gap-free recording and tracks which ``op_uuid`` maps to which sequence number.
That uuid map is what makes client retries idempotent *across* a master
failover: a re-sent operation is recognised and re-acked with its original
sequence instead of being committed twice.
"""
from __future__ import annotations

import threading
from typing import Any, Dict, List, Optional, Tuple


class OpLog:
    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._entries: Dict[int, Dict[str, Any]] = {}  # seq -> op
        self._uuid_to_seq: Dict[str, int] = {}
        self._last_seq = 0

    @property
    def last_seq(self) -> int:
        with self._lock:
            return self._last_seq

    def seq_for_uuid(self, op_uuid: str) -> Optional[int]:
        with self._lock:
            return self._uuid_to_seq.get(op_uuid)

    def record(self, seq: int, op: Dict[str, Any]) -> bool:
        """Record a committed op. Must be contiguous (seq == last_seq + 1).

        Returns True if newly recorded, False if it was a duplicate/out-of-order
        (the caller should treat False as "already have it or not ready yet").
        """
        with self._lock:
            if seq <= self._last_seq:
                return False
            if seq != self._last_seq + 1:
                return False
            self._entries[seq] = op
            uuid = op.get("op_uuid")
            if uuid:
                self._uuid_to_seq[uuid] = seq
            self._last_seq = seq
            return True

    def get(self, seq: int) -> Optional[Dict[str, Any]]:
        with self._lock:
            return self._entries.get(seq)

    def tail(self, from_seq: int) -> List[Tuple[int, Dict[str, Any]]]:
        """All (seq, op) with seq > from_seq, in order (for retransmit/catch-up)."""
        with self._lock:
            return [(s, self._entries[s])
                    for s in range(from_seq + 1, self._last_seq + 1)
                    if s in self._entries]

    def meta_snapshot(self) -> Dict[str, Any]:
        """Serializable log metadata to bundle into a state transfer."""
        with self._lock:
            return {"last_seq": self._last_seq, "uuids": dict(self._uuid_to_seq)}

    def load_meta(self, meta: Dict[str, Any]) -> None:
        with self._lock:
            self._last_seq = int(meta.get("last_seq", 0))
            self._uuid_to_seq = {k: int(v) for k, v in meta.get("uuids", {}).items()}
            # Historical entries are not needed after a snapshot load; new
            # operations continue contiguously from last_seq.
            self._entries = {}
