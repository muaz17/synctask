"""Master-side sequencer: total order + quorum commit (primary-backup).

The elected master is the single sequencer. For each mutating operation it:
  1. de-duplicates by ``op_uuid`` (idempotent client retries, esp. after a
     failover, get their original sequence number back),
  2. assigns the next global sequence number,
  3. REPLICATEs ``(seq, op)`` to all attached backups,
  4. waits for a quorum (majority of the group view, counting itself),
  5. commits locally and multicasts COMMIT to all clients.

The quorum guard is the split-brain defence: a master partitioned away from the
majority cannot acknowledge writes, which keeps the system consistent (CP).
Operations are serialized through ``_commit_lock`` so the sequence stream is a
single total order by construction.
"""
from __future__ import annotations

import threading
import time
from typing import Any, Callable, Dict, Optional, Tuple

from .. import config
from ..membership.group_view import GroupView
from ..state.oplog import OpLog
from ..state.todo_store import TodoStore

ReplicateFn = Callable[[int, Dict[str, Any]], None]       # send REPLICATE to backups
BroadcastFn = Callable[[int, Dict[str, Any]], None]       # send COMMIT to clients


class Sequencer:
    def __init__(self, store: TodoStore, oplog: OpLog, group_view: GroupView,
                 self_id: str, replicate_fn: ReplicateFn, broadcast_fn: BroadcastFn) -> None:
        self._store = store
        self._oplog = oplog
        self._gv = group_view
        self._self_id = self_id
        self._replicate = replicate_fn
        self._broadcast = broadcast_fn

        self._commit_lock = threading.Lock()
        self._cond = threading.Condition()
        self._pending_seq: Optional[int] = None
        self._acks: set[str] = set()

    def _quorum_needed(self) -> int:
        # Majority of the current group view, master included.
        return self._gv.size() // 2 + 1

    def on_backup_ack(self, node_id: str, seq: int) -> None:
        with self._cond:
            if self._pending_seq is not None and seq >= self._pending_seq:
                self._acks.add(node_id)
                self._cond.notify_all()

    def submit(self, op: Dict[str, Any]) -> Tuple[bool, Optional[int]]:
        """Order, replicate, quorum-commit one operation.

        Returns ``(committed, seq)``. ``committed`` is False if quorum could not
        be reached within the timeout (the client should retry).
        """
        with self._commit_lock:
            uuid = op.get("op_uuid", "")
            existing = self._oplog.seq_for_uuid(uuid)
            if existing is not None:
                # Already committed earlier (likely a retry); re-acknowledge and
                # re-broadcast so a reconnected client converges.
                self._broadcast(existing, op)
                return True, existing

            seq = self._oplog.last_seq + 1
            with self._cond:
                self._pending_seq = seq
                self._acks = {self._self_id}  # master implicitly acks itself

            self._replicate(seq, op)

            deadline = time.monotonic() + config.REPLICATE_ACK_TIMEOUT
            with self._cond:
                while len(self._acks) < self._quorum_needed():
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        break
                    self._cond.wait(remaining)
                got = len(self._acks)
                needed = self._quorum_needed()
                self._pending_seq = None

            if got < needed:
                return False, None

            # Quorum reached: commit and deliver to clients in order.
            self._oplog.record(seq, op)
            self._store.apply(op)
            self._broadcast(seq, op)
            return True, seq
