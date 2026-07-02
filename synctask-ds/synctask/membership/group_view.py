"""The group view: which servers are alive, and who the current master is.

Used to (a) build the election ring, (b) pick replication targets, (c) detect
failures, and (d) tell clients which node is the master. This is the "Group
View = Yes" answer on the report form.
"""
from __future__ import annotations

import threading
import time
from typing import Dict, List, Optional

from .. import config
from ..common import node_id as nid


class Member:
    __slots__ = ("node_id", "udp_port", "last_seen")

    def __init__(self, node_id: str, udp_port: int, last_seen: float) -> None:
        self.node_id = node_id
        self.udp_port = udp_port
        self.last_seen = last_seen

    @property
    def ip(self) -> str:
        return nid.parse_id(self.node_id)[0]

    def as_dict(self) -> Dict[str, object]:
        return {"node_id": self.node_id, "udp_port": self.udp_port}


class GroupView:
    def __init__(self, self_id: str, self_udp_port: int) -> None:
        self._lock = threading.RLock()
        self._members: Dict[str, Member] = {}
        self.self_id = self_id
        self._master: Optional[str] = None
        # Recently-removed nodes, to stop gossip from resurrecting a crashed
        # node before our own direct heartbeats have a chance to expire it.
        self._tombstones: Dict[str, float] = {}
        # Seed self as always-present.
        self._members[self_id] = Member(self_id, self_udp_port, time.monotonic())

    # -- membership ---------------------------------------------------------
    def upsert(self, node_id: str, udp_port: int, direct: bool = True) -> bool:
        """Add or refresh a member. Returns True if this is a brand-new member.

        ``direct`` marks first-hand evidence of liveness (a heartbeat / hello
        straight from ``node_id``). Only direct contact refreshes ``last_seen``;
        membership learned second-hand from a peer's gossiped view never renews
        liveness, otherwise a crashed node would be kept alive forever by gossip.
        """
        with self._lock:
            existing = self._members.get(node_id)
            if existing is not None:
                existing.udp_port = udp_port
                if direct:
                    existing.last_seen = time.monotonic()
                    self._tombstones.pop(node_id, None)
                return False
            if not direct:
                ts = self._tombstones.get(node_id)
                if ts is not None and time.monotonic() - ts < config.TOMBSTONE_TTL:
                    return False  # suppress gossip resurrection of a crashed node
            self._members[node_id] = Member(node_id, udp_port, time.monotonic())
            if direct:
                self._tombstones.pop(node_id, None)
            return True

    def mark_seen(self, node_id: str) -> None:
        with self._lock:
            m = self._members.get(node_id)
            if m is not None:
                m.last_seen = time.monotonic()
                self._tombstones.pop(node_id, None)

    def remove(self, node_id: str) -> None:
        with self._lock:
            if node_id != self.self_id:
                self._members.pop(node_id, None)
            if self._master == node_id:
                self._master = None

    def expire(self, timeout: float) -> List[str]:
        """Drop members not heard from within ``timeout``. Returns removed ids."""
        now = time.monotonic()
        removed: List[str] = []
        with self._lock:
            for node_id, m in list(self._members.items()):
                if node_id == self.self_id:
                    continue
                if now - m.last_seen > timeout:
                    del self._members[node_id]
                    self._tombstones[node_id] = now
                    removed.append(node_id)
                    if self._master == node_id:
                        self._master = None
        return removed

    # -- queries ------------------------------------------------------------
    def members(self) -> List[Member]:
        with self._lock:
            return list(self._members.values())

    def member_ids(self) -> List[str]:
        with self._lock:
            return list(self._members.keys())

    def peers(self) -> List[Member]:
        """Everyone except self."""
        with self._lock:
            return [m for nid_, m in self._members.items() if nid_ != self.self_id]

    def get(self, node_id: str) -> Optional[Member]:
        with self._lock:
            return self._members.get(node_id)

    def size(self) -> int:
        with self._lock:
            return len(self._members)

    def contains(self, node_id: str) -> bool:
        with self._lock:
            return node_id in self._members

    # -- master -------------------------------------------------------------
    def set_master(self, node_id: Optional[str]) -> None:
        with self._lock:
            self._master = node_id

    @property
    def master(self) -> Optional[str]:
        with self._lock:
            return self._master

    def is_master(self) -> bool:
        with self._lock:
            return self._master == self.self_id

    # -- serialization (for SERVER_WELCOME) ---------------------------------
    def export(self) -> Dict[str, object]:
        with self._lock:
            return {
                "members": [m.as_dict() for m in self._members.values()],
                "master": self._master,
            }

    def import_members(self, payload: Dict[str, object]) -> List[str]:
        """Merge a peer's view into ours. Returns ids that were new to us."""
        new_ids: List[str] = []
        for entry in payload.get("members", []):  # type: ignore[union-attr]
            node_id = entry["node_id"]
            if node_id == self.self_id:
                continue
            # Second-hand membership: learn new nodes but never renew liveness.
            if self.upsert(node_id, int(entry["udp_port"]), direct=False):
                new_ids.append(node_id)
        return new_ids
