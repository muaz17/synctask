"""Failure detection via periodic UDP heartbeats.

Every server beats to every other server once per ``HEARTBEAT_INTERVAL``. A
peer not heard from for ``HEARTBEAT_TIMEOUT`` (3 missed beats) is declared
crashed: it is dropped from the group view and, if it was the master, the
``on_dead`` callback lets the node trigger a re-election.

This is the "Fault Detection" mechanism on the report form: server-to-server,
~1s interval, 3 retries (misses) before timeout.
"""
from __future__ import annotations

import threading
from typing import Callable, List

from .. import config
from ..common import messages as M
from ..membership.group_view import GroupView, Member

SendFn = Callable[[str, int, dict], None]      # (ip, udp_port, msg) -> None
OnDeadFn = Callable[[List[str]], None]          # (dead_node_ids) -> None


class HeartbeatService:
    def __init__(
        self,
        group_view: GroupView,
        self_id: str,
        self_udp_port: int,
        send_fn: SendFn,
        on_dead: OnDeadFn,
    ) -> None:
        self._gv = group_view
        self._self_id = self_id
        self._self_udp_port = self_udp_port
        self._send = send_fn
        self._on_dead = on_dead
        self._stop = threading.Event()
        self._threads: List[threading.Thread] = []

    def start(self) -> None:
        self._threads = [
            threading.Thread(target=self._sender_loop, name="hb-sender", daemon=True),
            threading.Thread(target=self._monitor_loop, name="hb-monitor", daemon=True),
        ]
        for t in self._threads:
            t.start()

    def stop(self) -> None:
        self._stop.set()

    # -- inbound ------------------------------------------------------------
    def on_heartbeat(self, sender_id: str, udp_port: int) -> bool:
        """Record liveness for ``sender_id``. Returns True if it was new."""
        is_new = self._gv.upsert(sender_id, udp_port)
        self._gv.mark_seen(sender_id)
        return is_new

    # -- loops --------------------------------------------------------------
    def _sender_loop(self) -> None:
        msg = M.udp(M.HEARTBEAT, self._self_id, self._self_udp_port)
        while not self._stop.wait(config.HEARTBEAT_INTERVAL):
            for peer in self._gv.peers():
                try:
                    self._send(peer.ip, peer.udp_port, msg)
                except OSError:
                    pass  # transient; the monitor will time it out if real

    def _monitor_loop(self) -> None:
        while not self._stop.wait(config.MONITOR_INTERVAL):
            dead = self._gv.expire(config.HEARTBEAT_TIMEOUT)
            if dead:
                self._on_dead(dead)
