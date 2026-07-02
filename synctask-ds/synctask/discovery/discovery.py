"""Dynamic discovery of hosts via UDP broadcast, with a static seed fallback.

Two directions, both required by the report form:
  * server-discovers-servers: a starting server broadcasts SERVER_HELLO; peers
    reply with SERVER_WELCOME carrying their group view + current master.
  * client-discovers-server: a client broadcasts CLIENT_DISCOVER; servers reply
    with SERVER_OFFER naming the master.

Discovery occurs both at startup and continuously (every few seconds), so nodes
that join later are picked up automatically. Because university WLANs often
block broadcast (AP/client isolation), every announcement is ALSO unicast to a
configured list of seed hosts -- broadcast is the convenience path, seeds are
the reliable one.
"""
from __future__ import annotations

import threading
from typing import Callable, List

from .. import config
from ..common import messages as M

# (ip, port, msg) -> None
SendFn = Callable[[str, int, dict], None]


class DiscoveryAnnouncer:
    """Periodically announces this server so others can find it."""

    def __init__(self, self_id: str, ip: str, tcp_port: int, udp_port: int,
                 broadcast_addr: str, seed_hosts: List[str], use_broadcast: bool,
                 send_broadcast: SendFn, send_unicast: SendFn) -> None:
        self._self_id = self_id
        self._ip = ip
        self._tcp_port = tcp_port
        self._udp_port = udp_port
        self._broadcast_addr = broadcast_addr
        self._seeds = seed_hosts
        self._use_broadcast = use_broadcast
        self._send_broadcast = send_broadcast
        self._send_unicast = send_unicast
        self._stop = threading.Event()

    def _hello(self) -> dict:
        return M.udp(M.SERVER_HELLO, self._self_id, self._udp_port,
                     ip=self._ip, tcp_port=self._tcp_port)

    def announce_once(self) -> None:
        hello = self._hello()
        if self._use_broadcast:
            try:
                self._send_broadcast(self._broadcast_addr, config.DISCOVERY_PORT, hello)
            except OSError:
                pass
        for seed in self._seeds:
            try:
                ip, port = seed.rsplit(":", 1)
                self._send_unicast(ip, int(port), hello)
            except (OSError, ValueError):
                pass

    def start(self) -> None:
        threading.Thread(target=self._loop, name="discovery", daemon=True).start()

    def stop(self) -> None:
        self._stop.set()

    def _loop(self) -> None:
        # Initial burst to converge quickly, then a steady keep-finding cadence
        # so servers/clients that join later are still discovered.
        self.announce_once()
        for _ in range(3):
            if self._stop.wait(config.DISCOVERY_RETRY_INTERVAL):
                return
            self.announce_once()
        while not self._stop.wait(3.0):
            self.announce_once()


def build_welcome(self_id: str, udp_port: int, group_export: dict) -> dict:
    return M.udp(M.SERVER_WELCOME, self_id, udp_port, view=group_export)


def build_offer(self_id: str, udp_port: int, master_id, master_ip, master_tcp_port,
                is_master: bool) -> dict:
    return M.udp(M.SERVER_OFFER, self_id, udp_port,
                 master=master_id, master_ip=master_ip,
                 master_tcp_port=master_tcp_port, is_master=is_master)
