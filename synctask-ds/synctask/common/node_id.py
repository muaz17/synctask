"""Node identity and ordering.

A node is identified by its IP and TCP port, encoded as the string
``"ip:tcp_port"``. This is the value that appears in the group view, the
election ring, and replication targets.

Election ordering uses ``(inet_aton(ip), port)`` rather than the IP alone.
This matters: in the 2-machine demo we run several servers on one host, so
ordering by IP only would make those nodes collide and break the LCR ring.
"""
from __future__ import annotations

import socket
from typing import Tuple


def make_id(ip: str, tcp_port: int) -> str:
    return f"{ip}:{tcp_port}"


def parse_id(node_id: str) -> Tuple[str, int]:
    ip, port = node_id.rsplit(":", 1)
    return ip, int(port)


def sort_key(node_id: str):
    """Total order over node ids: by binary IP, then by port.

    Returns a tuple that sorts deterministically and is the basis for "highest
    UID wins" in LCR.
    """
    ip, port = parse_id(node_id)
    try:
        ip_bytes = socket.inet_aton(ip)
    except OSError:
        # Fall back to a resolvable/loopback-safe ordering for hostnames.
        ip_bytes = ip.encode("utf-8")
    return (ip_bytes, port)


def is_greater(a: str, b: str) -> bool:
    """True if node id ``a`` ranks higher than ``b`` (a would beat b in LCR)."""
    return sort_key(a) > sort_key(b)
