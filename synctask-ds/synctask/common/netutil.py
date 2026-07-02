"""Networking helpers: LAN IP detection, subnet broadcast address, UDP sockets.

These deliberately avoid any third-party dependency. The broadcast address is
computed from the primary LAN interface rather than hard-coded to
255.255.255.255, which many routers and Windows virtual adapters drop.
"""
from __future__ import annotations

import ipaddress
import socket
from typing import Optional

from .. import config


def detect_lan_ip() -> str:
    """Best-effort primary LAN IPv4 address.

    Opens a UDP socket "towards" a public address; the OS picks the outbound
    interface without sending anything. Falls back to 127.0.0.1.
    """
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        s.connect(("8.8.8.8", 80))
        return s.getsockname()[0]
    except OSError:
        try:
            return socket.gethostbyname(socket.gethostname())
        except OSError:
            return "127.0.0.1"
    finally:
        s.close()


def derive_broadcast(ip: str, prefix: int = 24) -> str:
    """Subnet-directed broadcast for ``ip`` assuming a /``prefix`` network.

    Most demo LANs/hotspots are /24, so x.y.z.255. Loopback gets the global
    broadcast so single-host testing still works.
    """
    if ip.startswith("127."):
        return "255.255.255.255"
    try:
        net = ipaddress.ip_network(f"{ip}/{prefix}", strict=False)
        return str(net.broadcast_address)
    except ValueError:
        return "255.255.255.255"


def make_broadcast_sender() -> socket.socket:
    """A short-lived UDP socket allowed to send to broadcast addresses."""
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
    return s


def make_udp_listener(host: str, port: int, reuse: bool = True) -> socket.socket:
    """A bound UDP socket. ``reuse`` lets several sockets share the discovery
    port so multiple servers per host all receive broadcast datagrams."""
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    if reuse:
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        # SO_REUSEPORT does not exist on Windows; use it where available.
        if hasattr(socket, "SO_REUSEPORT"):
            try:
                s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
            except OSError:
                pass
    s.bind((host, port))
    return s


def resolve_advertise_ip(cfg: config.Config) -> str:
    return cfg.advertise_ip or detect_lan_ip()


def resolve_broadcast_addr(cfg: config.Config, ip: str) -> str:
    return cfg.broadcast_addr or derive_broadcast(ip)
