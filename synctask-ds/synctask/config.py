"""Central configuration: ports, timers, and the static seed-host fallback.

All timing values are seconds. The defaults are tuned for a live demo: fast
enough that a grader sees re-election within a few seconds, slow enough to be
robust on a flaky WLAN.
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field

# ---------------------------------------------------------------------------
# Well-known shared port. Every server listens here (SO_REUSEADDR) to receive
# broadcast discovery datagrams. It is the ONE port newcomers must know.
# ---------------------------------------------------------------------------
DISCOVERY_PORT = 50000

# Magic token so we never act on stray datagrams from unrelated apps that
# happen to hit the discovery port.
MAGIC = "SYNCTASK/1"

# ---------------------------------------------------------------------------
# Timers (seconds)
# ---------------------------------------------------------------------------
HEARTBEAT_INTERVAL = 1.0      # how often a server beats to every peer
HEARTBEAT_TIMEOUT = 3.0       # 3 missed beats -> peer considered crashed
MONITOR_INTERVAL = 0.5        # how often the failure monitor scans
TOMBSTONE_TTL = 6.0           # gossip cannot re-add a crashed node for this long

ELECTION_HOP_TIMEOUT = 1.0    # wait for an ACK from the ring successor
ELECTION_OVERALL_TIMEOUT = 6.0  # restart the whole election if not done by then

CLIENT_KEEPALIVE_INTERVAL = 1.0
CLIENT_OFFLINE_TIMEOUT = 5.0  # master drops a client after this silence
CLIENT_RECONNECT_WINDOW = 30.0  # state is held for a reconnecting client

DISCOVERY_RETRY_INTERVAL = 1.0
BOOTSTRAP_ELECTION_DELAY = 2.0  # collect peers this long before first election

REPLICATE_ACK_TIMEOUT = 2.0   # master waits this long for quorum on a commit
SOCKET_TIMEOUT = 2.0

# Network buffer size for UDP control datagrams.
UDP_BUFSIZE = 65535


@dataclass
class Config:
    """Per-process configuration for a server or client.

    ``tcp_port`` is the node's primary identity together with its IP
    (node_id = "ip:tcp_port"). ``udp_port`` carries unicast control traffic
    (heartbeats, election, welcome/offer replies).
    """

    tcp_port: int = 6000
    udp_port: int = 7000
    bind_host: str = "0.0.0.0"
    # Advertised IP. If None, it is auto-detected from the primary LAN route.
    advertise_ip: str | None = None
    # Subnet-directed broadcast address. If None, it is derived from the LAN
    # interface (preferred over 255.255.255.255 which routers often drop).
    broadcast_addr: str | None = None
    # Static fallback so discovery works even when the WLAN blocks broadcast
    # (AP/client isolation). Each entry is "ip:udp_port" of a known server.
    seed_hosts: list[str] = field(default_factory=list)
    # Whether broadcast is attempted at all (set False on networks that drop it).
    use_broadcast: bool = True

    @staticmethod
    def from_env_and_args(tcp_port: int, udp_port: int, **overrides) -> "Config":
        """Build a Config, letting environment variables fill in network bits.

        SYNCTASK_SEEDS   comma-separated "ip:udp_port" list
        SYNCTASK_BCAST   explicit broadcast address
        SYNCTASK_IP      explicit advertise IP
        """
        seeds_env = os.environ.get("SYNCTASK_SEEDS", "").strip()
        seeds = [s.strip() for s in seeds_env.split(",") if s.strip()]
        cfg = Config(
            tcp_port=tcp_port,
            udp_port=udp_port,
            advertise_ip=os.environ.get("SYNCTASK_IP") or None,
            broadcast_addr=os.environ.get("SYNCTASK_BCAST") or None,
            seed_hosts=seeds,
        )
        for key, value in overrides.items():
            setattr(cfg, key, value)
        return cfg
