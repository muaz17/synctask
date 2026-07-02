"""Task_Server entrypoint.

Run with:  python -m synctask.server.server --tcp-port 6001 --udp-port 7001
On a real LAN, set --seeds for the broadcast-blocked fallback, e.g.:
    python -m synctask.server.server --tcp-port 6001 --udp-port 7001 \
        --seeds 192.168.0.10:7001,192.168.0.11:7001
"""
from __future__ import annotations

import argparse
import time

from .. import config
from .server_node import ServerNode


def parse_args(argv=None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="SyncTask distributed server (Task_Server)")
    p.add_argument("--tcp-port", type=int, default=6000, help="TCP data port (identity)")
    p.add_argument("--udp-port", type=int, default=7000, help="UDP control port")
    p.add_argument("--ip", default=None, help="Advertised LAN IP (auto-detected if omitted)")
    p.add_argument("--bcast", default=None, help="Broadcast address (derived if omitted)")
    p.add_argument("--seeds", default="", help="Comma-separated ip:udp_port fallback seeds")
    p.add_argument("--no-broadcast", action="store_true", help="Disable broadcast, use seeds only")
    return p.parse_args(argv)


def main(argv=None) -> None:
    args = parse_args(argv)
    seeds = [s.strip() for s in args.seeds.split(",") if s.strip()]
    cfg = config.Config(
        tcp_port=args.tcp_port,
        udp_port=args.udp_port,
        advertise_ip=args.ip,
        broadcast_addr=args.bcast,
        seed_hosts=seeds,
        use_broadcast=not args.no_broadcast,
    )
    node = ServerNode(cfg)
    node.start()
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        node.stop()


if __name__ == "__main__":
    main()
