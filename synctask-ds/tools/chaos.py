"""Automated fault-tolerance demo: start a cluster, crash the master, watch it heal.

Runs a scripted scenario so a grader can watch the server logs show:
  1. discovery + initial LCR election (highest port becomes master),
  2. a master crash being detected via heartbeats and a re-election,
  3. the crashed node rejoining and catching up via state transfer.

    python -m tools.chaos --servers 3

For an interactive cluster (kill/restart on demand) use tools.run_local instead;
to exercise data replication and client reconnect, drive it with real clients.
"""
from __future__ import annotations

import argparse
import os
import subprocess
import sys
import time

IP = "127.0.0.1"


def server_cmd(tcp, udp, seeds):
    return [sys.executable, "-m", "synctask.server.server",
            "--tcp-port", str(tcp), "--udp-port", str(udp),
            "--ip", IP, "--seeds", ",".join(seeds)]


def banner(text):
    print("\n" + "=" * 70 + f"\n>>> {text}\n" + "=" * 70, flush=True)


def main():
    p = argparse.ArgumentParser(description="SyncTask chaos / fault-tolerance demo")
    p.add_argument("--servers", type=int, default=3)
    p.add_argument("--base-tcp", type=int, default=6001)
    p.add_argument("--base-udp", type=int, default=7001)
    args = p.parse_args()

    repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    n = args.servers
    tcps = [args.base_tcp + i for i in range(n)]
    udps = [args.base_udp + i for i in range(n)]
    seeds_all = [f"{IP}:{u}" for u in udps]
    procs = [None] * n

    def launch(i):
        seeds = [s for j, s in enumerate(seeds_all) if j != i]
        procs[i] = subprocess.Popen(server_cmd(tcps[i], udps[i], seeds), cwd=repo_root)

    try:
        banner(f"Starting {n} servers. Highest port ({tcps[-1]}) should win the election.")
        for i in range(n):
            launch(i)
        time.sleep(7)

        master_idx = n - 1  # highest port is the initial master
        banner(f"CRASHING the master (server {master_idx}, tcp {tcps[master_idx]}). "
               f"Survivors should detect it (~3s) and re-elect tcp {tcps[master_idx-1]}.")
        procs[master_idx].terminate()
        time.sleep(9)

        banner(f"RESTARTING server {master_idx}. It should rejoin and, being the "
               f"highest id again, win a fresh election and catch up via state transfer.")
        launch(master_idx)
        time.sleep(9)

        banner("Demo complete. Stopping all servers.")
    except KeyboardInterrupt:
        pass
    finally:
        for pr in procs:
            if pr is not None and pr.poll() is None:
                pr.terminate()


if __name__ == "__main__":
    main()
