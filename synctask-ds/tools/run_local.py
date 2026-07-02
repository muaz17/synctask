"""Launch a local SyncTask cluster of N servers for testing/demo on one host.

This is a convenience harness (it uses multiprocessing to start independent
server *processes*). The graded demo must still run across >= 2 physical
machines -- see docs/demo_runbook.md. Here you can prove the logic and rehearse
fault tolerance on a single laptop.

    python -m tools.run_local --servers 3

Interactive commands:
    status            list servers and whether each is alive
    kill <i>          terminate server i  (simulate a crash)
    start <i>         relaunch server i
    client            print the command to start a client
    quit              stop everything and exit
"""
from __future__ import annotations

import argparse
import subprocess
import sys
import os

IP = "127.0.0.1"


def server_cmd(tcp: int, udp: int, seeds: list[str]) -> list[str]:
    return [sys.executable, "-m", "synctask.server.server",
            "--tcp-port", str(tcp), "--udp-port", str(udp),
            "--ip", IP, "--seeds", ",".join(seeds)]


def main() -> None:
    p = argparse.ArgumentParser(description="Local SyncTask cluster launcher")
    p.add_argument("--servers", type=int, default=3)
    p.add_argument("--base-tcp", type=int, default=6001)
    p.add_argument("--base-udp", type=int, default=7001)
    args = p.parse_args()

    repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    n = args.servers
    tcps = [args.base_tcp + i for i in range(n)]
    udps = [args.base_udp + i for i in range(n)]
    all_seeds = [f"{IP}:{u}" for u in udps]

    procs: list[subprocess.Popen | None] = [None] * n

    def launch(i: int) -> None:
        seeds = [s for j, s in enumerate(all_seeds) if j != i]
        procs[i] = subprocess.Popen(server_cmd(tcps[i], udps[i], seeds), cwd=repo_root)
        print(f"  [launcher] server {i} -> tcp {tcps[i]} udp {udps[i]} pid {procs[i].pid}")

    print(f"Starting {n} servers on {IP} (highest port = initial master)...")
    for i in range(n):
        launch(i)
    client_cmd = (f"{os.path.basename(sys.executable)} -m synctask.client.client "
                  f"--ip {IP} --seeds {','.join(all_seeds)}")
    print("\nStart a client in another terminal (run from the repo root):")
    print("   " + client_cmd + "\n")
    print("Commands: status | kill <i> | start <i> | client | quit")

    try:
        while True:
            try:
                line = input("cluster> ").strip()
            except EOFError:
                break
            if not line:
                continue
            parts = line.split()
            cmd = parts[0].lower()
            if cmd == "quit":
                break
            elif cmd == "status":
                for i, pr in enumerate(procs):
                    alive = pr is not None and pr.poll() is None
                    print(f"  server {i}: tcp {tcps[i]} udp {udps[i]} "
                          f"{'ALIVE pid ' + str(pr.pid) if alive else 'STOPPED'}")
            elif cmd == "client":
                print("   " + client_cmd)
            elif cmd in ("kill", "start") and len(parts) == 2 and parts[1].isdigit():
                i = int(parts[1])
                if not 0 <= i < n:
                    print("  no such server")
                    continue
                if cmd == "kill":
                    if procs[i] and procs[i].poll() is None:
                        procs[i].terminate()
                        print(f"  killed server {i} (tcp {tcps[i]})")
                else:
                    if procs[i] is None or procs[i].poll() is not None:
                        launch(i)
            else:
                print("  commands: status | kill <i> | start <i> | client | quit")
    except KeyboardInterrupt:
        pass
    finally:
        print("\nStopping all servers...")
        for pr in procs:
            if pr is not None and pr.poll() is None:
                pr.terminate()


if __name__ == "__main__":
    main()
