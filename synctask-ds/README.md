# SyncTask — A Distributed Collaborative To-Do List

Distributed Systems project, University of Stuttgart, **SS26, Group 18**
(Muaz Becirovic, Kaan Özdemir, Driard Loshaj).

SyncTask is a shared to-do list maintained by a group of servers. CLI clients
add and edit tasks; a dynamically **elected master server** orders every change
(total order), replicates it to backup servers, and pushes it to all clients, so
everyone sees the same list in the same order. If the master crashes, the
remaining servers detect it and **elect a new one** without losing the list.

It is implemented in **pure Python (standard library only)** — no Zookeeper, no
Raft library, no message broker. Discovery, leader election, ordered multicast,
replication and failure detection are all hand-built on raw sockets, as the
project rules require.

## How it maps to the four project requirements

| Requirement | What SyncTask does |
|---|---|
| **Architectural model** | Hybrid: client–server (clients ↔ master) + peer-to-peer among servers. TCP for data/replication, UDP for control. Multithreading per node + a multiprocessing snapshot worker. |
| **Dynamic discovery** | UDP broadcast (with a static seed-host fallback). Servers discover servers *and* clients discover the master, at startup and whenever a new node appears. |
| **Voting (leader election)** | Hardened **LCR** over a logical ring of `ip:port` ids; group view = yes; election on startup, on join, and on master failure. |
| **Fault tolerance** | Crash + omission faults. Heartbeat detection (1 s interval, 3 s timeout), quorum commit (split-brain safe), primary-backup replication, re-election, and state transfer on rejoin/reconnect. |

See [docs/architecture.md](docs/architecture.md) for the design and
[docs/report_text.md](docs/report_text.md) for the filled-in report fields.

## Requirements

- Python **3.10+** (tested on 3.12). No third-party packages.

## Running

All commands are run from the repository root (the folder containing this file).

### A single server and clients

```bash
# Terminal 1 — start a server
python -m synctask.server.server --tcp-port 6001 --udp-port 7001

# Terminal 2, 3 — start clients (they discover the master automatically)
python -m synctask.client.client
```

### A local cluster on one machine (for testing/rehearsal)

```bash
python -m tools.run_local --servers 3
```

This launches three server processes and prints the client command. Use its
`kill <i>` / `start <i>` commands to crash and restart servers and watch the
re-election in the logs.

### Two physical machines (the graded demo)

See **[docs/demo_runbook.md](docs/demo_runbook.md)** for the exact step-by-step
script, including the seed-host fallback for WLANs that block broadcast.

Short version, machines A (`192.168.0.10`) and B (`192.168.0.11`):

```bash
# Machine A
python -m synctask.server.server --tcp-port 6001 --udp-port 7001 \
    --seeds 192.168.0.11:7001
# Machine B
python -m synctask.server.server --tcp-port 6001 --udp-port 7001 \
    --seeds 192.168.0.10:7001
# Either machine
python -m synctask.client.client --seeds 192.168.0.10:7001,192.168.0.11:7001
```

### Client commands

```
list                 show the list
add <text>           add a task (priority 3)
prio <idx> <1-5>     set priority (1 = highest)
edit <idx> <text>    change task text
done <idx>           mark complete
undone <idx>         mark not complete
del <idx>            delete task
help / quit
```

## Automated fault-tolerance demo

```bash
python -m tools.chaos --servers 3
```

Starts a cluster, crashes the master, and restarts it — the logs show
detection, re-election and state-transfer recovery.

## Tests

```bash
python -m unittest tests.test_unit          # fast, deterministic
python -m unittest tests.test_integration   # real 3-server cluster + failover
```

## Configuration

Defaults live in [synctask/config.py](synctask/config.py). Key knobs: discovery
port (`50000`), heartbeat interval/timeout (1 s / 3 s), election timeouts, and
the quorum/replication timeouts. The server CLI also accepts `--ip`, `--bcast`,
`--seeds` and `--no-broadcast`; the same network bits can be set via the
`SYNCTASK_IP`, `SYNCTASK_BCAST` and `SYNCTASK_SEEDS` environment variables.

## Repository layout

```
synctask/          the system (common, state, membership, election,
                   discovery, replication, heartbeat, server, client)
tools/             run_local.py (local cluster), chaos.py (fault demo)
tests/             unit + integration tests
docs/              architecture, demo runbook, diagram, report text
```
