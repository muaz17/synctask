"""Task_Client: a CLI to edit the shared to-do list.

It discovers the master via UDP broadcast (with a seed fallback), connects over
TCP, receives a full state snapshot, then applies the master's ordered COMMIT
stream so every client converges to the same list in the same order. On a master
crash it transparently re-discovers the new master and re-sends any unacked
operation (idempotent via op_uuid).

Commands:
    list                 show the list
    add <text>           add a task (priority 3)
    prio <idx> <1-5>     set priority (1 = highest)
    edit <idx> <text>    change task text
    done <idx>           mark complete
    undone <idx>         mark not complete
    del <idx>            delete task
    help / quit
"""
from __future__ import annotations

import argparse
import json
import socket
import threading
import time
import uuid
from typing import Dict, List, Optional

from .. import config
from ..common import framing
from ..common import messages as M
from ..common import netutil
from ..common import node_id as nid
from ..replication.delivery import OrderedDelivery
from ..state.oplog import OpLog
from ..state.todo_store import TodoStore


class TaskClient:
    def __init__(self, client_id: str, broadcast_addr: str, seeds: List[str],
                 use_broadcast: bool) -> None:
        self.client_id = client_id
        self.broadcast_addr = broadcast_addr
        self.seeds = seeds
        self.use_broadcast = use_broadcast

        self.store = TodoStore()
        self.oplog = OpLog()
        self.delivery = OrderedDelivery(self.store, self.oplog)

        self.sock: Optional[socket.socket] = None
        self.master: Optional[str] = None
        self._send_lock = threading.Lock()
        self._pending: Dict[str, dict] = {}      # op_uuid -> op (unacked)
        self._index: List[str] = []              # display idx -> task_id
        self._stop = threading.Event()
        self._connected = threading.Event()

    # -- discovery ----------------------------------------------------------
    def discover_master(self) -> Optional[str]:
        s = netutil.make_broadcast_sender()
        s.settimeout(1.0)
        probe = M.udp(M.CLIENT_DISCOVER, self.client_id, 0)
        data = json.dumps(probe).encode("utf-8")
        deadline = time.monotonic() + 8.0
        try:
            while time.monotonic() < deadline and not self._stop.is_set():
                if self.use_broadcast:
                    try:
                        s.sendto(data, (self.broadcast_addr, config.DISCOVERY_PORT))
                    except OSError:
                        pass
                for seed in self.seeds:
                    try:
                        ip, port = seed.rsplit(":", 1)
                        s.sendto(data, (ip, int(port)))
                    except (OSError, ValueError):
                        pass
                try:
                    raw, _ = s.recvfrom(config.UDP_BUFSIZE)
                    msg = json.loads(raw.decode("utf-8"))
                    if M.is_valid(msg) and msg["t"] == M.SERVER_OFFER and msg.get("master"):
                        return msg["master"]
                except (socket.timeout, ValueError, UnicodeDecodeError):
                    continue
        finally:
            s.close()
        return None

    # -- connection ---------------------------------------------------------
    def connect_loop(self) -> None:
        while not self._stop.is_set():
            master = self.discover_master()
            if not master:
                print("[client] no master found yet, retrying...", flush=True)
                continue
            if self._open(master):
                # Block here until the receiver loop ends (disconnect).
                self._receive_loop()
            self._connected.clear()
            if not self._stop.is_set():
                print("[client] connection lost, re-discovering master...", flush=True)
                time.sleep(0.5)

    def _open(self, master: str) -> bool:
        ip, port = nid.parse_id(master)
        try:
            sock = socket.create_connection((ip, port), timeout=config.SOCKET_TIMEOUT)
            sock.settimeout(None)
        except OSError:
            return False
        self.sock = sock
        self.master = master
        try:
            framing.send_msg(sock, M.tcp(M.CLIENT_HELLO, client_id=self.client_id))
        except OSError:
            return False
        self._connected.set()
        print(f"[client] connected to master {master}", flush=True)
        # Re-send any operation that was not acknowledged before the failover.
        for op in list(self._pending.values()):
            self._raw_send(M.tcp(M.OP, op=op))
        return True

    def _receive_loop(self) -> None:
        threading.Thread(target=self._keepalive_loop, name="keepalive", daemon=True).start()
        try:
            while not self._stop.is_set():
                msg = framing.recv_msg(self.sock)
                if msg is None:
                    break
                if not M.is_valid(msg):
                    continue
                self._handle(msg)
        except (OSError, ValueError):
            pass
        finally:
            try:
                if self.sock:
                    self.sock.close()
            except OSError:
                pass

    def _handle(self, msg: dict) -> None:
        t = msg["t"]
        if t == M.STATE_SNAPSHOT:
            self.store.load(msg.get("snapshot", {}))
            self.oplog.load_meta(msg.get("meta", {}))
            self.delivery.reset_to(self.oplog.last_seq)
            self._render("state synced")
        elif t == M.COMMIT:
            applied, missing = self.delivery.deliver(int(msg["seq"]), msg["op"])
            if missing:
                self._raw_send(M.tcp(M.NACK, from_seq=missing[0], to_seq=missing[1]))
            if applied:
                self._render("update")
        elif t == M.OP_ACK:
            uuid_ = msg.get("op_uuid")
            if msg.get("seq") is not None:
                self._pending.pop(uuid_, None)
            elif msg.get("error"):
                print(f"[client] op rejected ({msg['error']}), will retry", flush=True)
        elif t == M.REDIRECT:
            new_master = msg.get("master")
            print(f"[client] redirected to master {new_master}", flush=True)
            try:
                if self.sock:
                    self.sock.close()
            except OSError:
                pass

    def _keepalive_loop(self) -> None:
        while self._connected.is_set() and not self._stop.is_set():
            if self._stop.wait(config.CLIENT_KEEPALIVE_INTERVAL):
                break
            if not self._raw_send(M.tcp(M.KEEPALIVE)):
                break

    def _raw_send(self, msg: dict) -> bool:
        if not self.sock:
            return False
        try:
            with self._send_lock:
                framing.send_msg(self.sock, msg)
            return True
        except OSError:
            return False

    # -- operations ---------------------------------------------------------
    def _submit(self, op: dict) -> None:
        op["op_uuid"] = uuid.uuid4().hex
        op["actor"] = self.client_id
        self._pending[op["op_uuid"]] = op
        if not self._raw_send(M.tcp(M.OP, op=op)):
            print("[client] not connected; operation queued for retry", flush=True)

    def _task_id_at(self, idx: int) -> Optional[str]:
        if 1 <= idx <= len(self._index):
            return self._index[idx - 1]
        print(f"[client] no task #{idx} (run 'list')", flush=True)
        return None

    # -- rendering ----------------------------------------------------------
    def _render(self, reason: str = "") -> None:
        tasks = self.store.listing()
        self._index = [t["task_id"] for t in tasks]
        header = f"--- SyncTask list (seq {self.oplog.last_seq})"
        if reason:
            header += f" [{reason}]"
        print(header + " ---", flush=True)
        if not tasks:
            print("  (empty)", flush=True)
        for i, t in enumerate(tasks, 1):
            box = "x" if t["done"] else " "
            print(f"  {i}. [{box}] (p{t['priority']}) {t['text']}", flush=True)
        print("", flush=True)

    # -- CLI ----------------------------------------------------------------
    def run_cli(self) -> None:
        threading.Thread(target=self.connect_loop, name="connect", daemon=True).start()
        time.sleep(1.0)
        print(_HELP, flush=True)
        try:
            while not self._stop.is_set():
                try:
                    line = input("synctask> ").strip()
                except EOFError:
                    break
                if not line:
                    continue
                self._dispatch(line)
        except KeyboardInterrupt:
            pass
        finally:
            self._stop.set()

    def _dispatch(self, line: str) -> None:
        parts = line.split(maxsplit=1)
        cmd = parts[0].lower()
        rest = parts[1] if len(parts) > 1 else ""
        if cmd in ("quit", "exit"):
            self._stop.set()
        elif cmd == "help":
            print(_HELP, flush=True)
        elif cmd == "list":
            self._render()
        elif cmd == "add":
            if rest:
                self._submit({"type": "ADD", "task_id": uuid.uuid4().hex,
                              "text": rest, "priority": 3})
        elif cmd in ("done", "undone", "del"):
            self._index_cmd(cmd, rest)
        elif cmd == "edit":
            sub = rest.split(maxsplit=1)
            if len(sub) == 2 and sub[0].isdigit():
                tid = self._task_id_at(int(sub[0]))
                if tid:
                    self._submit({"type": "EDIT", "task_id": tid, "text": sub[1]})
        elif cmd == "prio":
            sub = rest.split()
            if len(sub) == 2 and sub[0].isdigit() and sub[1].isdigit():
                tid = self._task_id_at(int(sub[0]))
                if tid:
                    self._submit({"type": "PRIORITY", "task_id": tid, "priority": int(sub[1])})
        else:
            print("[client] unknown command (try 'help')", flush=True)

    def _index_cmd(self, cmd: str, rest: str) -> None:
        if not rest.isdigit():
            print("[client] usage: %s <idx>" % cmd, flush=True)
            return
        tid = self._task_id_at(int(rest))
        if not tid:
            return
        if cmd == "done":
            self._submit({"type": "COMPLETE", "task_id": tid, "done": True})
        elif cmd == "undone":
            self._submit({"type": "COMPLETE", "task_id": tid, "done": False})
        elif cmd == "del":
            self._submit({"type": "DELETE", "task_id": tid})


_HELP = (
    "Commands: list | add <text> | prio <idx> <1-5> | edit <idx> <text> | "
    "done <idx> | undone <idx> | del <idx> | help | quit"
)


def main(argv=None) -> None:
    p = argparse.ArgumentParser(description="SyncTask CLI client (Task_Client)")
    p.add_argument("--id", default=None, help="Client id (default: random)")
    p.add_argument("--ip", default=None, help="Local IP to derive broadcast from")
    p.add_argument("--bcast", default=None, help="Broadcast address (derived if omitted)")
    p.add_argument("--seeds", default="", help="Comma-separated ip:udp_port fallback seeds")
    p.add_argument("--no-broadcast", action="store_true")
    args = p.parse_args(argv)

    ip = args.ip or netutil.detect_lan_ip()
    bcast = args.bcast or netutil.derive_broadcast(ip)
    seeds = [s.strip() for s in args.seeds.split(",") if s.strip()]
    client_id = args.id or f"client-{uuid.uuid4().hex[:6]}"
    client = TaskClient(client_id, bcast, seeds, not args.no_broadcast)
    client.run_cli()


if __name__ == "__main__":
    main()
