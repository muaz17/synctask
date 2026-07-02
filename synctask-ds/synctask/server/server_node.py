"""Task_Server: the role state machine that wires the whole system together.

A server is one of:
  * MASTER    - the elected sequencer; orders ops, replicates, serves clients
  * FOLLOWER  - a backup; receives replicated ops, can become master
(plus transient CANDIDATE during an election and RECOVERING during catch-up).

It owns every socket and thread and routes incoming messages to the right
subsystem (discovery, heartbeats, election, replication).

Sockets per server:
  * bcast_sock  UDP DISCOVERY_PORT (SO_REUSEADDR)  - receive broadcast discovery
  * ctrl_sock   UDP udp_port                       - unicast control (hb/election/welcome)
  * tcp_sock    TCP tcp_port                        - clients + backup replication links
"""
from __future__ import annotations

import json
import multiprocessing
import socket
import threading
import time
from typing import Any, Dict, List, Optional, Tuple

from .. import config
from ..common import framing
from ..common import messages as M
from ..common import netutil
from ..common import node_id as nid
from ..common.logical_clock import LamportClock
from ..discovery import discovery
from ..election import lcr
from ..heartbeat.heartbeat import HeartbeatService
from ..membership import ring as ring_mod
from ..membership.group_view import GroupView
from ..replication.delivery import OrderedDelivery
from ..replication.sequencer import Sequencer
from ..state.oplog import OpLog
from ..state.todo_store import TodoStore
from . import snapshot_worker

ROLE_FOLLOWER = "FOLLOWER"
ROLE_CANDIDATE = "CANDIDATE"
ROLE_MASTER = "MASTER"


class Conn:
    """A framed TCP connection with a send lock (client or backup)."""

    def __init__(self, sock: socket.socket, addr) -> None:
        self.sock = sock
        self.addr = addr
        self.lock = threading.Lock()
        self.node_id: Optional[str] = None      # set for backups
        self.client_id: Optional[str] = None    # set for clients

    def send(self, msg: Dict[str, Any]) -> bool:
        try:
            with self.lock:
                framing.send_msg(self.sock, msg)
            return True
        except OSError:
            return False

    def close(self) -> None:
        try:
            self.sock.close()
        except OSError:
            pass


class ServerNode:
    def __init__(self, cfg: config.Config) -> None:
        self.cfg = cfg
        self.ip = netutil.resolve_advertise_ip(cfg)
        self.tcp_port = cfg.tcp_port
        self.udp_port = cfg.udp_port
        self.broadcast_addr = netutil.resolve_broadcast_addr(cfg, self.ip)
        self.self_id = nid.make_id(self.ip, self.tcp_port)

        # State machine + logs
        self.store = TodoStore()
        self.oplog = OpLog()
        self.clock = LamportClock()
        self.delivery = OrderedDelivery(self.store, self.oplog)
        self.group_view = GroupView(self.self_id, self.udp_port)

        # Role / election state (guarded by _lock)
        self._lock = threading.RLock()
        self.role = ROLE_FOLLOWER
        self.participant = False
        self.election_active = False
        self.election_deadline = 0.0
        self._pending_hop: Optional[Tuple[str, str, float]] = None  # (succ, mid, deadline)
        self._hop_tried: set[str] = set()

        # Connections
        self.clients: Dict[str, Conn] = {}
        self.backups: Dict[str, Conn] = {}
        self._conn_lock = threading.RLock()
        self.master_conn: Optional[Conn] = None
        self._master_conn_target: Optional[str] = None

        # Sockets
        self.bcast_sock: Optional[socket.socket] = None
        self.ctrl_sock: Optional[socket.socket] = None
        self.bcast_sender = netutil.make_broadcast_sender()
        self.tcp_sock: Optional[socket.socket] = None

        # Replication (master side)
        self.sequencer = Sequencer(
            self.store, self.oplog, self.group_view, self.self_id,
            replicate_fn=self._replicate_to_backups,
            broadcast_fn=self._broadcast_commit,
        )

        # Discovery announcer
        self.announcer = discovery.DiscoveryAnnouncer(
            self.self_id, self.ip, self.tcp_port, self.udp_port,
            self.broadcast_addr, cfg.seed_hosts, cfg.use_broadcast,
            send_broadcast=self._send_udp, send_unicast=self._send_udp,
        )
        self.heartbeats = HeartbeatService(
            self.group_view, self.self_id, self.udp_port,
            send_fn=self._send_udp, on_dead=self._on_members_dead,
        )

        # Persistence (multiprocessing)
        self._snap_queue: multiprocessing.Queue = multiprocessing.Queue()
        self._snap_path = snapshot_worker.snapshot_path(self.tcp_port)
        self._snap_proc: Optional[multiprocessing.Process] = None

        self._stop = threading.Event()
        self._started_at = time.monotonic()

    # ====================================================================
    # Lifecycle
    # ====================================================================
    def start(self) -> None:
        self.bcast_sock = netutil.make_udp_listener(self.cfg.bind_host, config.DISCOVERY_PORT, reuse=True)
        self.ctrl_sock = netutil.make_udp_listener(self.cfg.bind_host, self.udp_port, reuse=True)
        self.tcp_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.tcp_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.tcp_sock.bind((self.cfg.bind_host, self.tcp_port))
        self.tcp_sock.listen(64)

        self._snap_proc = multiprocessing.Process(
            target=snapshot_worker.snapshot_worker_main,
            args=(self._snap_queue, self._snap_path), daemon=True)
        self._snap_proc.start()

        self._log(f"up at {self.self_id} (udp {self.udp_port}, bcast {self.broadcast_addr})")

        threading.Thread(target=self._bcast_loop, name="udp-bcast", daemon=True).start()
        threading.Thread(target=self._ctrl_loop, name="udp-ctrl", daemon=True).start()
        threading.Thread(target=self._accept_loop, name="tcp-accept", daemon=True).start()
        threading.Thread(target=self._election_watchdog, name="election-wd", daemon=True).start()
        threading.Thread(target=self._master_link_manager, name="master-link", daemon=True).start()
        self.heartbeats.start()
        self.announcer.start()
        threading.Thread(target=self._bootstrap, name="bootstrap", daemon=True).start()

    def stop(self) -> None:
        self._stop.set()
        self.heartbeats.stop()
        self.announcer.stop()
        for s in (self.bcast_sock, self.ctrl_sock, self.tcp_sock):
            try:
                if s:
                    s.close()
            except OSError:
                pass
        try:
            self._snap_queue.put_nowait(None)
        except Exception:
            pass

    def _bootstrap(self) -> None:
        """If no master appears during the bootstrap window, start an election."""
        time.sleep(config.BOOTSTRAP_ELECTION_DELAY)
        if not self._stop.is_set() and self.group_view.master is None:
            self._log("no master after bootstrap -> starting election")
            self.trigger_election()

    # ====================================================================
    # UDP send / receive
    # ====================================================================
    def _send_udp(self, ip: str, port: int, msg: Dict[str, Any]) -> None:
        data = json.dumps(msg).encode("utf-8")
        sock = self.bcast_sender  # any non-bound UDP socket can send unicast/broadcast
        sock.sendto(data, (ip, port))

    def _bcast_loop(self) -> None:
        while not self._stop.is_set():
            try:
                data, addr = self.bcast_sock.recvfrom(config.UDP_BUFSIZE)
            except OSError:
                break
            self._handle_udp(data, addr)

    def _ctrl_loop(self) -> None:
        while not self._stop.is_set():
            try:
                data, addr = self.ctrl_sock.recvfrom(config.UDP_BUFSIZE)
            except OSError:
                break
            self._handle_udp(data, addr)

    def _handle_udp(self, data: bytes, addr) -> None:
        try:
            msg = json.loads(data.decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            return
        if not M.is_valid(msg):
            return
        t = msg["t"]
        if t == M.HEARTBEAT:
            self._on_heartbeat(msg)
        elif t == M.SERVER_HELLO:
            self._on_server_hello(msg)
        elif t == M.SERVER_WELCOME:
            self._on_server_welcome(msg)
        elif t == M.CLIENT_DISCOVER:
            self._on_client_discover(msg, addr)
        elif t == M.ELECTION:
            self._on_election(msg)
        elif t == M.ELECTION_ACK:
            self._on_election_ack(msg)
        elif t == M.COORDINATOR:
            self._on_coordinator(msg)

    # ====================================================================
    # Discovery
    # ====================================================================
    def _on_server_hello(self, msg: Dict[str, Any]) -> None:
        sender = msg["sender"]
        if sender == self.self_id:
            return
        reply_port = int(msg["reply_port"])
        is_new = self.group_view.upsert(sender, reply_port)
        self.group_view.mark_seen(sender)
        # Reply with our view + current master.
        welcome = discovery.build_welcome(self.self_id, self.udp_port, self.group_view.export())
        ip = msg.get("ip") or nid.parse_id(sender)[0]
        self._send_udp(ip, reply_port, welcome)
        if is_new:
            self._log(f"discovered server {sender}")
            self._maybe_elect_on_join(sender)

    def _on_server_welcome(self, msg: Dict[str, Any]) -> None:
        sender = msg["sender"]
        if sender == self.self_id:
            return
        self.group_view.upsert(sender, int(msg["reply_port"]))
        self.group_view.mark_seen(sender)
        view = msg.get("view", {})
        self.group_view.import_members(view)
        master = view.get("master")
        with self._lock:
            in_election = self.election_active
        if master and self.group_view.master is None and not in_election:
            # Adopt the existing master and attach as a backup.
            if self.group_view.contains(master) or master == sender:
                self._become_follower(master)

    def _on_client_discover(self, msg: Dict[str, Any], addr) -> None:
        master = self.group_view.master
        master_ip, master_tcp = (None, None)
        if master:
            master_ip, master_tcp = nid.parse_id(master)
        offer = discovery.build_offer(self.self_id, self.udp_port, master,
                                      master_ip, master_tcp, master == self.self_id)
        # Clients listen on the ephemeral socket they sent from: reply to source.
        self._send_udp(addr[0], addr[1], offer)

    # ====================================================================
    # Heartbeats / failure handling
    # ====================================================================
    def _on_heartbeat(self, msg: Dict[str, Any]) -> None:
        sender = msg["sender"]
        if sender == self.self_id:
            return
        is_new = self.heartbeats.on_heartbeat(sender, int(msg["reply_port"]))
        if is_new:
            self._maybe_elect_on_join(sender)

    def _on_members_dead(self, dead: List[str]) -> None:
        for node_id in dead:
            self._log(f"detected crash of {node_id}")
            with self._conn_lock:
                bc = self.backups.pop(node_id, None)
            if bc:
                bc.close()
        master = self.group_view.master
        if master is None or master in dead:
            self._log("master is gone -> re-election")
            self.trigger_election()

    # ====================================================================
    # Election (LCR over the logical ring, hardened)
    # ====================================================================
    def _alive_ring(self) -> Tuple[List[str], set]:
        ids = self.group_view.member_ids()
        return ring_mod.form_ring(ids), set(ids)

    def trigger_election(self) -> None:
        with self._lock:
            if self.election_active:
                return
            self.election_active = True
            self.participant = True
            self.role = ROLE_CANDIDATE
            self.election_deadline = time.monotonic() + config.ELECTION_OVERALL_TIMEOUT
            self._hop_tried = set()
        ring, alive = self._alive_ring()
        succ = ring_mod.next_alive_successor(ring, self.self_id, alive)
        if succ is None:
            # Alone on the ring -> we are the master.
            self._win_election()
            return
        self._log(f"election: sending my id to successor {succ}")
        self._send_election(succ, self.self_id)

    def _send_election(self, succ: str, mid: str) -> None:
        member = self.group_view.get(succ)
        if member is None:
            return
        with self._lock:
            self._pending_hop = (succ, mid, time.monotonic() + config.ELECTION_HOP_TIMEOUT)
            self._hop_tried.add(succ)
        self._send_udp(member.ip, member.udp_port,
                       M.udp(M.ELECTION, self.self_id, self.udp_port, mid=mid))

    def _on_election(self, msg: Dict[str, Any]) -> None:
        sender = msg["sender"]
        mid = msg["mid"]
        # Acknowledge the hop so the predecessor knows the token advanced.
        member = self.group_view.get(sender)
        if member:
            self._send_udp(member.ip, member.udp_port,
                           M.udp(M.ELECTION_ACK, self.self_id, self.udp_port, mid=mid))
        with self._lock:
            if not self.election_active:
                self.election_active = True
                self.role = ROLE_CANDIDATE
                self.election_deadline = time.monotonic() + config.ELECTION_OVERALL_TIMEOUT
                self._hop_tried = set()
            action, fwd, new_part = lcr.decide(self.self_id, mid, self.participant)
            self.participant = new_part
        if action == lcr.LEADER:
            self._win_election()
        elif action == lcr.FORWARD:
            ring, alive = self._alive_ring()
            succ = ring_mod.next_alive_successor(ring, self.self_id, alive)
            if succ is None:
                self._win_election()
            else:
                self._send_election(succ, fwd)
        # SWALLOW: do nothing

    def _on_election_ack(self, msg: Dict[str, Any]) -> None:
        with self._lock:
            if self._pending_hop and msg["sender"] == self._pending_hop[0]:
                self._pending_hop = None

    def _win_election(self) -> None:
        self._log("won election -> announcing self as master")
        with self._lock:
            self.election_active = False
            self.participant = False
            self._pending_hop = None
        # Announce to all known peers for robust convergence.
        coord = M.udp(M.COORDINATOR, self.self_id, self.udp_port, leader=self.self_id)
        for peer in self.group_view.peers():
            self._send_udp(peer.ip, peer.udp_port, coord)
        self._become_master()

    def _on_coordinator(self, msg: Dict[str, Any]) -> None:
        leader = msg["leader"]
        with self._lock:
            self.election_active = False
            self.participant = False
            self._pending_hop = None
        self.group_view.upsert(msg["sender"], int(msg["reply_port"]))
        if leader == self.self_id:
            self._become_master()
        else:
            self._log(f"new master is {leader}")
            self._become_follower(leader)

    def _election_watchdog(self) -> None:
        while not self._stop.wait(config.MONITOR_INTERVAL):
            with self._lock:
                if not self.election_active:
                    continue
                now = time.monotonic()
                overall_expired = now > self.election_deadline
                hop = self._pending_hop
            if overall_expired:
                self._log("election timed out -> restarting")
                with self._lock:
                    self.election_active = False
                self.trigger_election()
                continue
            if hop and time.monotonic() > hop[2]:
                # Successor did not ACK: route around it to the next alive node.
                succ, mid, _ = hop
                ring, alive = self._alive_ring()
                with self._lock:
                    tried = set(self._hop_tried)
                candidates = [n for n in ring_mod.form_ring(list(alive))
                              if n != self.self_id and n not in tried]
                nxt = None
                start = ring_mod.next_alive_successor(ring, self.self_id, alive)
                for cand in [start] + candidates:
                    if cand and cand != succ and cand not in tried:
                        nxt = cand
                        break
                if nxt is None:
                    self._win_election()
                else:
                    self._log(f"hop to {succ} unacked -> rerouting to {nxt}")
                    self._send_election(nxt, mid)

    def _maybe_elect_on_join(self, joined_id: str) -> None:
        """Report-form trigger: 'election starts when a new server joins'.

        We start an election when a newcomer could outrank the current master
        (or when there is no master yet). LCR then re-converges on the highest
        id. Debounced by ``election_active`` to avoid storms.
        """
        master = self.group_view.master
        with self._lock:
            if self.election_active:
                return
        if master is None or nid.is_greater(joined_id, master):
            self.trigger_election()

    # ====================================================================
    # Role transitions
    # ====================================================================
    def _become_master(self) -> None:
        with self._lock:
            self.role = ROLE_MASTER
        self.group_view.set_master(self.self_id)
        # We are master now: tear down any backup link to a previous master.
        self._set_master_conn(None, None)
        self._log("role = MASTER")

    def _become_follower(self, master_id: str) -> None:
        with self._lock:
            self.role = ROLE_FOLLOWER
        self.group_view.set_master(master_id)
        # Drop any backups we held while master.
        with self._conn_lock:
            old = list(self.backups.values())
            self.backups.clear()
        for c in old:
            c.close()
        self._log(f"role = FOLLOWER (master {master_id})")

    # ====================================================================
    # TCP: accept + per-connection handlers
    # ====================================================================
    def _accept_loop(self) -> None:
        while not self._stop.is_set():
            try:
                sock, addr = self.tcp_sock.accept()
            except OSError:
                break
            threading.Thread(target=self._handle_conn, args=(sock, addr),
                             name="conn", daemon=True).start()

    def _handle_conn(self, sock: socket.socket, addr) -> None:
        conn = Conn(sock, addr)
        try:
            hello = framing.recv_msg(sock)
        except (OSError, ValueError):
            conn.close()
            return
        if not M.is_valid(hello):
            conn.close()
            return
        if hello["t"] == M.CLIENT_HELLO:
            self._serve_client(conn, hello)
        elif hello["t"] == M.BACKUP_HELLO:
            self._serve_backup(conn, hello)
        else:
            conn.close()

    # -- client connection --------------------------------------------------
    def _serve_client(self, conn: Conn, hello: Dict[str, Any]) -> None:
        if self.role != ROLE_MASTER:
            master = self.group_view.master
            mip, mport = (nid.parse_id(master) if master else (None, None))
            conn.send(M.tcp(M.REDIRECT, master=master, master_ip=mip, master_tcp_port=mport))
            conn.close()
            return
        client_id = hello.get("client_id", f"{conn.addr[0]}:{conn.addr[1]}")
        conn.client_id = client_id
        with self._conn_lock:
            self.clients[client_id] = conn
        self._log(f"client connected: {client_id}")
        # Full state transfer so the client starts consistent.
        conn.send(M.tcp(M.STATE_SNAPSHOT, seq=self.oplog.last_seq,
                        snapshot=self.store.snapshot(), meta=self.oplog.meta_snapshot()))
        try:
            while not self._stop.is_set():
                msg = framing.recv_msg(conn.sock)
                if msg is None:
                    break
                if not M.is_valid(msg):
                    continue
                if msg["t"] == M.OP:
                    self._handle_client_op(conn, msg["op"])
                elif msg["t"] == M.NACK:
                    self._retransmit(conn, int(msg["from_seq"]), int(msg["to_seq"]), to_client=True)
        except (OSError, ValueError):
            pass
        finally:
            with self._conn_lock:
                if self.clients.get(client_id) is conn:
                    del self.clients[client_id]
            conn.close()
            self._log(f"client disconnected: {client_id}")

    def _handle_client_op(self, conn: Conn, op: Dict[str, Any]) -> None:
        op.setdefault("lamport", self.clock.tick())
        ok, seq = self.sequencer.submit(op)
        if ok:
            conn.send(M.tcp(M.OP_ACK, op_uuid=op.get("op_uuid"), seq=seq))
            self._persist()
        else:
            conn.send(M.tcp(M.OP_ACK, op_uuid=op.get("op_uuid"), seq=None, error="no-quorum"))

    # -- backup connection (master side) -----------------------------------
    def _serve_backup(self, conn: Conn, hello: Dict[str, Any]) -> None:
        if self.role != ROLE_MASTER:
            master = self.group_view.master
            mip, mport = (nid.parse_id(master) if master else (None, None))
            conn.send(M.tcp(M.REDIRECT, master=master, master_ip=mip, master_tcp_port=mport))
            conn.close()
            return
        node_id = hello.get("node_id", "")
        have_seq = int(hello.get("have_seq", 0))
        conn.node_id = node_id
        with self._conn_lock:
            self.backups[node_id] = conn
        self._log(f"backup attached: {node_id} (have_seq={have_seq})")
        if have_seq < self.oplog.last_seq:
            conn.send(M.tcp(M.STATE_SNAPSHOT, seq=self.oplog.last_seq,
                            snapshot=self.store.snapshot(), meta=self.oplog.meta_snapshot()))
        try:
            while not self._stop.is_set():
                msg = framing.recv_msg(conn.sock)
                if msg is None:
                    break
                if not M.is_valid(msg):
                    continue
                if msg["t"] == M.REPLICATE_ACK:
                    self.sequencer.on_backup_ack(node_id, int(msg["seq"]))
                elif msg["t"] == M.NACK:
                    self._retransmit(conn, int(msg["from_seq"]), int(msg["to_seq"]), to_client=False)
        except (OSError, ValueError):
            pass
        finally:
            with self._conn_lock:
                if self.backups.get(node_id) is conn:
                    del self.backups[node_id]
            conn.close()

    # ====================================================================
    # Master-side replication helpers (called by the sequencer)
    # ====================================================================
    def _replicate_to_backups(self, seq: int, op: Dict[str, Any]) -> None:
        msg = M.tcp(M.REPLICATE, seq=seq, op=op)
        with self._conn_lock:
            conns = list(self.backups.values())
        for c in conns:
            c.send(msg)

    def _broadcast_commit(self, seq: int, op: Dict[str, Any]) -> None:
        msg = M.tcp(M.COMMIT, seq=seq, op=op)
        with self._conn_lock:
            conns = list(self.clients.values())
        for c in conns:
            c.send(msg)

    def _retransmit(self, conn: Conn, from_seq: int, to_seq: int, to_client: bool) -> None:
        for seq in range(from_seq, to_seq + 1):
            op = self.oplog.get(seq)
            if op is None:
                continue
            if to_client:
                conn.send(M.tcp(M.COMMIT, seq=seq, op=op))
            else:
                conn.send(M.tcp(M.REPLICATE, seq=seq, op=op))

    # ====================================================================
    # Follower-side master link (connect to master, receive replication)
    # ====================================================================
    def _master_link_manager(self) -> None:
        while not self._stop.wait(0.5):
            master = self.group_view.master
            if not master or master == self.self_id or self.role == ROLE_MASTER:
                if self.master_conn is not None and (not master or master == self.self_id):
                    self._set_master_conn(None, None)
                continue
            if self._master_conn_target != master or self.master_conn is None:
                self._connect_to_master(master)

    def _set_master_conn(self, conn: Optional[Conn], target: Optional[str]) -> None:
        old = self.master_conn
        self.master_conn = conn
        self._master_conn_target = target
        if old is not None and old is not conn:
            old.close()

    def _connect_to_master(self, master_id: str) -> None:
        ip, port = nid.parse_id(master_id)
        try:
            sock = socket.create_connection((ip, port), timeout=config.SOCKET_TIMEOUT)
            sock.settimeout(None)
        except OSError:
            return
        conn = Conn(sock, (ip, port))
        conn.send(M.tcp(M.BACKUP_HELLO, node_id=self.self_id, have_seq=self.oplog.last_seq))
        self._set_master_conn(conn, master_id)
        self._log(f"attached to master {master_id} as backup")
        threading.Thread(target=self._master_link_loop, args=(conn, master_id),
                         name="master-link-rx", daemon=True).start()

    def _master_link_loop(self, conn: Conn, master_id: str) -> None:
        try:
            while not self._stop.is_set():
                msg = framing.recv_msg(conn.sock)
                if msg is None:
                    break
                if not M.is_valid(msg):
                    continue
                t = msg["t"]
                if t == M.STATE_SNAPSHOT:
                    self._apply_state_snapshot(msg)
                    conn.send(M.tcp(M.REPLICATE_ACK, seq=self.oplog.last_seq))
                elif t == M.REPLICATE:
                    self._apply_replicated(conn, int(msg["seq"]), msg["op"])
                elif t == M.REDIRECT:
                    break  # we connected to a stale master; manager will retry
        except (OSError, ValueError):
            pass
        finally:
            conn.close()
            if self.master_conn is conn:
                self.master_conn = None
                self._master_conn_target = None

    def _apply_replicated(self, conn: Conn, seq: int, op: Dict[str, Any]) -> None:
        applied, missing = self.delivery.deliver(seq, op)
        if applied:
            self._persist()
        if missing:
            conn.send(M.tcp(M.NACK, from_seq=missing[0], to_seq=missing[1]))
        # Acknowledge up to our contiguous head so the master's quorum can count us.
        conn.send(M.tcp(M.REPLICATE_ACK, seq=self.oplog.last_seq))

    def _apply_state_snapshot(self, msg: Dict[str, Any]) -> None:
        self.store.load(msg.get("snapshot", {}))
        self.oplog.load_meta(msg.get("meta", {}))
        self.delivery.reset_to(self.oplog.last_seq)
        self._persist()
        self._log(f"state transfer applied up to seq {self.oplog.last_seq}")

    # ====================================================================
    # Persistence / logging
    # ====================================================================
    def _persist(self) -> None:
        try:
            self._snap_queue.put_nowait({
                "seq": self.oplog.last_seq,
                "snapshot": self.store.snapshot(),
                "meta": self.oplog.meta_snapshot(),
            })
        except Exception:
            pass

    def _log(self, text: str) -> None:
        print(f"[{time.strftime('%H:%M:%S')}] [{self.self_id}] {text}", flush=True)
