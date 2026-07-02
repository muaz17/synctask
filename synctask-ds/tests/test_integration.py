"""Integration tests: a real 3-server cluster over loopback sockets.

Covers discovery, LCR election (highest id wins), primary-backup replication
with quorum, master-crash failover with re-election, and state preservation.
These spin up real ServerNode instances (with their multiprocessing snapshot
workers), so they are slower than the unit tests.

Set SYNCTASK_SKIP_INTEGRATION=1 to skip (e.g. on a restricted CI sandbox).
"""
import os
import socket
import time
import unittest
import uuid

from synctask import config
from synctask.common import framing
from synctask.common import messages as M
from synctask.server.server_node import ServerNode

IP = "127.0.0.1"


def _node(tcp, udp, seeds):
    cfg = config.Config(tcp_port=tcp, udp_port=udp, advertise_ip=IP,
                        use_broadcast=False, seed_hosts=seeds)
    n = ServerNode(cfg)
    n.start()
    return n


def _wait(cond, timeout, msg):
    end = time.time() + timeout
    while time.time() < end:
        if cond():
            return
        time.sleep(0.2)
    raise AssertionError("timeout waiting for: " + msg)


def _add(master_ip, master_tcp, text):
    s = socket.create_connection((master_ip, master_tcp), timeout=3)
    try:
        framing.send_msg(s, M.tcp(M.CLIENT_HELLO, client_id="t-adder"))
        s.settimeout(3)
        op = {"op_uuid": uuid.uuid4().hex, "type": "ADD",
              "task_id": uuid.uuid4().hex, "text": text, "priority": 3}
        framing.send_msg(s, M.tcp(M.OP, op=op))
        end = time.time() + 3
        while time.time() < end:
            m = framing.recv_msg(s)
            if m and m["t"] == M.OP_ACK:
                return
    finally:
        s.close()


@unittest.skipIf(os.environ.get("SYNCTASK_SKIP_INTEGRATION") == "1",
                 "integration tests skipped via env")
class TestCluster(unittest.TestCase):
    def setUp(self):
        self.nodes = []

    def tearDown(self):
        for n in self.nodes:
            try:
                n.stop()
            except Exception:
                pass
        time.sleep(0.3)

    def test_election_replication_and_failover(self):
        n1 = _node(6601, 7601, [f"{IP}:7602", f"{IP}:7603"])
        n2 = _node(6602, 7602, [f"{IP}:7601", f"{IP}:7603"])
        n3 = _node(6603, 7603, [f"{IP}:7601", f"{IP}:7602"])
        self.nodes = [n1, n2, n3]
        master = f"{IP}:6603"  # highest id

        _wait(lambda: all(n.group_view.master == master for n in self.nodes),
              15, "cluster converges on highest-id master")
        _wait(lambda: len(n3.backups) == 2, 8, "both backups attach")

        for text in ("alpha", "beta"):
            _add(IP, 6603, text)
        _wait(lambda: all(len(n.store) == 2 for n in self.nodes), 6,
              "ops replicate to all servers")

        # Crash the master.
        n3.stop()
        self.nodes = [n1, n2]
        new_master = f"{IP}:6602"
        _wait(lambda: all(n.group_view.master == new_master for n in self.nodes),
              15, "survivors re-elect the next-highest id")

        # State survived the failover (new master was a synced backup).
        self.assertTrue(all(len(n.store) == 2 for n in self.nodes),
                        "state preserved across failover")

        # New writes still work on the new master.
        _wait(lambda: len(n2.backups) == 1, 8, "backup re-attaches to new master")
        _add(IP, 6602, "gamma")
        _wait(lambda: all(len(n.store) == 3 for n in self.nodes), 6,
              "new op replicates after failover")


if __name__ == "__main__":
    unittest.main()
