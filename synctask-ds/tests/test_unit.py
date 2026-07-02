"""Unit tests for the deterministic pieces (no sockets, fast)."""
import unittest

from synctask.common import node_id as nid
from synctask.election import lcr
from synctask.membership import ring as ring_mod
from synctask.replication.delivery import OrderedDelivery
from synctask.state.oplog import OpLog
from synctask.state.todo_store import TodoStore


class TestNodeId(unittest.TestCase):
    def test_order_by_ip_then_port(self):
        self.assertTrue(nid.is_greater("127.0.0.1:7000", "127.0.0.1:6000"))
        self.assertTrue(nid.is_greater("10.0.0.2:6000", "10.0.0.1:9000"))
        # Same IP, higher port wins (this is the same-host demo case).
        self.assertTrue(nid.is_greater("192.168.0.5:6003", "192.168.0.5:6001"))

    def test_parse(self):
        self.assertEqual(nid.parse_id("192.168.0.5:6003"), ("192.168.0.5", 6003))


class TestRing(unittest.TestCase):
    def test_form_ring_sorted_and_unique(self):
        r = ring_mod.form_ring(["127.0.0.1:6003", "127.0.0.1:6001", "127.0.0.1:6001"])
        self.assertEqual(r, ["127.0.0.1:6001", "127.0.0.1:6003"])

    def test_successor_wraps(self):
        r = ["a:1", "a:2", "a:3"]
        self.assertEqual(ring_mod.successor(r, "a:3"), "a:1")

    def test_next_alive_skips_dead(self):
        r = ["127.0.0.1:6001", "127.0.0.1:6002", "127.0.0.1:6003"]
        alive = {"127.0.0.1:6001", "127.0.0.1:6003"}  # 6002 dead
        self.assertEqual(
            ring_mod.next_alive_successor(r, "127.0.0.1:6001", alive),
            "127.0.0.1:6003")

    def test_highest(self):
        self.assertEqual(ring_mod.highest(["a:1", "a:9", "a:3"]), "a:9")


class TestLCR(unittest.TestCase):
    def test_forward_higher_incoming(self):
        action, mid, part = lcr.decide("a:1", "a:5", False)
        self.assertEqual((action, mid, part), (lcr.FORWARD, "a:5", True))

    def test_forward_own_when_smaller_and_not_participant(self):
        action, mid, part = lcr.decide("a:5", "a:1", False)
        self.assertEqual((action, mid, part), (lcr.FORWARD, "a:5", True))

    def test_swallow_smaller_when_participant(self):
        action, mid, part = lcr.decide("a:5", "a:1", True)
        self.assertEqual(action, lcr.SWALLOW)

    def test_leader_on_own_id(self):
        action, mid, part = lcr.decide("a:5", "a:5", True)
        self.assertEqual((action, mid), (lcr.LEADER, "a:5"))


class TestTodoStore(unittest.TestCase):
    def setUp(self):
        self.s = TodoStore()

    def test_add_edit_complete_delete(self):
        self.s.apply({"type": "ADD", "task_id": "t1", "text": "a", "priority": 2})
        self.s.apply({"type": "EDIT", "task_id": "t1", "text": "b"})
        self.s.apply({"type": "COMPLETE", "task_id": "t1", "done": True})
        items = self.s.listing()
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0]["text"], "b")
        self.assertTrue(items[0]["done"])
        self.s.apply({"type": "DELETE", "task_id": "t1"})
        self.assertEqual(len(self.s), 0)

    def test_add_is_idempotent(self):
        op = {"type": "ADD", "task_id": "t1", "text": "a", "priority": 2}
        self.s.apply(op)
        self.s.apply(op)  # duplicate delivery must not duplicate the task
        self.assertEqual(len(self.s), 1)

    def test_listing_sorted_by_priority(self):
        self.s.apply({"type": "ADD", "task_id": "t1", "text": "low", "priority": 5})
        self.s.apply({"type": "ADD", "task_id": "t2", "text": "high", "priority": 1})
        self.assertEqual([t["text"] for t in self.s.listing()], ["high", "low"])

    def test_snapshot_roundtrip(self):
        self.s.apply({"type": "ADD", "task_id": "t1", "text": "a", "priority": 2})
        snap = self.s.snapshot()
        s2 = TodoStore()
        s2.load(snap)
        self.assertEqual(s2.listing(), self.s.listing())


class TestOpLog(unittest.TestCase):
    def test_contiguous_and_dedup(self):
        log = OpLog()
        self.assertTrue(log.record(1, {"op_uuid": "u1"}))
        self.assertFalse(log.record(3, {"op_uuid": "u3"}))   # gap rejected
        self.assertTrue(log.record(2, {"op_uuid": "u2"}))
        self.assertEqual(log.last_seq, 2)
        self.assertEqual(log.seq_for_uuid("u1"), 1)

    def test_tail(self):
        log = OpLog()
        for i in range(1, 4):
            log.record(i, {"op_uuid": f"u{i}"})
        self.assertEqual([s for s, _ in log.tail(1)], [2, 3])


class TestOrderedDelivery(unittest.TestCase):
    def setUp(self):
        self.store = TodoStore()
        self.oplog = OpLog()
        self.d = OrderedDelivery(self.store, self.oplog)

    def _op(self, n):
        return {"op_uuid": f"u{n}", "type": "ADD", "task_id": f"t{n}",
                "text": str(n), "priority": 3}

    def test_in_order(self):
        applied, missing = self.d.deliver(1, self._op(1))
        self.assertEqual([s for s, _ in applied], [1])
        self.assertIsNone(missing)

    def test_out_of_order_buffers_and_reports_gap(self):
        applied, missing = self.d.deliver(3, self._op(3))  # gap: missing 1,2
        self.assertEqual(applied, [])
        self.assertEqual(missing, (1, 2))
        # Fill the gap; buffered 3 should drain too.
        self.d.deliver(1, self._op(1))
        applied, missing = self.d.deliver(2, self._op(2))
        self.assertEqual([s for s, _ in applied], [2, 3])
        self.assertIsNone(missing)
        self.assertEqual(len(self.store), 3)

    def test_duplicate_ignored(self):
        self.d.deliver(1, self._op(1))
        applied, _ = self.d.deliver(1, self._op(1))
        self.assertEqual(applied, [])
        self.assertEqual(len(self.store), 1)


if __name__ == "__main__":
    unittest.main()
