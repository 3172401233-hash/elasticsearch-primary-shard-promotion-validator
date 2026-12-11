import unittest

from shard_promotion_validator.acceptance import resource_cap_gate
from shard_promotion_validator.bounded import (
    BoundedMap, BoundedQueue, CapacityExceeded, ResourceLimits,
)
from shard_promotion_validator.model import AllocationTask, TranslogEntry
from shard_promotion_validator.translog import Translog


class BoundedMapTests(unittest.TestCase):
    def test_entry_cap_is_fail_closed(self):
        store = BoundedMap(max_entries=2, name="t")
        store["a"] = object()
        store["b"] = object()
        with self.assertRaises(CapacityExceeded):
            store["c"] = object()
        self.assertEqual(store.insert_rejections, 1)

    def test_byte_cap_is_enforced(self):
        store = BoundedMap(max_entries=100, name="bytes", max_bytes=64)
        with self.assertRaises(CapacityExceeded):
            store["k"] = b"x" * 128

    def test_lru_eviction_policy(self):
        store = BoundedMap(max_entries=2, name="lru", evict_on_full=True)
        store["a"] = 1
        store["b"] = 2
        store["c"] = 3
        self.assertNotIn("a", store)
        self.assertIn("c", store)
        self.assertGreaterEqual(store.evictions, 1)

    def test_invalid_limits_rejected(self):
        with self.assertRaises(ValueError):
            BoundedMap(max_entries=0, name="bad")


class BoundedQueueTests(unittest.TestCase):
    def test_queue_cap_and_backpressure_count(self):
        queue = BoundedQueue(max_entries=2, name="tasks")
        queue.push(AllocationTask("t1", "s/0", "n1"))
        queue.push(AllocationTask("t2", "s/0", "n1"))
        with self.assertRaises(CapacityExceeded):
            queue.push(AllocationTask("t3", "s/0", "n1"))
        self.assertEqual(queue.push_rejections, 1)
        task = queue.popleft()
        self.assertEqual(task.task_id, "t1")


class TranslogCapTests(unittest.TestCase):
    def _entry(self, seq, op="op"):
        return TranslogEntry(
            term=1, seq=seq, op_id="%s-%d" % (op, seq), doc_id="d",
            payload_digest="digest", doc_version=1, state_version=1,
            node_id="n1")

    def test_hard_entry_cap(self):
        log = Translog("s/0", "n1", max_total_entries=3,
                       max_total_bytes=10 ** 9)
        for seq in range(1, 4):
            log.append(self._entry(seq))
        with self.assertRaises(CapacityExceeded):
            log.append(self._entry(4))

    def test_roll_and_incremental_view(self):
        log = Translog("s/0", "n1", max_active_entries=2,
                       max_total_entries=100, max_total_bytes=10 ** 9)
        for seq in range(1, 5):
            log.append(self._entry(seq))
        self.assertGreaterEqual(log.rolls, 1)
        self.assertEqual(log.max_seq(), 4)
        self.assertIn("d", log.view)
        self.assertEqual(log.view["d"]["seq"], 4)


class ResourceCapGateTests(unittest.TestCase):
    def test_acceptance_cap_gate_enforces_all_families(self):
        gate = resource_cap_gate()
        self.assertTrue(gate["passed"], msg=gate)
        for family in ("shard_copies", "translog", "allocation_tasks",
                       "search_requests", "cluster_state",
                       "allocation_backpressure"):
            self.assertTrue(gate[family]["enforced"], msg=(family, gate[family]))

    def test_limits_are_positive(self):
        limits = ResourceLimits()
        for value in limits.as_dict().values():
            self.assertGreater(value, 0)


if __name__ == "__main__":
    unittest.main()
