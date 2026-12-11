import unittest

from shard_promotion_validator.bounded import ResourceLimits
from shard_promotion_validator.engine import FencedPromotionEngine
from shard_promotion_validator.model import (
    DecisionCode, SearchRequest, WriteRequest,
)
from shard_promotion_validator.translog import Translog, reconcile_logs

ORDERS_KEY = "orders-000001/0"
ORDERS_INDEX = "orders-000001"


def make_entry(term, seq, op_id, doc_id="doc-1", doc_version=1,
               acked=True, digest=None):
    from shard_promotion_validator.model import TranslogEntry
    return TranslogEntry(
        term=term, seq=seq, op_id=op_id, doc_id=doc_id,
        payload_digest=digest or ("digest-%s" % op_id),
        doc_version=doc_version, state_version=1, node_id="n",
        acked=acked, ack_at_ms=seq if acked else None)


class IdempotencyTests(unittest.TestCase):
    def setUp(self):
        self.engine = FencedPromotionEngine(ResourceLimits(), seed=11,
                                            lease_ttl_ms=10_000)
        self.engine.bootstrap(0)

    def test_retry_same_op_returns_same_version(self):
        request = WriteRequest(
            op_id="OP-1", doc_id="doc-100", payload={"v": 1},
            alias=ORDERS_INDEX, sent_at_ms=10, shard_key=ORDERS_KEY)
        first = self.engine.client_write(request)
        self.assertTrue(first.accepted, first.detail)
        retry = self.engine.client_write(WriteRequest(
            op_id="OP-1", doc_id="doc-100", payload={"v": 1},
            alias=ORDERS_INDEX, sent_at_ms=20, target_node="node-a",
            shard_key=ORDERS_KEY))
        self.assertTrue(retry.accepted)
        self.assertTrue(retry.duplicate)
        self.assertEqual(retry.token, first.token)
        log = self.engine.copies[ORDERS_KEY]["node-a"].translog
        self.assertEqual(
            [e for e in log.all_entries() if e.op_id == "OP-1"],
            [log.find_op("OP-1")])

    def test_different_payload_same_op_is_conflict_at_reconcile(self):
        primary = Translog("k/0", "node-b", max_total_entries=100,
                           max_total_bytes=10 ** 7)
        old = Translog("k/0", "node-a", max_total_entries=100,
                       max_total_bytes=10 ** 7)
        primary.append(make_entry(1, 1, "OP-X", digest="payload-a"))
        old.append(make_entry(1, 1, "OP-X", digest="payload-b"))
        result = reconcile_logs(primary, old)
        self.assertFalse(result.ok)
        self.assertTrue(result.conflicts)


class FencingTests(unittest.TestCase):
    def setUp(self):
        self.engine = FencedPromotionEngine(ResourceLimits(), seed=12,
                                            lease_ttl_ms=10_000)
        self.engine.bootstrap(0)

    def _promote_with_cutover(self):
        e = self.engine
        e.client_write(WriteRequest(
            op_id="OP-PRE", doc_id="doc-pre", payload={"x": 1},
            alias=ORDERS_INDEX, sent_at_ms=100, shard_key=ORDERS_KEY))
        e.fail_node("node-a", 400)
        e.detect_failure("node-a", 450)
        e.elect_master(800)
        e.prepare_promotion(ORDERS_KEY, "node-b", 900)
        snap = e.publish_atomic_bundle(
            1000, promotions={ORDERS_KEY: "node-b"}, reason="test-cutover")
        e.deliver("node-b", snap, 1000)
        e.mark_cutover(ORDERS_KEY, 1000)
        e.deliver("node-c", snap, 1040)
        e.deliver("node-d", snap, 1080)
        return snap

    def test_old_primary_write_refresh_and_allocation_fenced(self):
        e = self.engine
        e.start_relocation(ORDERS_KEY, "node-a", "node-d",
                           "reloc-orders-0", 200, copied_seq=5)
        self._promote_with_cutover()
        e.recover_node("node-a", 1500)
        e.rejoin_with_latest_state("node-a", 1500)

        stale_write = e.client_write(WriteRequest(
            op_id="OP-STALE", doc_id="doc-stale", payload={"z": 1},
            alias=ORDERS_INDEX, client_state_version=1, sent_at_ms=1520,
            target_node="node-a", claimed_term=1, claimed_fence=10001,
            shard_key=ORDERS_KEY))
        self.assertFalse(stale_write.accepted)
        self.assertEqual(stale_write.code, DecisionCode.PRIMARY_FENCED)

        refresh = e.refresh_shard("node-a", ORDERS_KEY, 1530)
        self.assertFalse(refresh["allowed"])
        self.assertEqual(refresh["code"], DecisionCode.STALE_REFRESH_FENCED)

        task = e.tasks.get("reloc-orders-0")
        self.assertIsNotNone(task)
        allowed = e.attempt_stale_allocation("node-a", task, 1540)
        self.assertFalse(allowed)

    def test_new_primary_serves_after_cutover(self):
        e = self.engine
        self._promote_with_cutover()
        receipt = e.client_write(WriteRequest(
            op_id="OP-NEW", doc_id="doc-new", payload={"y": 2},
            alias="orders-current", sent_at_ms=1600, shard_key=ORDERS_KEY))
        self.assertTrue(receipt.accepted, receipt.detail)
        self.assertEqual(receipt.term, 2)
        search = e.search(SearchRequest(
            query_id="q-new", alias=ORDERS_INDEX, doc_id="doc-new",
            sent_at_ms=1610, target_node="node-b", shard_key=ORDERS_KEY))
        self.assertTrue(search.served)
        self.assertEqual(search.hits[0].op_id, "OP-NEW")

    def test_lease_expiry_self_fences(self):
        engine = FencedPromotionEngine(ResourceLimits(), seed=13,
                                      lease_ttl_ms=50)
        engine.bootstrap(0)
        receipt = engine.client_write(WriteRequest(
            op_id="OP-LEASE", doc_id="doc-l", payload={}, alias=ORDERS_INDEX,
            sent_at_ms=100, shard_key=ORDERS_KEY))
        self.assertFalse(receipt.accepted)
        self.assertEqual(receipt.code, DecisionCode.LEASE_EXPIRED)

    def test_relocation_target_is_not_write_or_refresh_owner(self):
        e = self.engine
        e.start_relocation(ORDERS_KEY, "node-a", "node-d", "rel-1", 200,
                           copied_seq=5)
        write = e.client_write(WriteRequest(
            op_id="OP-RT", doc_id="doc-rt", payload={}, alias=ORDERS_INDEX,
            sent_at_ms=210, target_node="node-d", shard_key=ORDERS_KEY))
        self.assertFalse(write.accepted)
        self.assertEqual(write.code, DecisionCode.RELOCATION_TARGET_FENCED)
        refresh = e.refresh_shard("node-d", ORDERS_KEY, 220)
        self.assertFalse(refresh["allowed"])

    def test_search_budget_hard_cap(self):
        engine = FencedPromotionEngine(
            ResourceLimits(max_inflight_search_requests=1), seed=14)
        engine.bootstrap(0)
        engine.inflight["held"] = {"at": 0}
        result = engine.search(SearchRequest(
            query_id="q-cap", alias=ORDERS_INDEX, doc_id="doc-1",
            sent_at_ms=1, shard_key=ORDERS_KEY))
        self.assertFalse(result.served)
        self.assertEqual(result.code, DecisionCode.SEARCH_BUDGET_EXCEEDED)


class ReconcileTests(unittest.TestCase):
    def test_acked_op_on_old_primary_is_merged_not_lost(self):
        primary = Translog("k/0", "node-b", max_total_entries=100,
                           max_total_bytes=10 ** 7)
        old = Translog("k/0", "node-a", max_total_entries=100,
                       max_total_bytes=10 ** 7)
        primary.append(make_entry(1, 1, "OP-1"))
        old.append(make_entry(1, 1, "OP-1"))
        old.append(make_entry(1, 2, "OP-ACK"))
        old.append(make_entry(1, 3, "OP-TAIL", acked=False))
        result = reconcile_logs(primary, old)
        self.assertTrue(result.ok)
        self.assertEqual(sorted(result.op_versions), ["OP-1", "OP-ACK"])
        self.assertEqual([e.op_id for e in result.merged_from_old], ["OP-ACK"])
        self.assertEqual([e.op_id for e in result.quarantined], ["OP-TAIL"])


if __name__ == "__main__":
    unittest.main()
