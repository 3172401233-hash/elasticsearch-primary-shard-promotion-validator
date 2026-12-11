"""Hardened reference protocol: generation-fenced primary promotion.

This is the *safe* plane of the validator.  It implements the mechanisms the
brief requires:

* monotonic cluster-state versions; mapping + alias + pipeline + routing are
  published in one immutable snapshot and requests pin one snapshot;
* each shard tenure has a ``primary_term`` and an opaque ``fence_token``;
  every write/refresh/allocation is gated against the installed lease, so a
  revived old primary or a stale relocation target is rejected;
* external operations carry a globally unique ``op_id`` and the translog is
  reconciled by op id; retries return the original receipt (one version);
* promotion runs a sync barrier over acknowledged prefixes and cancels the
  in-flight relocation generation before opening the new primary write gate;
* searches are only served by current primaries or caught-up replicas and
  carry the binding triple of one pinned state.
"""

from __future__ import annotations

import random
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

from .bounded import BoundedMap, BoundedQueue, CapacityExceeded, ResourceLimits
from .model import (
    AllocationTask, AllocTaskState, AliasBinding, ClusterStateSnapshot,
    DecisionCode, MappingSpec, NodeRecord, NodeStatus, PipelineSpec,
    ReplicaAssignment, RelocationBinding, RoutingEntry, SearchRequest,
    SearchResult, SearchHit, ShardRole, ShardState, TranslogEntry,
    WriteReceipt, WriteRequest, canonical_digest,
)
from .translog import ReconcileResult, Translog, reconcile_logs


ORDERS_INDEX = "orders-000001"
ORDERS_INDEX_V2 = "orders-000002"
ORDERS_ALIAS = "orders-current"
PIPELINE_ID = "orders-enrich"
METRICS_INDEX = "metrics"


@dataclass
class ShardInstance:
    shard_key: str
    index: str
    shard_no: int
    node_id: str
    translog: Translog
    role: str = ShardRole.REPLICA
    state: str = ShardState.INIT
    term: int = 0
    fence_token: int = 0
    lease_deadline_ms: int = 0
    write_gate_open: bool = False
    caught_up: bool = False
    applied_state_version: int = 0
    refresh_count: int = 0
    last_refresh_ms: Optional[int] = None
    fenced_terms: List[int] = field(default_factory=list)
    doc_versions: Dict[str, int] = field(default_factory=dict)


class FencedPromotionEngine:
    """In-process deterministic cluster running the fenced protocol."""

    def __init__(
        self,
        limits: Optional[ResourceLimits] = None,
        seed: int = 7,
        lease_ttl_ms: int = 1500,
    ) -> None:
        self.limits = limits or ResourceLimits()
        self.seed = seed
        self.rng = random.Random(seed)
        self.lease_ttl_ms = lease_ttl_ms
        self.now_ms = 0
        self.trace: List[Dict[str, Any]] = []
        self._ord = 0

        self.nodes: Dict[str, NodeRecord] = {}
        self.copies: Dict[str, Dict[str, ShardInstance]] = {}
        self._copy_count = 0

        self.states: "BoundedMap[int, ClusterStateSnapshot]" = BoundedMap(
            max_entries=self.limits.max_cluster_state_versions,
            name="cluster-state-history",
            max_bytes=self.limits.max_cluster_state_bytes,
        )
        self.latest_version = 0
        self._routing: Dict[str, RoutingEntry] = {}
        self._aliases: Dict[str, AliasBinding] = {}
        self._mappings: Dict[str, MappingSpec] = {}
        self._pipelines: Dict[str, PipelineSpec] = {}

        self.master_node: Optional[str] = None
        self.master_term = 1
        self._fence_counter = 0

        self.idempotency: "BoundedMap[str, WriteReceipt]" = BoundedMap(
            max_entries=self.limits.max_idempotency_records,
            name="idempotency-receipts",
        )
        self.alloc_queue: "BoundedQueue[AllocationTask]" = BoundedQueue(
            max_entries=self.limits.max_pending_allocation_tasks,
            name="pending-allocation-tasks",
            max_bytes=self.limits.max_allocation_task_bytes,
        )
        self.tasks: Dict[str, AllocationTask] = {}
        self.inflight: "BoundedMap[str, dict]" = BoundedMap(
            max_entries=self.limits.max_inflight_search_requests,
            name="inflight-search-requests",
        )

        self.timeline: Dict[str, int] = {}
        self.metrics: Dict[str, Any] = {
            "writes_ok": 0, "writes_idempotent": 0, "writes_rejected": 0,
            "searches_ok": 0, "searches_rejected": 0,
            "refreshes_ok": 0, "refreshes_rejected": 0,
            "allocations_done": 0, "allocations_cancelled": 0,
            "blocked_attempts": 0, "rejections": {},
        }
        self.acked_ops: Dict[str, WriteReceipt] = {}
        self.quarantine_events: List[Dict[str, Any]] = []

    # -- tracing / counters ----------------------------------------------

    def record(self, kind: str, subject: str = "", allowed: bool = True,
               code: str = DecisionCode.OK, detail: str = "",
               at_ms: Optional[int] = None, **data: Any) -> Dict[str, Any]:
        event = {
            "ord": self._ord,
            "at": self.now_ms if at_ms is None else at_ms,
            "kind": kind,
            "actor": data.pop("actor", ""),
            "subject": subject,
            "allowed": allowed,
            "code": code,
            "detail": detail,
            "data": data,
        }
        self._ord += 1
        if len(self.trace) < self.limits.max_trace_events:
            self.trace.append(event)
        if not allowed:
            self.metrics["blocked_attempts"] += 1
            bucket = self.metrics["rejections"].setdefault(code, 0)
            self.metrics["rejections"][code] = bucket + 1
        return event

    def _reject(self, kind: str, subject: str, code: str, detail: str,
                at_ms: int, **data: Any) -> Dict[str, Any]:
        return self.record(kind, subject, allowed=False, code=code,
                           detail=detail, at_ms=at_ms, **data)

    # -- topology bootstrap ----------------------------------------------

    def _new_translog(self, shard_key: str, node_id: str) -> Translog:
        return Translog(
            shard_key=shard_key, node_id=node_id,
            max_active_entries=self.limits.max_translog_entries_per_shard,
            max_active_bytes=self.limits.max_translog_active_bytes,
            max_total_entries=self.limits.max_translog_entries_per_shard * 2,
            max_total_bytes=self.limits.max_translog_total_bytes,
        )

    def add_node(self, node_id: str, master_eligible: bool = True,
                 status: str = NodeStatus.ALIVE) -> NodeRecord:
        node = NodeRecord(node_id=node_id, master_eligible=master_eligible,
                          status=status)
        self.nodes[node_id] = node
        return node

    def register_copy(self, shard_key: str, index: str, shard_no: int,
                      node_id: str, role: str = ShardRole.REPLICA,
                      state: str = ShardState.INIT) -> ShardInstance:
        node = self.nodes[node_id]
        if node.shard_count >= self.limits.max_shards_per_node:
            raise CapacityExceeded(
                "node %s shard-per-node cap %d reached"
                % (node_id, self.limits.max_shards_per_node))
        if self._copy_count >= self.limits.max_shard_copies:
            raise CapacityExceeded(
                "cluster shard-copy cap %d reached"
                % self.limits.max_shard_copies)
        instance = ShardInstance(
            shard_key=shard_key, index=index, shard_no=shard_no,
            node_id=node_id, translog=self._new_translog(shard_key, node_id),
            role=role, state=state,
        )
        self.copies.setdefault(shard_key, {})[node_id] = instance
        node.shard_count += 1
        self._copy_count += 1
        return instance

    def bootstrap(self, at_ms: int = 0) -> ClusterStateSnapshot:
        self.now_ms = at_ms
        for node_id, master in (("node-a", True), ("node-b", True),
                                ("node-c", True), ("node-d", False)):
            self.add_node(node_id, master_eligible=master)
        self.master_node = "node-a"
        self.master_term = 1
        self.nodes["node-a"].master_term = 1

        orders_key = "%s/0" % ORDERS_INDEX
        metrics_key = "%s/0" % METRICS_INDEX

        p0 = self.register_copy(orders_key, ORDERS_INDEX, 0, "node-a",
                                role=ShardRole.PRIMARY, state=ShardState.ACTIVE)
        r1 = self.register_copy(orders_key, ORDERS_INDEX, 0, "node-b",
                                role=ShardRole.REPLICA, state=ShardState.ACTIVE)
        r2 = self.register_copy(orders_key, ORDERS_INDEX, 0, "node-c",
                                role=ShardRole.REPLICA, state=ShardState.ACTIVE)
        m0 = self.register_copy(metrics_key, METRICS_INDEX, 0, "node-c",
                                role=ShardRole.PRIMARY, state=ShardState.ACTIVE)
        mr1 = self.register_copy(metrics_key, METRICS_INDEX, 0, "node-b",
                                 role=ShardRole.REPLICA, state=ShardState.ACTIVE)
        mr2 = self.register_copy(metrics_key, METRICS_INDEX, 0, "node-d",
                                 role=ShardRole.REPLICA, state=ShardState.ACTIVE)

        self._mappings[ORDERS_INDEX] = MappingSpec(
            ORDERS_INDEX, 1, ("title", "status", "created_at"))
        self._mappings[METRICS_INDEX] = MappingSpec(
            METRICS_INDEX, 1, ("metric", "value", "ts"))
        self._pipelines[PIPELINE_ID] = PipelineSpec(
            PIPELINE_ID, 1, ("lowercase",))
        self._aliases[ORDERS_ALIAS] = AliasBinding(
            ORDERS_ALIAS, ORDERS_INDEX, 1, 1, is_write_index=True)

        self._routing[orders_key] = RoutingEntry(
            shard_key=orders_key, primary_node="node-a", primary_term=1,
            fence_token=self._next_fence(), state_version=1,
            replicas=(ReplicaAssignment("node-b", True, True),
                      ReplicaAssignment("node-c", True, True)))
        self._routing[metrics_key] = RoutingEntry(
            shard_key=metrics_key, primary_node="node-c", primary_term=1,
            fence_token=self._next_fence(), state_version=1,
            replicas=(ReplicaAssignment("node-b", True, True),
                      ReplicaAssignment("node-d", True, True)))

        # Seed the durable prefix: orders seq 1..10 (doc-43 already at v1),
        # metrics seq 1..5.  Every seeded entry is replicated to ISR copies.
        self._seed_log(p0, (r1, r2), orders_key, seed_docs=True)
        self._seed_log(m0, (mr1, mr2), metrics_key, seed_docs=False,
                       prefix="metric")

        snap = self.publish_state("bootstrap-healthy-cluster",
                                  change_set=["bootstrap"], at_ms=at_ms)
        for node_id in self.nodes:
            self.apply_state(node_id, snap, at_ms=at_ms)
        self.timeline["bootstrap_at"] = at_ms
        self.record("CLUSTER_BOOTSTRAP", "cluster", at_ms=at_ms,
                    version=snap.version, master=self.master_node)
        return snap

    def _next_fence(self) -> int:
        self._fence_counter += 1
        return 10_000 + self._fence_counter

    def _seed_log(self, primary: ShardInstance,
                  replicas: Tuple[ShardInstance, ...], shard_key: str,
                  seed_docs: bool, prefix: str = "order") -> None:
        if seed_docs:
            for seq in range(1, 11):
                doc_id = "doc-%d" % seq
                op_id = "EXT-SEED-%03d" % seq
                payload = {"title": "order %d" % seq, "status": "new"}
                if seq == 10:
                    doc_id = "doc-43"
                    op_id = "EXT-SEED-43"
                    payload = {"title": "order-43", "status": "created"}
                entry = TranslogEntry(
                    term=1, seq=seq, op_id=op_id, doc_id=doc_id,
                    payload_digest=canonical_digest(payload),
                    doc_version=1, state_version=1, node_id=primary.node_id,
                    payload=payload, acked=True, ack_at_ms=0,
                    pipeline_tag="pipe-v1")
                primary.translog.append(entry)
                primary.doc_versions[doc_id] = 1
                self.idempotency[op_id] = WriteReceipt(
                    op_id=op_id, doc_id=doc_id, accepted=True, code=DecisionCode.OK,
                    at_ms=0, node_id=primary.node_id, shard_key=shard_key,
                    term=1, seq=seq, doc_version=1, token=entry.token,
                    state_version=1, duplicate=False)
                for replica in replicas:
                    clone = self._clone_entry(entry, replica.node_id)
                    replica.translog.append(clone)
                    replica.doc_versions[doc_id] = 1
        else:
            for seq in range(1, 6):
                doc_id = "metric-%d" % seq
                op_id = "METRIC-SEED-%d" % seq
                payload = {"metric": "cpu", "value": seq, "ts": seq}
                entry = TranslogEntry(
                    term=1, seq=seq, op_id=op_id, doc_id=doc_id,
                    payload_digest=canonical_digest(payload),
                    doc_version=1, state_version=1, node_id=primary.node_id,
                    payload=payload, acked=True, ack_at_ms=0)
                primary.translog.append(entry)
                primary.doc_versions[doc_id] = 1
                for replica in replicas:
                    replica.translog.append(self._clone_entry(entry, replica.node_id))
                    replica.doc_versions[doc_id] = 1

    @staticmethod
    def _clone_entry(entry: TranslogEntry, node_id: str) -> TranslogEntry:
        return TranslogEntry(
            term=entry.term, seq=entry.seq, op_id=entry.op_id,
            doc_id=entry.doc_id, payload_digest=entry.payload_digest,
            doc_version=entry.doc_version, state_version=entry.state_version,
            node_id=node_id, payload=dict(entry.payload), acked=entry.acked,
            ack_at_ms=entry.ack_at_ms, pipeline_tag=entry.pipeline_tag)

    # -- cluster state ----------------------------------------------------

    def publish_state(self, reason: str,
                      change_set: Optional[List[str]] = None,
                      at_ms: Optional[int] = None) -> ClusterStateSnapshot:
        at = self.now_ms if at_ms is None else at_ms
        snapshot = ClusterStateSnapshot(
            version=self.latest_version + 1,
            master_term=self.master_term,
            published_at_ms=at,
            reason=reason,
            routing=dict(self._routing),
            aliases=dict(self._aliases),
            mappings=dict(self._mappings),
            pipelines=dict(self._pipelines),
            change_set=list(change_set or [reason]),
        )
        snapshot.digest = canonical_digest({
            "v": snapshot.version, "mt": snapshot.master_term,
            "routing": {k: v.to_dict() for k, v in snapshot.routing.items()},
            "aliases": {k: v.to_dict() for k, v in snapshot.aliases.items()},
            "mappings": {k: v.to_dict() for k, v in snapshot.mappings.items()},
            "pipelines": {k: v.to_dict() for k, v in snapshot.pipelines.items()},
        })
        self.states[snapshot.version] = snapshot
        self.latest_version = snapshot.version
        self.record("STATE_PUBLISHED", "cluster-state", at_ms=at,
                    version=snapshot.version, master_term=snapshot.master_term,
                    change_set=snapshot.change_set, digest=snapshot.digest)
        return snapshot

    def state(self, version: Optional[int]) -> ClusterStateSnapshot:
        if version is None:
            return self.states[self.latest_version]
        snapshot = self.states.get(version)
        if snapshot is None:
            raise KeyError("cluster state version %d unavailable" % version)
        return snapshot

    def apply_state(self, node_id: str, snapshot: ClusterStateSnapshot,
                    at_ms: Optional[int] = None) -> bool:
        at = self.now_ms if at_ms is None else at_ms
        node = self.nodes.get(node_id)
        if node is None:
            return False
        if snapshot.version <= node.applied_state_version:
            self._reject("STATE_APPLY", node_id, DecisionCode.STALE_CLUSTER_STATE,
                          "node already applied state v%d (got v%d)"
                          % (node.applied_state_version, snapshot.version), at,
                          version=snapshot.version,
                          applied=node.applied_state_version)
            return False
        node.applied_state_version = snapshot.version
        node.master_term = max(node.master_term, snapshot.master_term)
        node.last_seen_ms = at
        self._reconcile_copies(node_id, snapshot, at)
        self.record("STATE_APPLIED", node_id, at_ms=at,
                    version=snapshot.version)
        return True

    def _reconcile_copies(self, node_id: str, snap: ClusterStateSnapshot,
                          at: int) -> None:
        for shard_key, entry in snap.routing.items():
            local = self.copies.get(shard_key, {}).get(node_id)
            is_primary = entry.primary_node == node_id
            replica_nodes = {r.node_id for r in entry.replicas}
            target = entry.relocation.target_node if entry.relocation else None
            if local is None:
                continue
            if node_id not in self.nodes or self.nodes[node_id].status == NodeStatus.FAILED:
                continue
            if is_primary:
                local.role = (ShardRole.RELOCATION_SOURCE
                              if entry.relocation and not entry.relocation.cancelled
                              and entry.relocation.source_node == node_id
                              else ShardRole.PRIMARY)
                local.state = ShardState.ACTIVE
                local.term = entry.primary_term
                local.fence_token = entry.fence_token
                local.applied_state_version = snap.version
                local.write_gate_open = True
                local.lease_deadline_ms = at + self.lease_ttl_ms
                if entry.primary_term > 1 and shard_key not in self.timeline:
                    self.timeline["promotion_at_%s" % shard_key] = at
            elif node_id in replica_nodes:
                if local.role in (ShardRole.PRIMARY, ShardRole.RELOCATION_SOURCE):
                    local.fenced_terms.append(local.term)
                    local.write_gate_open = False
                    local.role = ShardRole.REPLICA
                    local.state = (ShardState.ACTIVE if local.caught_up
                                   else ShardState.RECOVERING)
                    self.record("PRIMARY_DEMOTED", shard_key, actor=node_id,
                                at_ms=at, old_term=local.term,
                                new_term=entry.primary_term,
                                code=DecisionCode.PRIMARY_FENCED)
                elif local.role == ShardRole.RELOCATION_TARGET:
                    local.role = ShardRole.REPLICA
                    local.state = (ShardState.ACTIVE if local.caught_up
                                   else ShardState.RECOVERING)
                local.term = entry.primary_term
                local.fence_token = 0
                local.applied_state_version = snap.version
                local.write_gate_open = False
            elif target == node_id and entry.relocation and not entry.relocation.cancelled:
                local.role = ShardRole.RELOCATION_TARGET
                local.state = ShardState.COPYING
                local.applied_state_version = snap.version
                local.write_gate_open = False
            else:
                if local.role != ShardRole.IDLE:
                    local.role = ShardRole.IDLE
                    local.state = ShardState.FENCED
                    local.write_gate_open = False
                    if local.term:
                        local.fenced_terms.append(local.term)
                local.applied_state_version = snap.version

    # -- failure / election / recovery ------------------------------------

    def fail_node(self, node_id: str, at_ms: int) -> None:
        self.now_ms = at_ms
        node = self.nodes[node_id]
        node.status = NodeStatus.FAILED
        node.last_seen_ms = at_ms
        for shard_key, copies in self.copies.items():
            inst = copies.get(node_id)
            if inst is not None:
                inst.state = ShardState.DEAD
                inst.write_gate_open = False
        self.record("NODE_FAILED", node_id, at_ms=at_ms)

    def detect_failure(self, node_id: str, at_ms: int) -> None:
        self.now_ms = at_ms
        self.timeline["failure_detected_at"] = at_ms
        self.record("FAILURE_DETECTED", node_id, at_ms=at_ms)

    def elect_master(self, at_ms: int) -> str:
        self.now_ms = at_ms
        candidates = sorted(
            nid for nid, node in self.nodes.items()
            if node.master_eligible and node.status == NodeStatus.ALIVE
        )
        winner = candidates[0]
        self.master_node = winner
        self.master_term += 1
        self.nodes[winner].master_term = self.master_term
        self.timeline["elected_at"] = at_ms
        self.record("MASTER_ELECTED", winner, at_ms=at_ms,
                    master_term=self.master_term,
                    quorum=[n for n in candidates])
        return winner

    def renew_leases(self, at_ms: int) -> int:
        self.now_ms = at_ms
        renewed = 0
        latest = self.states[self.latest_version]
        for shard_key, entry in latest.routing.items():
            inst = self.copies.get(shard_key, {}).get(entry.primary_node)
            node = self.nodes.get(entry.primary_node)
            if (inst is not None and inst.write_gate_open
                    and node is not None and node.status == NodeStatus.ALIVE
                    and inst.term == entry.primary_term):
                inst.lease_deadline_ms = at_ms + self.lease_ttl_ms
                renewed += 1
        self.record("LEASE_RENEWED", "cluster", at_ms=at_ms, renewed=renewed)
        return renewed

    def recover_node(self, node_id: str, at_ms: int) -> None:
        self.now_ms = at_ms
        self.nodes[node_id].status = NodeStatus.RECOVERING
        self.record("NODE_RECOVERING", node_id, at_ms=at_ms)

    def rejoin_with_latest_state(self, node_id: str, at_ms: int) -> ClusterStateSnapshot:
        self.now_ms = at_ms
        snap = self.states[self.latest_version]
        self.nodes[node_id].status = NodeStatus.REJOINED
        self.apply_state(node_id, snap, at_ms=at_ms)
        self.nodes[node_id].status = NodeStatus.ALIVE
        self.timeline["rejoined_at_%s" % node_id] = at_ms
        self.record("NODE_REJOINED", node_id, at_ms=at_ms,
                    applied_version=snap.version)
        return snap

    # -- relocation / promotion / atomic bundle ---------------------------

    def start_relocation(self, shard_key: str, source_node: str,
                         target_node: str, task_id: str,
                         at_ms: int, copied_seq: int = 8) -> AllocationTask:
        self.now_ms = at_ms
        current = self.states[self.latest_version].routing[shard_key]
        relocation = RelocationBinding(
            task_id=task_id, source_node=source_node, target_node=target_node,
            phase="COPYING", copied_seq=copied_seq)
        entry = RoutingEntry(
            shard_key=shard_key, primary_node=current.primary_node,
            primary_term=current.primary_term, fence_token=current.fence_token,
            state_version=self.latest_version + 1,
            replicas=current.replicas, relocation=relocation)
        self._routing[shard_key] = entry
        snap = self.publish_state(
            "relocation-%s" % task_id,
            change_set=["relocation:%s:%s->%s" % (shard_key, source_node, target_node)],
            at_ms=at_ms)
        for node_id in self.nodes:
            if self.nodes[node_id].status != NodeStatus.FAILED:
                self.apply_state(node_id, snap, at_ms=at_ms)

        target = self.register_copy(shard_key, entry and shard_key.split("/")[0],
                                    0, target_node,
                                    role=ShardRole.RELOCATION_TARGET,
                                    state=ShardState.COPYING)
        source = self.copies[shard_key][source_node]
        for entry_log in source.translog.all_entries():
            if entry_log.seq <= copied_seq:
                target.translog.append(self._clone_entry(entry_log, target_node))
        task = AllocationTask(
            task_id=task_id, shard_key=shard_key, target_node=target_node,
            kind="relocation_target", state_version=snap.version,
            generation_term=current.primary_term, created_at_ms=at_ms,
            detail="copy translog prefix up to seq %d" % copied_seq)
        self.tasks[task_id] = task
        try:
            self.alloc_queue.push(task)
        except CapacityExceeded:
            self.metrics["writes_rejected"] += 1
            self._reject("ALLOCATION_ENQUEUE", task_id,
                          DecisionCode.ALLOCATION_QUEUE_FULL,
                          "allocation queue cap reached", at_ms)
        self.record("RELOCATION_STARTED", shard_key, actor=source_node,
                    at_ms=at_ms, target=target_node, task=task_id,
                    copied_seq=copied_seq, state_version=snap.version)
        return task

    def prepare_promotion(self, shard_key: str, candidate_node: str,
                          at_ms: int) -> Tuple[int, int, Dict[str, Any]]:
        """Sync barrier + fence allocation; returns (new_term, fence, barrier)."""
        self.now_ms = at_ms
        current = self.states[self.latest_version].routing[shard_key]
        candidate = self.copies[shard_key][candidate_node]
        acked_before = [r for op_id, r in self.acked_ops.items()
                        if r.shard_key == shard_key and r.at_ms <= at_ms]
        candidate_ops = {e.op_id for e in candidate.translog.committed_entries()}
        missing = [r.op_id for r in acked_before if r.op_id not in candidate_ops]
        barrier = {
            "candidate": candidate_node,
            "candidate_max_seq": candidate.translog.max_seq(),
            "acked_ops": len(acked_before),
            "missing_acked_ops": missing,
            "barrier_passed": not missing,
        }
        new_term = current.primary_term + 1
        fence = self._next_fence()
        if missing:
            self._reject("PROMOTION_BARRIER", shard_key,
                          DecisionCode.OP_ID_CONFLICT,
                          "candidate missing acknowledged ops: %s" % missing,
                          at_ms, **barrier)
            raise RuntimeError("promotion barrier failed: %s" % missing)
        self.record("PROMOTION_BARRIER_PASSED", shard_key,
                    actor=candidate_node, at_ms=at_ms, **barrier)
        self._pending_promotion: Dict[str, Tuple[str, int, int]] = getattr(
            self, "_pending_promotion", {})
        self._pending_promotion[shard_key] = (candidate_node, new_term, fence)
        return new_term, fence, barrier

    def publish_atomic_bundle(
        self,
        at_ms: int,
        promotions: Optional[Dict[str, str]] = None,
        mapping_changes: Optional[List[MappingSpec]] = None,
        pipeline_changes: Optional[List[PipelineSpec]] = None,
        alias_changes: Optional[List[AliasBinding]] = None,
        cancel_relocations: Optional[List[str]] = None,
        replica_assignments: Optional[Dict[str, List[ReplicaAssignment]]] = None,
        new_routing: Optional[Dict[str, RoutingEntry]] = None,
        reason: str = "atomic-failover-bundle",
    ) -> ClusterStateSnapshot:
        """Publish routing promotion + mapping + pipeline + alias atomically."""
        self.now_ms = at_ms
        change_set: List[str] = []
        if new_routing:
            self._routing.update(new_routing)
            change_set.extend("new-routing:%s" % key for key in sorted(new_routing))
        for spec in mapping_changes or []:
            self._mappings[spec.index] = spec
            change_set.append("mapping:%s:%s" % (spec.index, spec.version_tag))
        for spec in pipeline_changes or []:
            self._pipelines[spec.pipeline_id] = spec
            change_set.append("pipeline:%s:%s" % (spec.pipeline_id, spec.version_tag))
        for binding in alias_changes or []:
            self._aliases[binding.alias] = binding
            change_set.append("alias:%s:%s->%s" % (
                binding.alias, binding.generation_tag, binding.index))

        for shard_key, candidate_node in (promotions or {}).items():
            pending = self._pending_promotion.get(shard_key)
            if pending is None or pending[0] != candidate_node:
                raise RuntimeError("promotion not prepared for %s" % shard_key)
            _, new_term, fence = pending
            old = self._routing[shard_key]
            replicas = tuple(replica_assignments.get(shard_key, old.replicas)) \
                if replica_assignments is not None else old.replicas
            relocation = old.relocation
            if cancel_relocations and old.relocation and \
                    old.relocation.task_id in cancel_relocations:
                relocation = RelocationBinding(
                    task_id=old.relocation.task_id,
                    source_node=old.relocation.source_node,
                    target_node=old.relocation.target_node,
                    phase="CANCELLED", copied_seq=old.relocation.copied_seq,
                    cancelled=True)
                task = self.tasks.get(old.relocation.task_id)
                if task is not None:
                    task.status = AllocTaskState.CANCELLED
                self.metrics["allocations_cancelled"] += 1
                target_inst = self.copies[shard_key].get(old.relocation.target_node)
                if target_inst is not None:
                    target_inst.role = ShardRole.IDLE
                    target_inst.state = ShardState.FENCED
                    target_inst.write_gate_open = False
                change_set.append("relocation-cancel:%s" % old.relocation.task_id)
            self._routing[shard_key] = RoutingEntry(
                shard_key=shard_key, primary_node=candidate_node,
                primary_term=new_term, fence_token=fence,
                state_version=self.latest_version + 1,
                replicas=replicas, relocation=relocation)
            change_set.append("promotion:%s->%s:term%d"
                              % (shard_key, candidate_node, new_term))

        snap = self.publish_state(reason, change_set=change_set, at_ms=at_ms)
        self.timeline["atomic_bundle_at"] = at_ms
        return snap

    def add_recovered_replica(self, shard_key: str, node_id: str,
                              at_ms: int, caught_up: bool = True,
                              reason: str = "recovered-old-primary-rejoin") -> ClusterStateSnapshot:
        """Publish a new state version adding a reconciled copy as replica."""
        self.now_ms = at_ms
        entry = self._routing[shard_key]
        replicas = list(entry.replicas)
        if node_id not in {r.node_id for r in replicas}:
            replicas.append(ReplicaAssignment(node_id, True, caught_up))
        self._routing[shard_key] = RoutingEntry(
            shard_key=shard_key, primary_node=entry.primary_node,
            primary_term=entry.primary_term, fence_token=entry.fence_token,
            state_version=self.latest_version + 1,
            replicas=tuple(replicas), relocation=entry.relocation)
        snap = self.publish_state(reason,
                                   change_set=["rejoin-replica:%s:%s" % (shard_key, node_id)],
                                   at_ms=at_ms)
        self.apply_state(node_id, snap, at_ms=at_ms)
        inst = self.copies[shard_key].get(node_id)
        if inst is not None:
            inst.caught_up = caught_up
            if caught_up:
                inst.state = ShardState.ACTIVE
        return snap

    def deliver(self, node_id: str, snap: ClusterStateSnapshot,
               at_ms: int) -> bool:
        return self.apply_state(node_id, snap, at_ms=at_ms)

    def mark_cutover(self, shard_key: str, at_ms: int) -> int:
        self.now_ms = at_ms
        detected = self.timeline.get("failure_detected_at", at_ms)
        elapsed = at_ms - detected
        self.timeline["cutover_at_%s" % shard_key] = at_ms
        self.timeline["recovery_ms_%s" % shard_key] = elapsed
        self.metrics["recovery_ms"] = max(
            self.metrics.get("recovery_ms", 0), elapsed)
        self.record("PRIMARY_CUTOVER", shard_key, at_ms=at_ms,
                    recovery_ms=elapsed)
        return elapsed

    # -- allocation queue -------------------------------------------------

    def enqueue_task(self, task: AllocationTask) -> bool:
        self.tasks[task.task_id] = task
        try:
            self.alloc_queue.push(task)
            return True
        except CapacityExceeded:
            task.status = AllocTaskState.REJECTED
            self.record("ALLOCATION_ENQUEUE", task.task_id, allowed=False,
                        code=DecisionCode.ALLOCATION_QUEUE_FULL,
                        detail="pending allocation queue cap", at_ms=self.now_ms)
            return False

    def process_allocation_tasks(self, at_ms: int) -> List[AllocationTask]:
        self.now_ms = at_ms
        outcomes: List[AllocationTask] = []
        while len(self.alloc_queue) > 0:
            task = self.alloc_queue.popleft()
            outcomes.append(task)
            if task.status == AllocTaskState.CANCELLED:
                self.record("ALLOC_TASK_SKIPPED_CANCELLED", task.shard_key,
                            at_ms=at_ms, task_id=task.task_id)
                continue
            latest_entry = self.states[self.latest_version].routing.get(task.shard_key)
            stale = (
                latest_entry is None
                or task.state_version < self.latest_version
                or (task.kind == "relocation_target"
                    and latest_entry.relocation is not None
                    and latest_entry.relocation.cancelled
                    and latest_entry.relocation.task_id == task.task_id)
                or (task.target_node not in latest_entry.current_copies()
                    and task.state_version < self.latest_version)
            )
            if stale:
                task.status = AllocTaskState.CANCELLED
                self.metrics["allocations_cancelled"] += 1
                self._reject("ALLOCATION_RUN", task.task_id,
                              DecisionCode.STALE_ALLOCATION_TASK,
                              "task v%d superseded by state v%d"
                              % (task.state_version, self.latest_version),
                              at_ms, shard=task.shard_key,
                              target=task.target_node)
                continue
            node = self.nodes.get(task.target_node)
            if node is None or node.status == NodeStatus.FAILED:
                task.status = AllocTaskState.REJECTED
                self._reject("ALLOCATION_RUN", task.task_id,
                              DecisionCode.NODE_UNAVAILABLE,
                              "target node unavailable", at_ms)
                continue
            try:
                inst = self.copies.setdefault(task.shard_key, {}).get(task.target_node)
                if inst is None:
                    index = task.shard_key.rsplit("/", 1)[0]
                    shard_no = int(task.shard_key.rsplit("/", 1)[1])
                    inst = self.register_copy(
                        task.shard_key, index, shard_no, task.target_node,
                        role=ShardRole.REPLICA, state=ShardState.RECOVERING)
                if task.kind == "relocation_target":
                    inst.role = ShardRole.RELOCATION_TARGET
                    inst.state = ShardState.COPYING
                else:
                    inst.role = ShardRole.REPLICA
                    inst.state = (ShardState.ACTIVE if inst.caught_up
                                   else ShardState.RECOVERING)
                inst.applied_state_version = self.latest_version
                task.status = AllocTaskState.DONE
                self.metrics["allocations_done"] += 1
                self.record("ALLOCATION_DONE", task.shard_key,
                            at_ms=at_ms, task_id=task.task_id,
                            target=task.target_node, task_kind=task.kind)
            except CapacityExceeded as exc:
                task.status = AllocTaskState.REJECTED
                self.metrics["writes_rejected"] += 1
                self._reject("ALLOCATION_RUN", task.task_id,
                              DecisionCode.SHARD_CAPACITY_EXCEEDED,
                              str(exc), at_ms)
        return outcomes

    def attempt_stale_allocation(self, node_id: str, task: AllocationTask,
                                 at_ms: int) -> bool:
        """A stale node/old master tries to allocate from an old state."""
        self.now_ms = at_ms
        latest = self.states[self.latest_version]
        entry = latest.routing.get(task.shard_key)
        stale = (
            task.state_version < self.latest_version
            or (entry is not None and task.generation_term < entry.primary_term)
            or (entry is not None and entry.relocation is not None
                and entry.relocation.cancelled
                and entry.relocation.task_id == task.task_id)
        )
        if stale:
            task.status = AllocTaskState.CANCELLED
            self._reject("STALE_ALLOCATION_ATTEMPT", task.task_id,
                          DecisionCode.STALE_STATE_ALLOCATION,
                          "node %s acted on state v%d while latest is v%d"
                          % (node_id, task.state_version, self.latest_version),
                          at_ms, actor=node_id, shard=task.shard_key,
                          target=task.target_node)
            return False
        self.record("STALE_ALLOCATION_ATTEMPT", task.task_id, actor=node_id,
                    at_ms=at_ms, allowed=True)
        return True

    # -- replication / reconciliation -------------------------------------

    def sync_replica(self, shard_key: str, node_id: str,
                      at_ms: int) -> Dict[str, Any]:
        self.now_ms = at_ms
        latest = self.states[self.latest_version].routing[shard_key]
        primary = self.copies[shard_key][latest.primary_node]
        replica = self.copies[shard_key][node_id]
        primary_ops = {e.op_id: e for e in primary.translog.all_entries()}
        for entry in list(replica.translog.all_entries()):
            canonical = primary_ops.get(entry.op_id)
            if canonical is None or not entry.acked:
                replica.translog.quarantine_entry(entry)
        copied = 0
        for entry in primary.translog.all_entries():
            if replica.translog.find_op(entry.op_id) is None:
                replica.translog.append(self._clone_entry(entry, node_id))
                replica.doc_versions[entry.doc_id] = max(
                    replica.doc_versions.get(entry.doc_id, 0),
                    entry.doc_version)
                copied += 1
        replica.caught_up = True
        replica.state = ShardState.ACTIVE
        replica.role = ShardRole.REPLICA
        replica.term = latest.primary_term
        self.record("REPLICA_CAUGHT_UP", shard_key, actor=node_id, at_ms=at_ms,
                    copied=copied, max_seq=replica.translog.max_seq())
        return {"copied": copied, "max_seq": replica.translog.max_seq()}

    def reconcile_recovered_primary(self, shard_key: str, node_id: str,
                                   at_ms: int) -> ReconcileResult:
        """Merge a recovered old primary's durable log into the new lineage."""
        self.now_ms = at_ms
        latest = self.states[self.latest_version].routing[shard_key]
        new_primary = self.copies[shard_key][latest.primary_node]
        old = self.copies[shard_key][node_id]
        result = reconcile_logs(new_primary.translog, old.translog)
        if result.conflicts:
            self._reject("RECONCILE", shard_key, DecisionCode.OP_ID_CONFLICT,
                          "conflicting commits for same op_id", at_ms,
                          conflicts=result.conflicts)
            return result
        for entry in result.merged_from_old:
            if new_primary.translog.find_op(entry.op_id) is None:
                new_primary.translog.append(
                    self._clone_entry(entry, latest.primary_node))
        for entry in result.quarantined:
            if entry in old.translog.all_entries():
                old.translog.quarantine_entry(entry)
            self.quarantine_events.append({
                "at_ms": at_ms, "shard_key": shard_key, "node_id": node_id,
                "op_id": entry.op_id, "reason": "unacked_divergent_tail"})
        old.caught_up = True
        old.state = ShardState.ACTIVE
        old.role = ShardRole.REPLICA
        old.term = latest.primary_term
        self.record("OLD_PRIMARY_RECONCILED", shard_key, actor=node_id,
                    at_ms=at_ms, merged=len(result.merged_from_old),
                    quarantined=len(result.quarantined))
        return result

    def inject_unacked_tail(self, shard_key: str, node_id: str, op_id: str,
                            doc_id: str, payload: Dict[str, Any],
                            at_ms: int) -> TranslogEntry:
        self.now_ms = at_ms
        inst = self.copies[shard_key][node_id]
        entry = TranslogEntry(
            term=inst.term, seq=inst.translog.max_seq() + 1, op_id=op_id,
            doc_id=doc_id, payload_digest=canonical_digest(payload),
            doc_version=inst.doc_versions.get(doc_id, 0) + 1,
            state_version=inst.applied_state_version or self.latest_version,
            node_id=node_id, payload=payload, acked=False)
        inst.translog.append(entry)
        self.record("UNACKED_TAIL_INJECTED", shard_key, actor=node_id,
                    at_ms=at_ms, op_id=op_id, seq=entry.seq)
        return entry

    # -- write path --------------------------------------------------------

    def _resolve_snapshot(self, client_version: Optional[int],
                          at_ms: int) -> ClusterStateSnapshot:
        if client_version is None:
            return self.states[self.latest_version]
        snap = self.states.get(client_version)
        if snap is None:
            raise KeyError("pinned state v%s pruned" % client_version)
        return snap

    def _route_for_request(self, req: WriteRequest | SearchRequest,
                           snap: ClusterStateSnapshot) -> Tuple[str, str, RoutingEntry]:
        alias = req.alias
        index = alias
        if alias in snap.aliases:
            index = snap.aliases[alias].index
        shard_key = req.shard_key or "%s/0" % index
        entry = snap.routing.get(shard_key)
        if entry is None:
            raise KeyError("no routing for %s in state v%d"
                           % (shard_key, snap.version))
        return index, shard_key, entry

    def client_write(self, req: WriteRequest) -> WriteReceipt:
        at = req.sent_at_ms
        self.now_ms = at
        try:
            snap = self._resolve_snapshot(req.client_state_version, at)
            index, shard_key, entry = self._route_for_request(req, snap)
        except KeyError as exc:
            self.metrics["writes_rejected"] += 1
            return WriteReceipt(op_id=req.op_id, doc_id=req.doc_id,
                                accepted=False,
                                code=DecisionCode.STALE_CLUSTER_STATE,
                                at_ms=at, detail=str(exc))
        target = req.target_node or entry.primary_node
        claimed_term = req.claimed_term if req.claimed_term is not None else entry.primary_term
        claimed_fence = req.claimed_fence if req.claimed_fence is not None else entry.fence_token
        return self.submit_write(target, req, snap, index, shard_key,
                                 claimed_term, claimed_fence, at)

    def submit_write(self, node_id: str, req: WriteRequest,
                     snap: ClusterStateSnapshot, index: str, shard_key: str,
                     claimed_term: int, claimed_fence: int,
                     at_ms: int) -> WriteReceipt:
        binding = snap.binding_triple(req.alias)
        base_receipt = dict(op_id=req.op_id, doc_id=req.doc_id, at_ms=at_ms,
                            node_id=node_id, shard_key=shard_key,
                            state_version=snap.version, binding_triple=binding)
        self.record("WRITE_ATTEMPT", shard_key, actor=node_id, at_ms=at_ms,
                    op_id=req.op_id, doc_id=req.doc_id, attempt=req.attempt,
                    pinned_state=snap.version, claimed_term=claimed_term,
                    claimed_fence=claimed_fence, target=node_id)

        node = self.nodes.get(node_id)
        inst = self.copies.get(shard_key, {}).get(node_id)
        if node is None or node.status == NodeStatus.FAILED:
            self.metrics["writes_rejected"] += 1
            self._reject("WRITE_ATTEMPT", shard_key, DecisionCode.NODE_UNAVAILABLE,
                          "node %s is down" % node_id, at_ms, op_id=req.op_id)
            return WriteReceipt(**base_receipt, accepted=False,
                                code=DecisionCode.NODE_UNAVAILABLE,
                                detail="node unavailable")
        if inst is None:
            self.metrics["writes_rejected"] += 1
            self._reject("WRITE_ATTEMPT", shard_key,
                          DecisionCode.WRITE_GATE_CLOSED,
                          "node %s has no local copy of %s" % (node_id, shard_key),
                          at_ms, op_id=req.op_id)
            return WriteReceipt(**base_receipt, accepted=False,
                                code=DecisionCode.WRITE_GATE_CLOSED,
                                detail="no local shard copy")

        if inst.role not in (ShardRole.PRIMARY, ShardRole.RELOCATION_SOURCE) \
                or not inst.write_gate_open or inst.state != ShardState.ACTIVE:
            code = (DecisionCode.RELOCATION_TARGET_FENCED
                    if inst.role == ShardRole.RELOCATION_TARGET
                    else DecisionCode.PRIMARY_FENCED)
            self.metrics["writes_rejected"] += 1
            self._reject("WRITE_ATTEMPT", shard_key, code,
                          "node %s copy role=%s state=%s gate=%s"
                          % (node_id, inst.role, inst.state,
                             inst.write_gate_open), at_ms, op_id=req.op_id,
                          local_term=inst.term, local_fence=inst.fence_token)
            return WriteReceipt(**base_receipt, accepted=False, code=code,
                                term=inst.term, detail="write gate closed")

        if claimed_term != inst.term or claimed_fence != inst.fence_token:
            self.metrics["writes_rejected"] += 1
            self._reject("WRITE_ATTEMPT", shard_key,
                          DecisionCode.STALE_PRIMARY_TERM,
                          "request lease t%s/f%s != installed t%s/f%s"
                          % (claimed_term, claimed_fence, inst.term,
                             inst.fence_token), at_ms, op_id=req.op_id)
            return WriteReceipt(**base_receipt, accepted=False,
                                code=DecisionCode.STALE_PRIMARY_TERM,
                                term=inst.term,
                                detail="stale primary term/fence")

        if at_ms > inst.lease_deadline_ms:
            self.metrics["writes_rejected"] += 1
            inst.write_gate_open = False
            self._reject("WRITE_ATTEMPT", shard_key, DecisionCode.LEASE_EXPIRED,
                          "lease expired at %d (deadline %d)"
                          % (at_ms, inst.lease_deadline_ms), at_ms,
                          op_id=req.op_id)
            return WriteReceipt(**base_receipt, accepted=False,
                                code=DecisionCode.LEASE_EXPIRED,
                                term=inst.term)

        existing = inst.translog.find_op(req.op_id)
        if existing is not None:
            self.metrics["writes_idempotent"] += 1
            receipt = WriteReceipt(
                **base_receipt, accepted=True,
                code=DecisionCode.DUPLICATE_LOCAL, duplicate=True,
                term=existing.term, seq=existing.seq,
                doc_version=existing.doc_version, token=existing.token,
                detail="local op_id replay returned original receipt")
            self.record("WRITE_IDEMPOTENT_LOCAL", shard_key, actor=node_id,
                        at_ms=at_ms, op_id=req.op_id, token=existing.token)
            return receipt

        cluster_receipt = self.idempotency.get(req.op_id)
        if cluster_receipt is not None:
            self.metrics["writes_idempotent"] += 1
            cluster_receipt.duplicate = True
            cluster_receipt.code = DecisionCode.IDEMPOTENT_REPLAY
            cluster_receipt.at_ms = at_ms
            self.record("WRITE_IDEMPOTENT_CLUSTER", shard_key, actor=node_id,
                        at_ms=at_ms, op_id=req.op_id,
                        token=cluster_receipt.token)
            return cluster_receipt

        pipeline = snap.pipelines.get(PIPELINE_ID)
        processed = dict(req.payload)
        pipeline_tag = ""
        if pipeline is not None:
            pipeline_tag = pipeline.version_tag
            processed["_pipeline_tag"] = pipeline_tag
            if pipeline.version >= 2:
                processed["_enriched_by"] = "orders-enrich-v2"

        doc_version = inst.doc_versions.get(req.doc_id, 0) + 1
        seq = inst.translog.max_seq() + 1
        entry = TranslogEntry(
            term=inst.term, seq=seq, op_id=req.op_id, doc_id=req.doc_id,
            payload_digest=req.payload_digest, doc_version=doc_version,
            state_version=snap.version, node_id=node_id, payload=processed,
            acked=True, ack_at_ms=at_ms, pipeline_tag=pipeline_tag)
        try:
            inst.translog.append(entry)
        except CapacityExceeded as exc:
            self.metrics["writes_rejected"] += 1
            self._reject("WRITE_COMMIT", shard_key,
                          DecisionCode.TRANSLOG_CAPACITY, str(exc), at_ms,
                          op_id=req.op_id)
            return WriteReceipt(**base_receipt, accepted=False,
                                code=DecisionCode.TRANSLOG_CAPACITY,
                                detail=str(exc))
        inst.doc_versions[req.doc_id] = doc_version

        routing_entry = snap.routing[shard_key]
        for replica_assignment in routing_entry.replicas:
            replica = self.copies[shard_key].get(replica_assignment.node_id)
            rnode = self.nodes.get(replica_assignment.node_id)
            if replica is None or rnode is None or rnode.status == NodeStatus.FAILED:
                continue
            clone = self._clone_entry(entry, replica_assignment.node_id)
            try:
                replica.translog.append(clone)
                replica.doc_versions[req.doc_id] = max(
                    replica.doc_versions.get(req.doc_id, 0), doc_version)
            except CapacityExceeded:
                pass

        receipt = WriteReceipt(
            **base_receipt, accepted=True, code=DecisionCode.OK,
            term=entry.term, seq=entry.seq, doc_version=doc_version,
            token=entry.token, duplicate=False,
            detail="committed term %d seq %d" % (entry.term, entry.seq))
        self.idempotency[req.op_id] = receipt
        self.acked_ops[req.op_id] = receipt
        self.metrics["writes_ok"] += 1
        self.record("WRITE_COMMITTED", shard_key, actor=node_id, at_ms=at_ms,
                    op_id=req.op_id, doc_id=req.doc_id, token=entry.token,
                    seq=seq, term=entry.term, doc_version=doc_version,
                    binding=list(binding))
        return receipt

    # -- refresh path ------------------------------------------------------

    def refresh_shard(self, node_id: str, shard_key: str,
                      at_ms: int) -> Dict[str, Any]:
        self.now_ms = at_ms
        latest = self.states[self.latest_version].routing.get(shard_key)
        inst = self.copies.get(shard_key, {}).get(node_id)
        self.record("REFRESH_ATTEMPT", shard_key, actor=node_id, at_ms=at_ms)
        if (latest is None or inst is None
                or latest.primary_node != node_id
                or inst.role not in (ShardRole.PRIMARY, ShardRole.RELOCATION_SOURCE)
                or not inst.write_gate_open or inst.term != latest.primary_term
                or self.nodes[node_id].status != NodeStatus.ALIVE):
            self.metrics["refreshes_rejected"] += 1
            code = (DecisionCode.RELOCATION_TARGET_FENCED
                    if inst is not None and inst.role == ShardRole.RELOCATION_TARGET
                    else DecisionCode.STALE_REFRESH_FENCED)
            self._reject("REFRESH_ATTEMPT", shard_key, code,
                          "refresh by non-current primary %s" % node_id, at_ms,
                          local_role=inst.role if inst else None,
                          local_term=inst.term if inst else None,
                          current_primary=latest.primary_node if latest else None,
                          current_term=latest.primary_term if latest else None)
            return {"allowed": False, "code": code}
        inst.refresh_count += 1
        inst.last_refresh_ms = at_ms
        self.metrics["refreshes_ok"] += 1
        self.record("REFRESH_OK", shard_key, actor=node_id, at_ms=at_ms,
                    count=inst.refresh_count, term=inst.term)
        return {"allowed": True, "code": DecisionCode.OK,
                "refresh_count": inst.refresh_count}

    # -- search path -------------------------------------------------------

    def search(self, req: SearchRequest) -> SearchResult:
        at = req.sent_at_ms
        self.now_ms = at
        query_key = req.key()
        try:
            snap = self._resolve_snapshot(req.client_state_version, at)
            index, shard_key, entry = self._route_for_request(req, snap)
        except KeyError as exc:
            self.metrics["searches_rejected"] += 1
            return SearchResult(query_id=req.query_id, query_key=query_key,
                                served=False, code=DecisionCode.STALE_CLUSTER_STATE,
                                at_ms=at, detail=str(exc))
        binding = snap.binding_triple(req.alias)
        target = req.target_node or entry.primary_node
        lease_key = req.query_id
        try:
            self.inflight[lease_key] = {"at": at, "query": query_key,
                                        "node": target}
        except CapacityExceeded:
            self.metrics["searches_rejected"] += 1
            self._reject("SEARCH_ATTEMPT", query_key,
                          DecisionCode.SEARCH_BUDGET_EXCEEDED,
                          "in-flight search cap %d"
                          % self.limits.max_inflight_search_requests, at,
                          actor=target)
            return SearchResult(query_id=req.query_id, query_key=query_key,
                                served=False,
                                code=DecisionCode.SEARCH_BUDGET_EXCEEDED,
                                at_ms=at, binding_triple=binding,
                                detail="search memory budget exhausted")
        try:
            return self._serve_search(req, snap, shard_key, target, binding, at)
        finally:
            self.inflight.pop(lease_key, None)

    def _serve_search(self, req: SearchRequest, snap: ClusterStateSnapshot,
                      shard_key: str, target: str,
                      binding: Tuple[int, str, str], at: int) -> SearchResult:
        latest_entry = self.states[self.latest_version].routing[shard_key]
        node = self.nodes.get(target)
        inst = self.copies.get(shard_key, {}).get(target)
        self.record("SEARCH_ATTEMPT", shard_key, actor=target, at_ms=at,
                    query=req.query_id, query_key=req.key(),
                    pinned=snap.version)
        if node is None or node.status == NodeStatus.FAILED or inst is None:
            self.metrics["searches_rejected"] += 1
            self._reject("SEARCH_ATTEMPT", req.key(),
                          DecisionCode.NODE_UNAVAILABLE,
                          "search target %s unavailable" % target, at)
            return SearchResult(query_id=req.query_id, query_key=req.key(),
                                served=False, code=DecisionCode.NODE_UNAVAILABLE,
                                at_ms=at, served_by_node=target,
                                shard_key=shard_key, state_version=snap.version,
                                binding_triple=binding)

        is_current_primary = (latest_entry.primary_node == target
                              and inst.role in (ShardRole.PRIMARY,
                                                ShardRole.RELOCATION_SOURCE)
                              and inst.write_gate_open
                              and inst.term == latest_entry.primary_term)
        is_caught_replica = (
            target in {r.node_id for r in latest_entry.replicas}
            and inst.role == ShardRole.REPLICA and inst.state == ShardState.ACTIVE
            and inst.caught_up)
        if inst.role == ShardRole.RELOCATION_TARGET or inst.state == ShardState.FENCED:
            code = DecisionCode.RELOCATION_TARGET_FENCED
        elif is_current_primary or is_caught_replica:
            code = DecisionCode.OK
        elif target in {r.node_id for r in latest_entry.replicas}:
            code = DecisionCode.REPLICA_NOT_CAUGHT_UP
        else:
            code = DecisionCode.STALE_SEARCH_TARGET

        if code != DecisionCode.OK:
            self.metrics["searches_rejected"] += 1
            self._reject("SEARCH_ATTEMPT", req.key(), code,
                          "target %s not a servable current copy "
                          "(role=%s state=%s caught=%s)"
                          % (target, inst.role, inst.state, inst.caught_up), at,
                          actor=target)
            return SearchResult(query_id=req.query_id, query_key=req.key(),
                                served=False, code=code, at_ms=at,
                                served_by_node=target, shard_key=shard_key,
                                term=inst.term, state_version=snap.version,
                                binding_triple=binding, generation_valid=False)

        view = inst.translog.view
        hits: List[SearchHit] = []
        for doc_id, doc in sorted(view.items()):
            if req.doc_id is not None and doc_id != req.doc_id:
                continue
            if req.query is not None:
                match = all(
                    str(doc["payload"].get(k)) == str(v)
                    for k, v in req.query.items())
                if not match:
                    continue
            hits.append(SearchHit(
                doc_id=doc_id, op_id=doc["op_id"],
                payload_digest=doc["payload_digest"],
                payload=doc["payload"], doc_version=doc["doc_version"],
                term=doc["term"], seq=doc["seq"], token=doc["token"],
                node_id=target, state_version=snap.version,
                binding_triple=binding))
            if len(hits) >= req.max_hits:
                break
        result_bytes = sum(len(h.to_dict().get("payload_digest", "")) for h in hits)
        if result_bytes > req.max_result_bytes:
            self.metrics["searches_rejected"] += 1
            self._reject("SEARCH_ATTEMPT", req.key(),
                          DecisionCode.SEARCH_BUDGET_EXCEEDED,
                          "result exceeds byte cap", at, actor=target)
            return SearchResult(query_id=req.query_id, query_key=req.key(),
                                served=False,
                                code=DecisionCode.SEARCH_BUDGET_EXCEEDED,
                                at_ms=at, served_by_node=target,
                                binding_triple=binding)
        self.metrics["searches_ok"] += 1
        result = SearchResult(
            query_id=req.query_id, query_key=req.key(), served=True,
            code=DecisionCode.OK, at_ms=at, served_by_node=target,
            shard_key=shard_key, term=inst.term, state_version=snap.version,
            binding_triple=binding, hits=hits)
        self.record("SEARCH_SERVED", req.key(), actor=target, at_ms=at,
                    hits=len(hits), tokens=result.tokens,
                    binding=list(binding))
        return result

    # -- evidence / accounting --------------------------------------------

    def resource_usage(self) -> Dict[str, Any]:
        translog_usage = []
        total_tl_bytes = 0
        total_tl_entries = 0
        for copies in self.copies.values():
            for inst in copies.values():
                usage = inst.translog.usage()
                translog_usage.append(usage)
                total_tl_bytes += usage["total_bytes"]
                total_tl_entries += usage["total_entries"]
        return {
            "shards": {
                "copy_count": self._copy_count,
                "max_shard_copies": self.limits.max_shard_copies,
                "per_node": {nid: n.shard_count for nid, n in self.nodes.items()},
                "max_shards_per_node": self.limits.max_shards_per_node,
            },
            "translog": {
                "total_bytes": total_tl_bytes,
                "max_total_bytes": self.limits.max_translog_total_bytes,
                "total_entries": total_tl_entries,
                "per_shard": translog_usage,
            },
            "allocation_tasks": self.alloc_queue.usage(),
            "search_requests": self.inflight.usage(),
            "cluster_state": self.states.usage(),
            "idempotency": self.idempotency.usage(),
        }

    def evidence(self) -> Dict[str, Any]:
        return {
            "mode": "hardened",
            "master_node": self.master_node,
            "master_term": self.master_term,
            "nodes": {nid: n.to_dict() for nid, n in self.nodes.items()},
            "copies": [
                {
                    "shard_key": key,
                    "node_id": inst.node_id,
                    "role": inst.role,
                    "state": inst.state,
                    "term": inst.term,
                    "fence_token": inst.fence_token,
                    "write_gate_open": inst.write_gate_open,
                    "caught_up": inst.caught_up,
                    "applied_state_version": inst.applied_state_version,
                    "refresh_count": inst.refresh_count,
                    "fenced_terms": list(inst.fenced_terms),
                    "doc_versions": dict(inst.doc_versions),
                    "log": [e.to_dict() for e in inst.translog.all_entries()],
                    "quarantined": [e.to_dict() for e in inst.translog.quarantined],
                }
                for key, copies in sorted(self.copies.items())
                for inst in copies.values()
            ],
            "states": [s.to_dict() for s in self.states.values()],
            "tasks": {tid: t.to_dict() for tid, t in self.tasks.items()},
            "idempotency": {op: r.to_dict() for op, r in self.idempotency.items()},
            "metrics": self.metrics,
            "resource_usage": self.resource_usage(),
            "quarantine_events": self.quarantine_events,
            "timeline": dict(self.timeline),
        }
