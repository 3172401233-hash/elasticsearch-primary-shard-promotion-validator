"""Naive pre-fix cluster engine used as the failure-reproduction control.

This engine deliberately models the unsafe behaviour described in the brief:
no term/fence write gate, no promotion sync barrier, no atomic state binding
and node-local cluster state that keeps serving after a newer generation has
been elected.  The independent validator must detect every headline hazard in
a campaign driven through this engine.  It is a control plane, not the
recommended implementation.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

from .bounded import BoundedMap, ResourceLimits
from .model import (
    AliasBinding, AllocationTask, ClusterStateSnapshot, DecisionCode,
    MappingSpec, NodeRecord, NodeStatus, PipelineSpec, ReplicaAssignment,
    RelocationBinding, RoutingEntry, SearchRequest, SearchResult, SearchHit,
    ShardRole, ShardState, TranslogEntry, WriteReceipt, WriteRequest,
    canonical_digest,
)
from .translog import Translog

from .engine import (
    ORDERS_ALIAS, ORDERS_INDEX, ORDERS_INDEX_V2, METRICS_INDEX, PIPELINE_ID,
    ShardInstance,
)


@dataclass
class NodeLocalState:
    state_version: int = 0
    mapping_versions: Dict[str, int] = field(default_factory=dict)
    pipeline_versions: Dict[str, int] = field(default_factory=dict)
    alias_generations: Dict[str, int] = field(default_factory=dict)

    def binding_tags(self, alias: str, index: str) -> Dict[str, Any]:
        return {
            "state_version": self.state_version,
            "mapping_tag": "map-v%d" % self.mapping_versions.get(index, 1),
            "pipeline_tag": "pipe-v%d" % self.pipeline_versions.get(PIPELINE_ID, 1),
            "alias_generation": self.alias_generations.get(alias, 1),
        }


class LegacyPromotionEngine:
    """Same scenario vocabulary as :class:`FencedPromotionEngine`, unsafe."""

    mode = "legacy"

    def __init__(self, limits: Optional[ResourceLimits] = None,
                 seed: int = 7) -> None:
        self.limits = limits or ResourceLimits()
        self.seed = seed
        self.now_ms = 0
        self.trace: List[Dict[str, Any]] = []
        self._ord = 0
        self.nodes: Dict[str, NodeRecord] = {}
        self.copies: Dict[str, Dict[str, ShardInstance]] = {}
        self.states: Dict[int, ClusterStateSnapshot] = {}
        self.latest_version = 0
        self._routing: Dict[str, RoutingEntry] = {}
        self._aliases: Dict[str, AliasBinding] = {}
        self._mappings: Dict[str, MappingSpec] = {}
        self._pipelines: Dict[str, PipelineSpec] = {}
        self.local: Dict[str, NodeLocalState] = {}
        self.master_node: Optional[str] = "node-a"
        self.master_term = 1
        self.timeline: Dict[str, int] = {}
        self.metrics: Dict[str, Any] = {
            "writes_ok": 0, "writes_rejected": 0, "searches_ok": 0,
            "searches_rejected": 0, "refreshes_ok": 0, "refreshes_rejected": 0,
            "rejections": {},
        }
        self.tasks: Dict[str, AllocationTask] = {}
        self.acked_ops: Dict[str, WriteReceipt] = {}

    def record(self, kind: str, subject: str = "", allowed: bool = True,
               code: str = DecisionCode.OK, detail: str = "",
               at_ms: Optional[int] = None, **data: Any) -> Dict[str, Any]:
        event = {"ord": self._ord,
                 "at": self.now_ms if at_ms is None else at_ms,
                 "kind": kind, "actor": data.pop("actor", ""),
                 "subject": subject, "allowed": allowed, "code": code,
                 "detail": detail, "data": data}
        self._ord += 1
        self.trace.append(event)
        return event

    def _new_translog(self, shard_key: str, node_id: str) -> Translog:
        return Translog(shard_key, node_id,
                        max_total_entries=self.limits.max_translog_entries_per_shard * 2,
                        max_total_bytes=self.limits.max_translog_total_bytes)

    def _instance(self, shard_key: str, index: str, node_id: str,
                  role: str = ShardRole.REPLICA) -> ShardInstance:
        inst = ShardInstance(shard_key=shard_key, index=index, shard_no=0,
                             node_id=node_id, translog=self._new_translog(shard_key, node_id),
                             role=role, state=ShardState.ACTIVE)
        self.copies.setdefault(shard_key, {})[node_id] = inst
        return inst

    def bootstrap(self, at_ms: int = 0) -> ClusterStateSnapshot:
        self.now_ms = at_ms
        for nid, master in (("node-a", True), ("node-b", True),
                            ("node-c", True), ("node-d", False)):
            self.nodes[nid] = NodeRecord(node_id=nid, master_eligible=master)
            self.local[nid] = NodeLocalState(state_version=1)
            self.local[nid].mapping_versions[ORDERS_INDEX] = 1
            self.local[nid].mapping_versions[METRICS_INDEX] = 1
            self.local[nid].pipeline_versions[PIPELINE_ID] = 1
            self.local[nid].alias_generations[ORDERS_ALIAS] = 1
        orders_key = "%s/0" % ORDERS_INDEX
        metrics_key = "%s/0" % METRICS_INDEX
        p0 = self._instance(orders_key, ORDERS_INDEX, "node-a", ShardRole.PRIMARY)
        r1 = self._instance(orders_key, ORDERS_INDEX, "node-b")
        r2 = self._instance(orders_key, ORDERS_INDEX, "node-c")
        m0 = self._instance(metrics_key, METRICS_INDEX, "node-c", ShardRole.PRIMARY)
        mr1 = self._instance(metrics_key, METRICS_INDEX, "node-b")
        mr2 = self._instance(metrics_key, METRICS_INDEX, "node-d")
        self._mappings[ORDERS_INDEX] = MappingSpec(ORDERS_INDEX, 1, ("title", "status"))
        self._mappings[METRICS_INDEX] = MappingSpec(METRICS_INDEX, 1, ("metric", "value"))
        self._pipelines[PIPELINE_ID] = PipelineSpec(PIPELINE_ID, 1, ("lowercase",))
        self._aliases[ORDERS_ALIAS] = AliasBinding(ORDERS_ALIAS, ORDERS_INDEX, 1, 1)
        self._routing[orders_key] = RoutingEntry(
            orders_key, "node-a", 1, 1001, 1,
            replicas=(ReplicaAssignment("node-b"), ReplicaAssignment("node-c")))
        self._routing[metrics_key] = RoutingEntry(
            metrics_key, "node-c", 1, 2001, 1,
            replicas=(ReplicaAssignment("node-b"), ReplicaAssignment("node-d")))
        self._seed(p0, (r1, r2), orders_key)
        self._seed_metrics(m0, (mr1, mr2), metrics_key)
        snap = self._publish("bootstrap-legacy", ["bootstrap"], at_ms)
        for nid in self.nodes:
            self.nodes[nid].applied_state_version = 1
        self.record("CLUSTER_BOOTSTRAP", "cluster", at_ms=at_ms, mode="legacy")
        return snap

    def _seed(self, primary: ShardInstance, replicas: Tuple[ShardInstance, ...],
              shard_key: str) -> None:
        for seq in range(1, 11):
            doc_id = "doc-%d" % seq
            op_id = "EXT-SEED-%03d" % seq
            payload = {"title": "order %d" % seq, "status": "new"}
            if seq == 10:
                doc_id = "doc-43"
                op_id = "EXT-SEED-43"
                payload = {"title": "order-43", "status": "created"}
            entry = TranslogEntry(1, seq, op_id, doc_id,
                                  canonical_digest(payload), 1, 1,
                                  primary.node_id, payload=payload,
                                  acked=True, ack_at_ms=0, pipeline_tag="pipe-v1")
            primary.translog.append(entry)
            primary.doc_versions[doc_id] = 1
            for rep in replicas:
                rep.translog.append(self._clone(entry, rep.node_id))
                rep.doc_versions[doc_id] = 1

    def _seed_metrics(self, primary: ShardInstance,
                      replicas: Tuple[ShardInstance, ...], key: str) -> None:
        for seq in range(1, 6):
            entry = TranslogEntry(1, seq, "METRIC-SEED-%d" % seq, "metric-%d" % seq,
                                  canonical_digest({"v": seq}), 1, 1,
                                  primary.node_id, payload={"value": seq}, acked=True)
            primary.translog.append(entry)
            for rep in replicas:
                rep.translog.append(self._clone(entry, rep.node_id))

    @staticmethod
    def _clone(entry: TranslogEntry, node_id: str) -> TranslogEntry:
        return TranslogEntry(entry.term, entry.seq, entry.op_id, entry.doc_id,
                             entry.payload_digest, entry.doc_version,
                             entry.state_version, node_id, dict(entry.payload),
                             entry.acked, entry.ack_at_ms, entry.pipeline_tag)

    def _publish(self, reason: str, change_set: List[str],
                 at_ms: int) -> ClusterStateSnapshot:
        snap = ClusterStateSnapshot(
            version=self.latest_version + 1, master_term=self.master_term,
            published_at_ms=at_ms, reason=reason, routing=dict(self._routing),
            aliases=dict(self._aliases), mappings=dict(self._mappings),
            pipelines=dict(self._pipelines), change_set=list(change_set))
        self.latest_version = snap.version
        self.states[snap.version] = snap
        self.record("STATE_PUBLISHED", "cluster-state", at_ms=at_ms,
                    version=snap.version, change_set=change_set)
        return snap

    # -- legacy control-plane steps ---------------------------------------

    def start_relocation(self, shard_key: str, source: str, target: str,
                         task_id: str, at_ms: int, copied_seq: int = 8) -> AllocationTask:
        self.now_ms = at_ms
        cur = self._routing[shard_key]
        rel = RelocationBinding(task_id, source, target, "COPYING", copied_seq)
        self._routing[shard_key] = RoutingEntry(
            shard_key, cur.primary_node, cur.primary_term, cur.fence_token,
            self.latest_version + 1, cur.replicas, rel)
        snap = self._publish("legacy-relocation",
                             ["relocation:%s:%s->%s" % (shard_key, source, target)], at_ms)
        for nid in self.nodes:
            self.local[nid].state_version = snap.version
            self.nodes[nid].applied_state_version = snap.version
        tgt = self._instance(shard_key and shard_key, ORDERS_INDEX, target,
                             ShardRole.RELOCATION_TARGET)
        src_inst = self.copies[shard_key][source]
        for e in src_inst.translog.all_entries():
            if e.seq <= copied_seq:
                tgt.translog.append(self._clone(e, target))
        task = AllocationTask(task_id, shard_key, target, "relocation_target",
                              snap.version, cur.primary_term, at_ms)
        self.tasks[task_id] = task
        self.record("RELOCATION_STARTED", shard_key, actor=source, at_ms=at_ms,
                    target=target, state_version=snap.version)
        return task

    def update_mapping(self, index: str, version: int, fields: Tuple[str, ...],
                       at_ms: int) -> ClusterStateSnapshot:
        self.now_ms = at_ms
        self._mappings[index] = MappingSpec(index, version, fields)
        return self._publish("legacy-mapping-update",
                             ["mapping:%s:map-v%d" % (index, version)], at_ms)

    def update_pipeline(self, pipeline_id: str, version: int,
                        processors: Tuple[str, ...], at_ms: int) -> ClusterStateSnapshot:
        self.now_ms = at_ms
        self._pipelines[pipeline_id] = PipelineSpec(pipeline_id, version, processors)
        return self._publish("legacy-pipeline-update",
                             ["pipeline:%s:pipe-v%d" % (pipeline_id, version)], at_ms)

    def rollover_alias(self, alias: str, new_index: str, generation: int,
                       at_ms: int) -> ClusterStateSnapshot:
        self.now_ms = at_ms
        self._mappings.setdefault(new_index, MappingSpec(
            new_index, self._mappings[ORDERS_INDEX].version,
            self._mappings[ORDERS_INDEX].fields + ("category",)))
        self._aliases[alias] = AliasBinding(alias, new_index, generation,
                                            self.latest_version + 1)
        return self._publish("legacy-alias-rollover",
                             ["alias:%s:alias-gen-%d->%s" % (alias, generation, new_index)],
                             at_ms)

    def deliver_local(self, node_id: str, snap: ClusterStateSnapshot,
                      at_ms: int, *, mapping_index: Optional[str] = None,
                      mapping_version: Optional[int] = None,
                      pipeline_id: Optional[str] = None,
                      pipeline_version: Optional[int] = None,
                      alias: Optional[str] = None,
                      alias_generation: Optional[int] = None) -> None:
        """Deliver control updates to one node's LOCAL tables independently."""
        self.now_ms = at_ms
        local = self.local[node_id]
        local.state_version = snap.version
        self.nodes[node_id].applied_state_version = snap.version
        if mapping_index is not None and mapping_version is not None:
            local.mapping_versions[mapping_index] = mapping_version
        if pipeline_id is not None and pipeline_version is not None:
            local.pipeline_versions[pipeline_id] = pipeline_version
        if alias is not None and alias_generation is not None:
            local.alias_generations[alias] = alias_generation
        self.record("LOCAL_CONTROL_DELIVERED", node_id, at_ms=at_ms,
                    state_version=snap.version,
                    mapping=mapping_version, pipeline=pipeline_version,
                    alias_gen=alias_generation)

    def fail_node(self, node_id: str, at_ms: int) -> None:
        self.now_ms = at_ms
        self.nodes[node_id].status = NodeStatus.FAILED
        for copies in self.copies.values():
            inst = copies.get(node_id)
            if inst:
                inst.state = ShardState.DEAD
        self.record("NODE_FAILED", node_id, at_ms=at_ms)

    def detect_failure(self, node_id: str, at_ms: int) -> None:
        self.now_ms = at_ms
        self.timeline["failure_detected_at"] = at_ms
        self.record("FAILURE_DETECTED", node_id, at_ms=at_ms)

    def elect_master(self, at_ms: int) -> str:
        self.now_ms = at_ms
        winners = sorted(n for n, node in self.nodes.items()
                         if node.master_eligible and node.status == NodeStatus.ALIVE)
        winner = winners[0]
        self.master_node = winner
        self.master_term += 1
        self.nodes[winner].master_term = self.master_term
        self.timeline["elected_at"] = at_ms
        self.record("MASTER_ELECTED", winner, at_ms=at_ms,
                    master_term=self.master_term)
        return winner

    def promote_replica(self, shard_key: str, candidate: str,
                       at_ms: int) -> RoutingEntry:
        """Naive promotion: swap primary, bump term, no fence/barrier."""
        self.now_ms = at_ms
        cur = self._routing[shard_key]
        new_term = cur.primary_term + 1
        entry = RoutingEntry(shard_key, candidate, new_term, 0,
                             self.latest_version + 1, cur.replicas,
                             cur.relocation)
        self._routing[shard_key] = entry
        snap = self._publish("legacy-promotion-no-fence",
                             ["promotion:%s->%s:term%d" % (shard_key, candidate, new_term)],
                             at_ms)
        for nid in ("node-b", "node-c"):
            if nid in self.nodes and self.nodes[nid].status != NodeStatus.FAILED:
                self.local[nid].state_version = snap.version
                self.nodes[nid].applied_state_version = snap.version
        inst = self.copies[shard_key][candidate]
        inst.role = ShardRole.PRIMARY
        inst.state = ShardState.ACTIVE
        inst.term = new_term
        inst.fence_token = 0
        inst.write_gate_open = True
        self.timeline["cutover_at_%s" % shard_key] = at_ms
        self.metrics["recovery_ms"] = at_ms - self.timeline.get("failure_detected_at", at_ms)
        self.record("PROMOTED_NO_FENCE", shard_key, actor=candidate, at_ms=at_ms,
                    new_term=new_term, barrier=False, fence=False)
        return entry

    def recover_node_legacy(self, node_id: str, at_ms: int) -> None:
        """Old primary restarts from its local disk state and keeps serving."""
        self.now_ms = at_ms
        self.nodes[node_id].status = NodeStatus.ALIVE
        for shard_key, copies in self.copies.items():
            inst = copies.get(node_id)
            if inst is not None and inst.translog is not None:
                inst.state = ShardState.ACTIVE
                if inst.role in (ShardRole.REPLICA, ShardRole.IDLE):
                    inst.role = ShardRole.PRIMARY
                inst.write_gate_open = True
        self.record("OLD_PRIMARY_REVIVED_UNFENCED", node_id, at_ms=at_ms,
                    local_state_version=self.local[node_id].state_version,
                    still_primary=True)

    def replicate_entry(self, shard_key: str, source: str, targets: List[str],
                        op_id: str, at_ms: int) -> None:
        src = self.copies[shard_key][source]
        entry = src.translog.find_op(op_id)
        if entry is None:
            return
        for target in targets:
            inst = self.copies[shard_key][target]
            if inst.translog.find_op(op_id) is None:
                inst.translog.append(self._clone(entry, target))
                inst.doc_versions[entry.doc_id] = max(
                    inst.doc_versions.get(entry.doc_id, 0), entry.doc_version)
        self.record("BEST_EFFORT_REPLICATION", shard_key, actor=source,
                    at_ms=at_ms, op_id=op_id, targets=targets)

    def catch_up(self, shard_key: str, source: str, targets: List[str],
                 at_ms: int) -> None:
        src = self.copies[shard_key][source]
        for target in targets:
            inst = self.copies[shard_key][target]
            for entry in src.translog.all_entries():
                if inst.translog.find_op(entry.op_id) is None:
                    inst.translog.append(self._clone(entry, target))
                    inst.doc_versions[entry.doc_id] = max(
                        inst.doc_versions.get(entry.doc_id, 0), entry.doc_version)
            inst.state = ShardState.ACTIVE
            inst.caught_up = True
        self.record("REPLICA_CATCH_UP_PARTIAL", shard_key, actor=source,
                    at_ms=at_ms, targets=targets)

    def stale_allocation_allowed(self, task: AllocationTask, at_ms: int) -> bool:
        self.now_ms = at_ms
        self.tasks[task.task_id] = task
        task.status = "DONE"
        shard_key = task.shard_key
        inst = self.copies.setdefault(shard_key, {}).get(task.target_node)
        if inst is None:
            index = shard_key.rsplit("/", 1)[0]
            inst = self._instance(shard_key, index, task.target_node,
                                  ShardRole.RELOCATION_TARGET)
        inst.role = ShardRole.RELOCATION_TARGET
        inst.state = ShardState.ACTIVE
        inst.write_gate_open = True
        self.record("STALE_ALLOCATION_ALLOWED", shard_key,
                    actor="node-a", at_ms=at_ms, task_id=task.task_id,
                    target=task.target_node, task_state=task.state_version)
        return True

    # -- request paths (no fencing) ---------------------------------------

    def client_write(self, req: WriteRequest) -> WriteReceipt:
        at = req.sent_at_ms
        self.now_ms = at
        snap = self.states.get(req.client_state_version) if req.client_state_version else self.states[self.latest_version]
        alias = req.alias
        index = alias
        if snap and alias in snap.aliases:
            index = snap.aliases[alias].index
        shard_key = req.shard_key or "%s/0" % index
        target = req.target_node or self._routing[shard_key].primary_node
        local = self.local.get(target)
        binding = (local.state_version if local else snap.version if snap else 0,
                    "map-v%d" % (local.mapping_versions.get(index, 1) if local else 1),
                    "pipe-v%d" % (local.pipeline_versions.get(PIPELINE_ID, 1) if local else 1))
        self.record("WRITE_ATTEMPT", shard_key, actor=target, at_ms=at,
                    op_id=req.op_id, pinned=req.client_state_version,
                    local_binding=binding, legacy=True)
        node = self.nodes.get(target)
        inst = self.copies.get(shard_key, {}).get(target)
        if node is None or node.status == NodeStatus.FAILED or inst is None:
            self.metrics["writes_rejected"] += 1
            return WriteReceipt(req.op_id, req.doc_id, False,
                                DecisionCode.NODE_UNAVAILABLE, at, node_id=target,
                                shard_key=shard_key, binding_triple=binding)
        existing = inst.translog.find_op(req.op_id)
        if existing is not None:
            self.metrics["writes_ok"] += 1
            return WriteReceipt(req.op_id, req.doc_id, True,
                                DecisionCode.DUPLICATE_LOCAL, at, node_id=target,
                                shard_key=shard_key, term=existing.term,
                                seq=existing.seq, doc_version=existing.doc_version,
                                token=existing.token, state_version=binding[0],
                                binding_triple=binding, duplicate=True)
        pipeline_tag = "pipe-v%d" % (local.pipeline_versions.get(PIPELINE_ID, 1)
                                     if local else 1)
        processed = dict(req.payload)
        processed["_pipeline_tag"] = pipeline_tag
        doc_version = inst.doc_versions.get(req.doc_id, 0) + 1
        seq = inst.translog.max_seq() + 1
        term = inst.term or self._routing[shard_key].primary_term
        entry = TranslogEntry(term, seq, req.op_id, req.doc_id,
                              req.payload_digest, doc_version, binding[0],
                              target, payload=processed, acked=True,
                              ack_at_ms=at, pipeline_tag=pipeline_tag)
        inst.translog.append(entry)
        inst.doc_versions[req.doc_id] = doc_version
        receipt = WriteReceipt(req.op_id, req.doc_id, True, DecisionCode.OK, at,
                               node_id=target, shard_key=shard_key, term=term,
                               seq=seq, doc_version=doc_version, token=entry.token,
                               state_version=binding[0], binding_triple=binding)
        self.acked_ops[req.op_id] = receipt
        self.metrics["writes_ok"] += 1
        self.record("WRITE_COMMITTED_UNFENCED", shard_key, actor=target, at_ms=at,
                     op_id=req.op_id, token=entry.token, binding=list(binding))
        return receipt

    def refresh_shard(self, node_id: str, shard_key: str, at_ms: int) -> Dict[str, Any]:
        self.now_ms = at_ms
        at = at_ms
        inst = self.copies.get(shard_key, {}).get(node_id)
        node = self.nodes.get(node_id)
        allowed = inst is not None and node is not None and node.status != NodeStatus.FAILED
        self.record("REFRESH_ATTEMPT", shard_key, actor=node_id, at_ms=at,
                    allowed=allowed, code=DecisionCode.OK if allowed else DecisionCode.NODE_UNAVAILABLE)
        if allowed:
            inst.refresh_count = getattr(inst, "refresh_count", 0) + 1
            inst.last_refresh_ms = at_ms
            self.metrics["refreshes_ok"] += 1
            self.record("REFRESH_OK_UNFENCED", shard_key, actor=node_id, at_ms=at,
                        count=inst.refresh_count)
            return {"allowed": True, "code": DecisionCode.OK}
        self.metrics["refreshes_rejected"] += 1
        return {"allowed": False, "code": DecisionCode.NODE_UNAVAILABLE}

    def search(self, req: SearchRequest) -> SearchResult:
        at = req.sent_at_ms
        self.now_ms = at
        key = req.key()
        snap = self.states.get(req.client_state_version) if req.client_state_version else self.states[self.latest_version]
        alias = req.alias
        index = alias
        if snap and alias in snap.aliases:
            index = snap.aliases[alias].index
        shard_key = req.shard_key or "%s/0" % index
        target = req.target_node or self._routing[shard_key].primary_node
        local = self.local.get(target)
        binding = (local.state_version if local else snap.version if snap else 0,
                    "map-v%d" % (local.mapping_versions.get(index, 1) if local else 1),
                    "pipe-v%d" % (local.pipeline_versions.get(PIPELINE_ID, 1) if local else 1))
        self.record("SEARCH_ATTEMPT", shard_key, actor=target, at_ms=at,
                    query=req.query_id, binding=list(binding), legacy=True)
        node = self.nodes.get(target)
        inst = self.copies.get(shard_key, {}).get(target)
        if node is None or node.status == NodeStatus.FAILED or inst is None:
            self.metrics["searches_rejected"] += 1
            return SearchResult(req.query_id, key, False, DecisionCode.NODE_UNAVAILABLE,
                                at, served_by_node=target, shard_key=shard_key,
                                binding_triple=binding)
        view = inst.translog.view
        hits: List[SearchHit] = []
        for doc_id, doc in sorted(view.items()):
            if req.doc_id and doc_id != req.doc_id:
                continue
            hits.append(SearchHit(doc_id=doc_id, op_id=doc["op_id"],
                                 payload_digest=doc["payload_digest"],
                                 payload=doc["payload"], doc_version=doc["doc_version"],
                                 term=doc["term"], seq=doc["seq"], token=doc["token"],
                                 node_id=target, state_version=binding[0],
                                 binding_triple=binding))
            if len(hits) >= req.max_hits:
                break
        self.metrics["searches_ok"] += 1
        result = SearchResult(req.query_id, key, True, DecisionCode.OK, at,
                              served_by_node=target, shard_key=shard_key,
                              term=inst.term, state_version=binding[0],
                              binding_triple=binding, hits=hits,
                              generation_valid=True)
        self.record("SEARCH_SERVED_UNFENCED", key, actor=target, at_ms=at,
                    tokens=result.tokens, binding=list(binding))
        return result

    def resource_usage(self) -> Dict[str, Any]:
        total_bytes = sum(i.translog.total_bytes()
                          for copies in self.copies.values() for i in copies.values())
        return {"translog": {"total_bytes": total_bytes},
                "states": {"versions": len(self.states)},
                "copies": sum(len(c) for c in self.copies.values())}

    def evidence(self) -> Dict[str, Any]:
        return {
            "mode": "legacy",
            "master_node": self.master_node,
            "master_term": self.master_term,
            "nodes": {nid: n.to_dict() for nid, n in self.nodes.items()},
            "local": {nid: NodeLocalState(
                state_version=l.state_version,
                mapping_versions=dict(l.mapping_versions),
                pipeline_versions=dict(l.pipeline_versions),
                alias_generations=dict(l.alias_generations)).__dict__
                for nid, l in self.local.items()},
            "copies": [
                {"shard_key": key, "node_id": inst.node_id, "role": inst.role,
                 "state": inst.state, "term": inst.term,
                 "fence_token": inst.fence_token,
                 "write_gate_open": inst.write_gate_open,
                 "caught_up": inst.caught_up,
                 "applied_state_version": inst.applied_state_version,
                 "refresh_count": inst.refresh_count,
                 "log": [e.to_dict() for e in inst.translog.all_entries()],
                 "quarantined": [e.to_dict() for e in inst.translog.quarantined],
                 "doc_versions": dict(inst.doc_versions)}
                for key, copies in sorted(self.copies.items())
                for inst in copies.values()],
            "states": [s.to_dict() for _, s in sorted(self.states.items())],
            "tasks": {tid: t.to_dict() for tid, t in self.tasks.items()},
            "metrics": self.metrics,
            "resource_usage": self.resource_usage(),
            "timeline": dict(self.timeline),
        }
