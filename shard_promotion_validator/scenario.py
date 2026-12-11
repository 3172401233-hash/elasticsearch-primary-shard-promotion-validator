"""Deterministic incident campaigns and interleaving matrix.

The same chaotic intent sequence (primary crash, master election, delayed
promotion, in-flight relocation, mapping/pipeline/alias rollover, old primary
revival, client retries, staggered search polls, replica catch-up) is driven
through both engines:

* :func:`run_hardened_campaign` exercises the fenced reference protocol and
  must pass every invariant;
* :func:`run_legacy_campaign` drives the naive engine and must reproduce the
  incident hazards, which the independent validator flags.

All timing is logical milliseconds; seeds only vary bounded control-plane
durations and probe rotation so the 5 s recovery budget is checked across an
interleaving matrix.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple

from .bounded import ResourceLimits
from .engine import (
    FencedPromotionEngine, ORDERS_ALIAS, ORDERS_INDEX, ORDERS_INDEX_V2,
    METRICS_INDEX, PIPELINE_ID,
)
from .legacy import LegacyPromotionEngine
from .model import (
    AliasBinding, AllocationTask, CampaignResult, DecisionCode, MappingSpec,
    PipelineSpec, ReplicaAssignment, RoutingEntry, SearchRequest, WriteRequest,
)
from .validator import audit_result


ORDERS_KEY = "%s/0" % ORDERS_INDEX
GEN2_KEY = "%s/0" % ORDERS_INDEX_V2
METRICS_KEY = "%s/0" % METRICS_INDEX
RELOC_TASK = "reloc-orders-0"

PAYLOAD_1001 = {"title": "order-42", "status": "new", "amount": 1200}
PAYLOAD_1002 = {"title": "order-43", "status": "paid", "amount": 4300}
PAYLOAD_1005 = {"title": "order-55", "status": "acked-only", "amount": 5500}
PAYLOAD_STALE_1003 = {"title": "order-44", "status": "stale-write"}
PAYLOAD_GEN2 = {"title": "order-9001", "category": "books", "status": "new"}


def _lcg(seed: int):
    state = seed & 0x7FFFFFFF

    def next_float() -> float:
        nonlocal state
        state = (1103515245 * state + 12345) & 0x7FFFFFFF
        return state / 0x7FFFFFFF

    return next_float


@dataclass(frozen=True)
class TimingProfile:
    election_ms: int
    barrier_ms: int
    deliver_ms: int
    recover_delay_ms: int
    probe_rotation: Tuple[str, ...]

    @classmethod
    def for_seed(cls, seed: int) -> "TimingProfile":
        rnd = _lcg(seed * 7919 + 17)
        rotation = ("node-b", "node-c", "node-d", "node-a")
        shift = int(rnd() * 3)
        rotated = rotation[shift:] + rotation[:shift]
        return cls(
            election_ms=int(480 + rnd() * 260),
            barrier_ms=int(300 + rnd() * 260),
            deliver_ms=int(30 + rnd() * 40),
            recover_delay_ms=int(900 + rnd() * 500),
            probe_rotation=tuple(rotated),
        )


def _ack_row(receipt: Any) -> Dict[str, Any]:
    return {
        "op_id": receipt.op_id,
        "doc_id": receipt.doc_id,
        "accepted": receipt.accepted,
        "code": receipt.code,
        "at_ms": receipt.at_ms,
        "token": receipt.token,
        "shard_key": receipt.shard_key,
        "state_version": receipt.state_version,
    }


def _resolve_index(engine: Any, alias: str, state_version: Optional[int]) -> str:
    try:
        snap = engine.states[state_version] if state_version is not None else \
            engine.states[engine.latest_version]
    except (KeyError, AttributeError):
        return alias
    binding = snap.aliases.get(alias)
    return binding.index if binding else alias


def _hardened_binding_row(engine: FencedPromotionEngine, row: Dict[str, Any],
                           alias: str, state_version: Optional[int],
                           triple: Optional[Tuple[int, str, str]]) -> Dict[str, Any]:
    sv = state_version if state_version is not None else (triple[0] if triple else None)
    alias_gen = None
    if sv is not None:
        snap = engine.states.get(sv)
        if snap is not None:
            binding = snap.aliases.get(alias)
            alias_gen = binding.alias_generation if binding else None
    return {
        "at": row.get("at"), "kind": row.get("kind"), "subject": row.get("subject"),
        "alias": alias, "index": _resolve_index(engine, alias, sv),
        "request_state_version": sv,
        "mapping_tag": triple[1] if triple else None,
        "pipeline_tag": triple[2] if triple else None,
        "alias_generation": alias_gen, "node": row.get("node"),
    }


def _write_hardened(engine: FencedPromotionEngine, result: CampaignResult,
                    op_id: str, doc_id: str, payload: Dict[str, Any], at: int,
                    *, alias: str = ORDERS_ALIAS,
                    state_version: Optional[int] = None,
                    target: Optional[str] = None,
                    claimed_term: Optional[int] = None,
                    claimed_fence: Optional[int] = None,
                    attempt: int = 1, shard_key: Optional[str] = None) -> Any:
    req = WriteRequest(
        op_id=op_id, doc_id=doc_id, payload=payload, alias=alias,
        client_state_version=state_version, sent_at_ms=at, attempt=attempt,
        target_node=target, claimed_term=claimed_term, claimed_fence=claimed_fence,
        shard_key=shard_key)
    receipt = engine.client_write(req)
    if receipt.accepted:
        result.client_acks.append(_ack_row(receipt))
    if receipt.binding_triple:
        result.binding_records.append(_hardened_binding_row(
            engine, {"at": at, "kind": "write", "subject": op_id,
                     "node": receipt.node_id},
            alias, receipt.state_version, receipt.binding_triple))
    return receipt


def _probe_hardened(engine: FencedPromotionEngine, result: CampaignResult,
                    query_id: str, at: int, *, doc_id: Optional[str] = None,
                    target: Optional[str] = None,
                    state_version: Optional[int] = None,
                    alias: str = ORDERS_INDEX,
                    query_key: Optional[str] = None,
                    shard_key: Optional[str] = None,
                    query: Optional[Dict[str, Any]] = None) -> Any:
    req = SearchRequest(
        query_id=query_id, alias=alias, doc_id=doc_id, query=query,
        client_state_version=state_version, sent_at_ms=at, target_node=target,
        query_key=query_key, shard_key=shard_key)
    search = engine.search(req)
    result.search_probes.append({
        "at": at, "query_id": query_id, "query_key": search.query_key,
        "node": search.served_by_node, "served": search.served,
        "code": search.code, "tokens": search.tokens,
        "shard_key": search.shard_key, "state_version": search.state_version,
    })
    if search.binding_triple:
        result.binding_records.append(_hardened_binding_row(
            engine, {"at": at, "kind": "search", "subject": search.query_key,
                     "node": search.served_by_node},
            alias, search.state_version, search.binding_triple))
    return search


def _metrics_traffic_hardened(engine: FencedPromotionEngine,
                              result: CampaignResult, t_start: int,
                              t_end: int, step: int) -> None:
    index = 0
    at = t_start
    while at <= t_end:
        op_id = "METRIC-TRAFFIC-%03d" % index
        _write_hardened(engine, result, op_id, "metric-traffic-%03d" % index,
                        {"metric": "cpu", "value": index % 7, "ts": at},
                        at, alias=METRICS_INDEX, shard_key=METRICS_KEY)
        if index % 4 == 0:
            _probe_hardened(engine, result, "metrics-q-%03d" % index, at + 5,
                            alias=METRICS_INDEX, shard_key=METRICS_KEY,
                            query={"metric": "cpu"},
                            query_key="metrics-cpu")
        index += 1
        at += step


def run_hardened_campaign(seed: int = 7,
                          limits: Optional[ResourceLimits] = None) -> CampaignResult:
    """Run the full chaos sequence against the fenced reference protocol."""
    profile = TimingProfile.for_seed(seed)
    # The campaign spans ~5 s of logical time with periodic lease renewals;
    # the lease-expiry fence is exercised directly in unit tests with a short
    # TTL rather than by the background traffic schedule.
    engine = FencedPromotionEngine(limits=limits or ResourceLimits(), seed=seed,
                                   lease_ttl_ms=10_000)
    result = CampaignResult(name="hardened-incident", mode="hardened", seed=seed)

    engine.bootstrap(0)
    _metrics_traffic_hardened(engine, result, 100, 4900, 200)

    # Concurrent relocation of the affected primary (still copying at crash).
    engine.start_relocation(ORDERS_KEY, "node-a", "node-d", RELOC_TASK,
                            at_ms=200, copied_seq=8)

    # Pre-failure acknowledged writes; the critical retry op EXT-1002 updates
    # an existing doc-43 (seeded at doc_version 1).
    _write_hardened(engine, result, "EXT-1001", "doc-42", PAYLOAD_1001, 350)
    _write_hardened(engine, result, "EXT-1002", "doc-43", PAYLOAD_1002, 380)
    _write_hardened(engine, result, "EXT-1005", "doc-55", PAYLOAD_1005, 395)
    engine.inject_unacked_tail(ORDERS_KEY, "node-a", "EXT-TAIL-1", "doc-77",
                               {"ghost": True}, 398)

    engine.fail_node("node-a", 400)
    engine.detect_failure("node-a", 450)
    t_elect = 450 + profile.election_ms
    engine.elect_master(t_elect)

    t_prepare = t_elect + 60
    engine.prepare_promotion(ORDERS_KEY, "node-b", t_prepare)
    t_bundle = t_prepare + profile.barrier_ms

    gen2_entry = None
    gen2_key = GEN2_KEY
    engine.register_copy(gen2_key, ORDERS_INDEX_V2, 0, "node-c",
                         role="PRIMARY", state="ACTIVE")
    engine.register_copy(gen2_key, ORDERS_INDEX_V2, 0, "node-d",
                         role="REPLICA", state="RECOVERING")
    gen2_entry = RoutingEntry(
        shard_key=gen2_key, primary_node="node-c", primary_term=1,
        fence_token=engine._next_fence(), state_version=3,
        replicas=(ReplicaAssignment("node-d", True, False),))

    snap3 = engine.publish_atomic_bundle(
        t_bundle,
        promotions={ORDERS_KEY: "node-b"},
        mapping_changes=[
            MappingSpec(ORDERS_INDEX, 2,
                        ("title", "status", "created_at", "category")),
            MappingSpec(ORDERS_INDEX_V2, 2,
                        ("title", "status", "created_at", "category")),
        ],
        pipeline_changes=[PipelineSpec(PIPELINE_ID, 2,
                                       ("lowercase", "set_pipeline_tag"))],
        alias_changes=[AliasBinding(ORDERS_ALIAS, ORDERS_INDEX_V2, 2, 3,
                                   is_write_index=True)],
        cancel_relocations=[RELOC_TASK],
        replica_assignments={
            ORDERS_KEY: (ReplicaAssignment("node-c", True, True),
                         ReplicaAssignment("node-d", True, False)),
        },
        new_routing={gen2_key: gen2_entry},
        reason="atomic-promotion-mapping-alias-pipeline")

    engine.deliver("node-b", snap3, t_bundle)
    engine.mark_cutover(ORDERS_KEY, t_bundle)
    engine.deliver("node-c", snap3, t_bundle + profile.deliver_ms)
    engine.deliver("node-d", snap3, t_bundle + 2 * profile.deliver_ms)
    engine.renew_leases(t_bundle + 200)

    # Old relocation task is cancelled by the new generation; replacement
    # replica on node-d is allocated and catches up.
    engine.process_allocation_tasks(t_bundle + 120)
    replacement = AllocationTask(
        task_id="alloc-orders-replica-d", shard_key=ORDERS_KEY,
        target_node="node-d", kind="replica", state_version=snap3.version,
        generation_term=2, created_at_ms=t_bundle + 120)
    engine.enqueue_task(replacement)
    engine.process_allocation_tasks(t_bundle + 130)
    engine.sync_replica(ORDERS_KEY, "node-d", t_bundle + 260)

    # Search probes while the old primary is still down.  The stale-pinned
    # probe to node-a is unavailable; current copies all return one token.
    _probe_hardened(engine, result, "probe-stale-pin-a", t_bundle + 150,
                    doc_id="doc-43", target="node-a", state_version=1,
                    shard_key=ORDERS_KEY)
    for index, (offset, node) in enumerate(((350, "node-b"), (450, "node-d"),
                                           (550, "node-c"))):
        _probe_hardened(engine, result, "probe-43-%d" % index,
                        t_bundle + offset, doc_id="doc-43", target=node,
                        shard_key=ORDERS_KEY)

    # Old primary revives and must be fenced before serving anything.
    t_rec = t_bundle + profile.recover_delay_ms
    engine.recover_node("node-a", t_rec)
    engine.rejoin_with_latest_state("node-a", t_rec)

    stale_retry = _write_hardened(
        engine, result, "EXT-1002", "doc-43", PAYLOAD_1002, t_rec + 40,
        alias=ORDERS_INDEX, state_version=1, target="node-a",
        claimed_term=1, claimed_fence=10001, attempt=2, shard_key=ORDERS_KEY)
    result.legacy_symptoms["hardened_stale_retry_rejected"] = (
        not stale_retry.accepted and stale_retry.code == DecisionCode.PRIMARY_FENCED)
    safe_retry = _write_hardened(
        engine, result, "EXT-1002", "doc-43", PAYLOAD_1002, t_rec + 70,
        alias=ORDERS_INDEX, target="node-b", attempt=3, shard_key=ORDERS_KEY)
    result.legacy_symptoms["hardened_safe_retry_idempotent"] = (
        safe_retry.accepted and safe_retry.duplicate
        and safe_retry.token == "t1-s12-v2")

    refresh_decision = engine.refresh_shard("node-a", ORDERS_KEY, t_rec + 110)
    result.legacy_symptoms["hardened_stale_refresh_rejected"] = (
        not refresh_decision["allowed"])
    old_task = engine.tasks.get(RELOC_TASK)
    stale_alloc_ok = engine.attempt_stale_allocation(
        "node-a", old_task, t_rec + 150) if old_task else False
    result.legacy_symptoms["hardened_stale_allocation_rejected"] = (
        stale_alloc_ok is False)

    engine.reconcile_recovered_primary(ORDERS_KEY, "node-a", t_rec + 250)
    engine.sync_replica(ORDERS_KEY, "node-a", t_rec + 320)
    engine.add_recovered_replica(ORDERS_KEY, "node-a", t_rec + 400, True)

    rotation = profile.probe_rotation
    for index, node in enumerate(rotation):
        _probe_hardened(engine, result, "probe-43-after-%d" % index,
                        t_rec + 500 + index * 150, doc_id="doc-43",
                        target=node, shard_key=ORDERS_KEY)
    for index in range(3):
        _probe_hardened(engine, result, "probe-43-late-%d" % index,
                        4300 + index * 150, doc_id="doc-43",
                        target=rotation[index % len(rotation)],
                        shard_key=ORDERS_KEY)

    engine.renew_leases(4500)
    # A fresh write through the rolled alias binds the complete v4 state and
    # lands on the new index generation with mapping v2 + pipeline v2.
    gen2_receipt = _write_hardened(
        engine, result, "EXT-2200", "doc-9001", PAYLOAD_GEN2, 4600,
        alias=ORDERS_ALIAS)
    result.legacy_symptoms["hardened_alias_bundle_write"] = (
        gen2_receipt.accepted and gen2_receipt.state_version == engine.latest_version
        and gen2_receipt.binding_triple[1] == "map-v2"
        and gen2_receipt.binding_triple[2] == "pipe-v2")
    _probe_hardened(engine, result, "probe-gen2-alias", 4700,
                    doc_id="doc-9001", target="node-c", alias=ORDERS_ALIAS,
                    query_key="doc:doc-9001")
    _probe_hardened(engine, result, "metrics-final", 4800, alias=METRICS_INDEX,
                    shard_key=METRICS_KEY, query={"metric": "cpu"},
                    query_key="metrics-cpu")

    result.trace = sorted(engine.trace, key=lambda e: (e["at"], e["ord"]))
    result.evidence = engine.evidence()
    result.metrics = dict(engine.metrics)
    result.timeline = dict(engine.timeline)
    result.metrics["seed"] = seed
    result.metrics["profile"] = profile.__dict__
    audit_result(result, engine.limits)
    return result
def _legacy_write(engine: LegacyPromotionEngine, result: CampaignResult,
                   op_id: str, doc_id: str, payload: Dict[str, Any], at: int,
                   *, alias: str = ORDERS_ALIAS,
                   state_version: Optional[int] = None,
                   target: Optional[str] = None,
                   attempt: int = 1,
                   shard_key: Optional[str] = None) -> Any:
    req = WriteRequest(op_id=op_id, doc_id=doc_id, payload=payload, alias=alias,
                       client_state_version=state_version, sent_at_ms=at,
                       attempt=attempt, target_node=target, shard_key=shard_key)
    receipt = engine.client_write(req)
    if receipt.accepted:
        result.client_acks.append(_ack_row(receipt))
    node = receipt.node_id or target or ""
    client_sv = state_version if state_version is not None else engine.latest_version
    index = _resolve_index(engine, alias, client_sv)
    local = engine.local.get(node)
    tags = local.binding_tags(alias, index) if local is not None else {
        "state_version": receipt.state_version or 0,
        "mapping_tag": (receipt.binding_triple or (None, "map-v1", "pipe-v1"))[1],
        "pipeline_tag": (receipt.binding_triple or (None, "map-v1", "pipe-v1"))[2],
        "alias_generation": 1}
    row_sv = state_version if state_version is not None else client_sv
    result.binding_records.append({
        "at": at, "kind": "write", "subject": op_id, "alias": alias,
        "index": index, "request_state_version": row_sv,
        "mapping_tag": tags["mapping_tag"], "pipeline_tag": tags["pipeline_tag"],
        "alias_generation": tags["alias_generation"], "node": node})
    return receipt


def _legacy_probe(engine: LegacyPromotionEngine, result: CampaignResult,
                  query_id: str, at: int, *, doc_id: Optional[str] = None,
                  target: Optional[str] = None,
                  state_version: Optional[int] = None,
                  alias: str = ORDERS_ALIAS,
                  query_key: Optional[str] = None,
                  shard_key: Optional[str] = None) -> Any:
    req = SearchRequest(query_id=query_id, alias=alias, doc_id=doc_id,
                        client_state_version=state_version, sent_at_ms=at,
                        target_node=target, query_key=query_key,
                        shard_key=shard_key)
    search = engine.search(req)
    result.search_probes.append({
        "at": at, "query_id": query_id, "query_key": search.query_key,
        "node": search.served_by_node, "served": search.served,
        "code": search.code, "tokens": search.tokens,
        "shard_key": search.shard_key, "state_version": search.state_version})
    node = search.served_by_node or target or ""
    client_sv = state_version if state_version is not None else engine.latest_version
    index = _resolve_index(engine, alias, client_sv)
    local = engine.local.get(node)
    tags = local.binding_tags(alias, index) if local is not None else None
    row_sv = state_version if state_version is not None else client_sv
    result.binding_records.append({
        "at": at, "kind": "search", "subject": search.query_key, "alias": alias,
        "index": index, "request_state_version": row_sv,
        "mapping_tag": tags["mapping_tag"] if tags else (
            search.binding_triple[1] if search.binding_triple else None),
        "pipeline_tag": tags["pipeline_tag"] if tags else (
            search.binding_triple[2] if search.binding_triple else None),
        "alias_generation": tags["alias_generation"] if tags else None,
        "node": node})
    return search


def _metrics_traffic_legacy(engine: LegacyPromotionEngine,
                            result: CampaignResult) -> None:
    index = 0
    at = 100
    while at <= 4900:
        op_id = "METRIC-TRAFFIC-%03d" % index
        _legacy_write(engine, result, op_id, "metric-traffic-%03d" % index,
                      {"metric": "cpu", "value": index % 7, "ts": at}, at,
                      alias=METRICS_INDEX, shard_key=METRICS_KEY)
        index += 1
        at += 250


def run_legacy_campaign(seed: int = 7) -> CampaignResult:
    """Drive the unsafe interleaving and let the validator expose every hazard."""
    from .model import ShardRole, ViolationCode

    engine = LegacyPromotionEngine(ResourceLimits(), seed)
    result = CampaignResult(name="legacy-incident", mode="legacy", seed=seed)
    engine.bootstrap(0)
    _metrics_traffic_legacy(engine, result)

    engine.start_relocation(ORDERS_KEY, "node-a", "node-d", RELOC_TASK,
                            at_ms=200, copied_seq=8)

    _legacy_write(engine, result, "EXT-1001", "doc-42", PAYLOAD_1001, 350)
    _legacy_write(engine, result, "EXT-1002", "doc-43", PAYLOAD_1002, 380)
    engine.replicate_entry(ORDERS_KEY, "node-a", ["node-b", "node-c"],
                          "EXT-1001", 360)
    _legacy_write(engine, result, "EXT-1005", "doc-55", PAYLOAD_1005, 395)

    engine.fail_node("node-a", 400)
    engine.detect_failure("node-a", 450)
    engine.elect_master(800)

    # Mapping / pipeline / alias rollover are separate, independently delayed
    # control updates -- the pre-fix behaviour that mixes binding states.  The
    # calls below are ordered by simulated time so each mixed probe observes a
    # precisely partial node-local binding.
    snap3 = engine.update_mapping(ORDERS_INDEX, 2,
                                    ("title", "status", "created_at", "category"), 900)
    engine.deliver_local("node-b", snap3, 900, mapping_index=ORDERS_INDEX, mapping_version=2)
    engine.deliver_local("node-c", snap3, 950, mapping_index=ORDERS_INDEX, mapping_version=2)
    engine.deliver_local("node-d", snap3, 1000, mapping_index=ORDERS_INDEX, mapping_version=2)

    snap4 = engine.update_pipeline(PIPELINE_ID, 2,
                                   ("lowercase", "set_pipeline_tag"), 1000)
    engine.deliver_local("node-b", snap4, 1000, pipeline_id=PIPELINE_ID, pipeline_version=2)
    engine.deliver_local("node-c", snap4, 1050, pipeline_id=PIPELINE_ID, pipeline_version=2)
    engine.deliver_local("node-d", snap4, 1100, pipeline_id=PIPELINE_ID, pipeline_version=2)

    # c has mapping v2 + pipeline v2 but the client pins the mapping-only
    # state v3 whose pipeline is still v1: a mixed binding.
    _legacy_probe(engine, result, "mixed-binding-1", 1060, doc_id="doc-1",
                  target="node-c", state_version=3, query_key="mixed-1")

    snap5 = engine.rollover_alias(ORDERS_ALIAS, ORDERS_INDEX_V2, 2, 1100)
    engine.deliver_local("node-b", snap5, 1100, alias=ORDERS_ALIAS, alias_generation=2)
    engine.deliver_local("node-c", snap5, 1150, alias=ORDERS_ALIAS, alias_generation=2)
    engine.deliver_local("node-d", snap5, 1200, alias=ORDERS_ALIAS, alias_generation=2)

    _legacy_probe(engine, result, "mixed-binding-3", 1120, doc_id="doc-3",
                  target="node-d", state_version=5, query_key="mixed-3")
    # c received the alias swap only at 1150; a client pinning state v4 sees
    # alias generation 1 while the serving node already uses generation 2.
    _legacy_probe(engine, result, "mixed-binding-2", 1170, doc_id="doc-2",
                  target="node-c", state_version=4, query_key="mixed-2")

    # Delayed promotion of a replica whose translog lacks acked EXT-1002/1005;
    # no fence is installed on the old primary term.
    engine.promote_replica(ORDERS_KEY, "node-b", 1200)

    # Rollover target index appears on node-c without a fenced generation.
    gen2_inst = engine._instance(GEN2_KEY, ORDERS_INDEX_V2, "node-c", ShardRole.PRIMARY)
    gen2_inst.term = 1
    gen2_inst.write_gate_open = True
    engine._routing[GEN2_KEY] = RoutingEntry(
        GEN2_KEY, "node-c", 1, 0, 5, replicas=())
    _legacy_probe(engine, result, "alias-rollover-view", 1250,
                  doc_id="doc-9001", target="node-c", alias=ORDERS_ALIAS,
                  query_key="alias-rollover-view")

    _legacy_probe(engine, result, "doc43-pre-retry", 1250, doc_id="doc-43",
                  target="node-b", alias=ORDERS_INDEX, shard_key=ORDERS_KEY,
                  query_key="doc:doc-43")
    _legacy_write(engine, result, "EXT-1002", "doc-43", PAYLOAD_1002, 1300,
                  alias=ORDERS_INDEX, target="node-b", attempt=2,
                  shard_key=ORDERS_KEY)
    _legacy_probe(engine, result, "doc43-poll-b-1", 1350, doc_id="doc-43",
                  target="node-b", alias=ORDERS_INDEX, shard_key=ORDERS_KEY,
                  query_key="doc:doc-43")
    _legacy_probe(engine, result, "doc43-poll-c-stale", 1450, doc_id="doc-43",
                  target="node-c", alias=ORDERS_INDEX, shard_key=ORDERS_KEY,
                  query_key="doc:doc-43")

    # Old primary restarts with its local v1/v2 state and keeps serving.
    engine.recover_node_legacy("node-a", 1500)
    _legacy_probe(engine, result, "doc43-poll-a-revived", 1550, doc_id="doc-43",
                  target="node-a", alias=ORDERS_INDEX, shard_key=ORDERS_KEY,
                  query_key="doc:doc-43")
    _legacy_write(engine, result, "EXT-1002", "doc-43", PAYLOAD_1002, 1600,
                  alias=ORDERS_INDEX, state_version=1, target="node-a",
                  attempt=3, shard_key=ORDERS_KEY)
    engine.refresh_shard("node-a", ORDERS_KEY, 1620)
    engine.refresh_shard("node-d", ORDERS_KEY, 1640)
    old_task = engine.tasks.get(RELOC_TASK)
    if old_task is not None:
        engine.stale_allocation_allowed(old_task, 1660)
    _legacy_write(engine, result, "EXT-1003", "doc-44", PAYLOAD_STALE_1003, 1700,
                  alias=ORDERS_INDEX, target="node-a", shard_key=ORDERS_KEY)
    _legacy_probe(engine, result, "doc44-on-old", 1750, doc_id="doc-44",
                  target="node-a", alias=ORDERS_INDEX, shard_key=ORDERS_KEY,
                  query_key="doc:doc-44")
    _legacy_probe(engine, result, "doc44-on-new", 1800, doc_id="doc-44",
                  target="node-b", alias=ORDERS_INDEX, shard_key=ORDERS_KEY,
                  query_key="doc:doc-44")

    # Replica catch-up to the NEW primary's divergent lineage; search polls
    # keep landing on both primaries and oscillate.
    engine.catch_up(ORDERS_KEY, "node-b", ["node-c"], 1850)
    poll_schedule = [
        (1900, "node-c"), (2000, "node-a"), (2100, "node-b"), (2200, "node-c"),
        (2300, "node-a"), (2400, "node-b"), (2500, "node-c"), (2600, "node-a"),
    ]
    for index, (at, node) in enumerate(poll_schedule):
        _legacy_probe(engine, result, "doc43-osc-%d" % index, at, doc_id="doc-43",
                      target=node, alias=ORDERS_INDEX, shard_key=ORDERS_KEY,
                      query_key="doc:doc-43")

    result.trace = sorted(engine.trace, key=lambda e: (e["at"], e["ord"]))
    result.evidence = engine.evidence()
    result.metrics = dict(engine.metrics)
    result.timeline = dict(engine.timeline)
    audit_result(result, engine.limits)

    codes = set(result.codes())
    result.legacy_symptoms = {
        "stale_primary_write_accepted": ViolationCode.STALE_PRIMARY_WRITE_ACCEPTED in codes,
        "external_op_version_divergence": ViolationCode.EXTERNAL_OP_VERSION_DIVERGENCE in codes,
        "acked_document_lost": ViolationCode.ACKED_DOCUMENT_LOST in codes,
        "mixed_state_binding": ViolationCode.MIXED_STATE_BINDING in codes,
        "search_result_oscillation": ViolationCode.SEARCH_RESULT_OSCILLATION in codes,
        "stale_refresh": ViolationCode.STALE_REFRESH in codes,
        "stale_replica_allocation": ViolationCode.STALE_REPLICA_ALLOCATION in codes,
        "relocation_target_action": ViolationCode.STALE_RELOCATION_TARGET_ACTION in codes,
        "stale_search_served": ViolationCode.STALE_SEARCH_SERVED in codes,
    }
    return result


def run_interleaving_matrix(count: int = 12) -> Dict[str, Any]:
    results: List[Dict[str, Any]] = []
    max_recovery = 0
    all_passed = True
    for index in range(1, count + 1):
        campaign = run_hardened_campaign(seed=1000 + index)
        recovery = int(campaign.metrics.get("recovery_ms", 0))
        max_recovery = max(max_recovery, recovery)
        assertions_ok = all(campaign.legacy_symptoms.values())
        passed = bool(campaign.passed and assertions_ok)
        all_passed = all_passed and passed
        results.append({
            "seed": 1000 + index,
            "passed": passed,
            "recovery_ms": recovery,
            "violations": campaign.codes(),
            "blocked_attempts": campaign.metrics.get("blocked_attempts", 0),
            "profile": campaign.metrics.get("profile", {}),
        })
    return {
        "count": count,
        "passed": all_passed,
        "max_recovery_ms": max_recovery,
        "limit_ms": 5000,
        "results": results,
    }


def run_naive_failure_demo() -> CampaignResult:
    return run_legacy_campaign(seed=7)
