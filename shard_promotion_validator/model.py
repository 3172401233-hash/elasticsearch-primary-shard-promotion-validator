"""Domain model for the Elasticsearch-style primary-shard promotion validator.

Offline and deterministic: every time value is a logical millisecond supplied
by the scenario driver.  It models cluster-state generations, master terms,
shard primary terms / fence tokens, translog entries, idempotent external
operations, atomic mapping/alias/pipeline bindings, allocation tasks and
search requests without touching a real cluster.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple


PACKAGE_VERSION = "1.0.0"


class NodeStatus:
    ALIVE = "ALIVE"
    FAILED = "FAILED"
    PARTITIONED = "PARTITIONED"
    RECOVERING = "RECOVERING"
    REJOINED = "REJOINED"
    FENCED = "FENCED"


class ShardRole:
    PRIMARY = "PRIMARY"
    REPLICA = "REPLICA"
    RELOCATION_SOURCE = "RELOCATION_SOURCE"
    RELOCATION_TARGET = "RELOCATION_TARGET"
    IDLE = "IDLE"


class ShardState:
    INIT = "INIT"
    STARTED = "STARTED"
    COPYING = "COPYING"
    RECOVERING = "RECOVERING"
    ACTIVE = "ACTIVE"
    FENCED = "FENCED"
    CLOSED = "CLOSED"
    DEAD = "DEAD"


class AllocTaskState:
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    DONE = "DONE"
    CANCELLED = "CANCELLED"
    REJECTED = "REJECTED"


class Severity:
    INFO = "INFO"
    BLOCKED = "BLOCKED_ATTEMPT"
    CAPACITY = "CAPACITY_LIMIT"
    VIOLATION = "SAFETY_VIOLATION"
    CRITICAL = "CRITICAL_VIOLATION"


class DecisionCode:
    OK = "OK"
    IDEMPOTENT_REPLAY = "IDEMPOTENT_REPLAY"
    DUPLICATE_LOCAL = "DUPLICATE_LOCAL"
    NODE_UNAVAILABLE = "NODE_UNAVAILABLE"
    STALE_CLUSTER_STATE = "STALE_CLUSTER_STATE"
    STALE_PRIMARY_TERM = "STALE_PRIMARY_TERM"
    PRIMARY_FENCED = "PRIMARY_FENCED"
    WRITE_GATE_CLOSED = "WRITE_GATE_CLOSED"
    LEASE_EXPIRED = "LEASE_EXPIRED"
    STALE_REFRESH_FENCED = "STALE_REFRESH_FENCED"
    STALE_ALLOCATION_TASK = "STALE_ALLOCATION_TASK"
    STALE_STATE_ALLOCATION = "STALE_STATE_ALLOCATION"
    RELOCATION_TARGET_FENCED = "RELOCATION_TARGET_FENCED"
    REPLICA_NOT_CAUGHT_UP = "REPLICA_NOT_CAUGHT_UP"
    STALE_SEARCH_TARGET = "STALE_SEARCH_TARGET"
    SEARCH_BUDGET_EXCEEDED = "SEARCH_BUDGET_EXCEEDED"
    ALLOCATION_QUEUE_FULL = "ALLOCATION_QUEUE_FULL"
    SHARD_CAPACITY_EXCEEDED = "SHARD_CAPACITY_EXCEEDED"
    TRANSLOG_CAPACITY = "TRANSLOG_CAPACITY"
    STATE_HISTORY_CAPACITY = "STATE_HISTORY_CAPACITY"
    OP_ID_CONFLICT = "OP_ID_CONFLICT"
    BINDING_MISMATCH = "BINDING_MISMATCH"


class ViolationCode:
    DUAL_PRIMARY_WRITABLE = "DUAL_PRIMARY_WRITABLE"
    STALE_PRIMARY_WRITE_ACCEPTED = "STALE_PRIMARY_WRITE_ACCEPTED"
    STALE_REFRESH = "STALE_REFRESH"
    STALE_RELOCATION_TARGET_ACTION = "STALE_RELOCATION_TARGET_ACTION"
    STALE_REPLICA_ALLOCATION = "STALE_REPLICA_ALLOCATION"
    EXTERNAL_OP_VERSION_DIVERGENCE = "EXTERNAL_OP_VERSION_DIVERGENCE"
    DUPLICATE_DOCUMENT_COMMIT = "DUPLICATE_DOCUMENT_COMMIT"
    ACKED_DOCUMENT_LOST = "ACKED_DOCUMENT_LOST"
    MIXED_STATE_BINDING = "MIXED_STATE_BINDING"
    STALE_ALIAS_TARGET = "STALE_ALIAS_TARGET"
    SEARCH_RESULT_OSCILLATION = "SEARCH_RESULT_OSCILLATION"
    STALE_SEARCH_SERVED = "STALE_SEARCH_SERVED"
    RECOVERY_TIMEOUT = "RECOVERY_TIMEOUT"
    THROUGHPUT_REGRESSION = "THROUGHPUT_REGRESSION"
    SEARCH_P99_REGRESSION = "SEARCH_P99_REGRESSION"
    RESOURCE_LIMIT_EXCEEDED = "RESOURCE_LIMIT_EXCEEDED"
    UNAFFECTED_INDEX_IMPACT = "UNAFFECTED_INDEX_IMPACT"
    MULTIPLE_ACTIVE_PRIMARIES = "MULTIPLE_ACTIVE_PRIMARIES"


def canonical_digest(payload: Any) -> str:
    raw = json.dumps(payload, sort_keys=True, ensure_ascii=False,
                     separators=(",", ":"), default=str)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]


def version_token(term: int, seq: int, doc_version: int) -> str:
    return "t%d-s%d-v%d" % (term, seq, doc_version)


@dataclass(frozen=True)
class NodeSpec:
    node_id: str
    master_eligible: bool = True
    data: bool = True

    def estimated_bytes(self) -> int:
        return 96 + len(self.node_id)

    def to_dict(self) -> Dict[str, Any]:
        return {"node_id": self.node_id,
                "master_eligible": self.master_eligible, "data": self.data}


@dataclass
class NodeRecord:
    node_id: str
    master_eligible: bool = True
    data: bool = True
    status: str = NodeStatus.ALIVE
    applied_state_version: int = 0
    master_term: int = 1
    last_seen_ms: int = 0
    shard_count: int = 0

    def to_dict(self) -> Dict[str, Any]:
        return {
            "node_id": self.node_id,
            "master_eligible": self.master_eligible,
            "data": self.data,
            "status": self.status,
            "applied_state_version": self.applied_state_version,
            "master_term": self.master_term,
            "last_seen_ms": self.last_seen_ms,
            "shard_count": self.shard_count,
        }


@dataclass(frozen=True)
class ShardId:
    index: str
    shard_no: int = 0

    def key(self) -> str:
        return "%s/%d" % (self.index, self.shard_no)

    def to_dict(self) -> Dict[str, Any]:
        return {"index": self.index, "shard_no": self.shard_no, "key": self.key()}


@dataclass(frozen=True)
class MappingSpec:
    index: str
    version: int
    fields: Tuple[str, ...] = ()

    @property
    def version_tag(self) -> str:
        return "map-v%d" % self.version

    def digest(self) -> str:
        return canonical_digest({"index": self.index, "v": self.version,
                                 "fields": list(self.fields)})

    def estimated_bytes(self) -> int:
        return 128 + len(self.index) + sum(len(f) for f in self.fields)

    def to_dict(self) -> Dict[str, Any]:
        return {"index": self.index, "version": self.version,
                "version_tag": self.version_tag, "fields": list(self.fields),
                "digest": self.digest()}


@dataclass(frozen=True)
class PipelineSpec:
    pipeline_id: str
    version: int
    processors: Tuple[str, ...] = ()

    @property
    def version_tag(self) -> str:
        return "pipe-v%d" % self.version

    def digest(self) -> str:
        return canonical_digest({"id": self.pipeline_id, "v": self.version,
                                 "processors": list(self.processors)})

    def estimated_bytes(self) -> int:
        return 128 + len(self.pipeline_id) + sum(len(p) for p in self.processors)

    def to_dict(self) -> Dict[str, Any]:
        return {"pipeline_id": self.pipeline_id, "version": self.version,
                "version_tag": self.version_tag,
                "processors": list(self.processors), "digest": self.digest()}


@dataclass(frozen=True)
class AliasBinding:
    alias: str
    index: str
    alias_generation: int
    state_version: int
    is_write_index: bool = True

    @property
    def generation_tag(self) -> str:
        return "alias-gen-%d" % self.alias_generation

    def estimated_bytes(self) -> int:
        return 128 + len(self.alias) + len(self.index)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "alias": self.alias,
            "index": self.index,
            "alias_generation": self.alias_generation,
            "generation_tag": self.generation_tag,
            "state_version": self.state_version,
            "is_write_index": self.is_write_index,
        }


@dataclass(frozen=True)
class ReplicaAssignment:
    node_id: str
    in_sync: bool = True
    caught_up: bool = False

    def to_dict(self) -> Dict[str, Any]:
        return {"node_id": self.node_id, "in_sync": self.in_sync,
                "caught_up": self.caught_up}


@dataclass(frozen=True)
class RelocationBinding:
    task_id: str
    source_node: str
    target_node: str
    phase: str = "COPYING"
    copied_seq: int = 0
    cancelled: bool = False

    def to_dict(self) -> Dict[str, Any]:
        return {
            "task_id": self.task_id,
            "source_node": self.source_node,
            "target_node": self.target_node,
            "phase": self.phase,
            "copied_seq": self.copied_seq,
            "cancelled": self.cancelled,
        }


@dataclass(frozen=True)
class RoutingEntry:
    shard_key: str
    primary_node: str
    primary_term: int
    fence_token: int
    state_version: int
    replicas: Tuple[ReplicaAssignment, ...] = ()
    relocation: Optional[RelocationBinding] = None

    def current_copies(self) -> List[str]:
        nodes = [self.primary_node] + [r.node_id for r in self.replicas]
        if self.relocation is not None and not self.relocation.cancelled:
            nodes.append(self.relocation.target_node)
        return nodes

    def to_dict(self) -> Dict[str, Any]:
        return {
            "shard_key": self.shard_key,
            "primary_node": self.primary_node,
            "primary_term": self.primary_term,
            "fence_token": self.fence_token,
            "state_version": self.state_version,
            "replicas": [r.to_dict() for r in self.replicas],
            "relocation": self.relocation.to_dict() if self.relocation else None,
        }


@dataclass
class ClusterStateSnapshot:
    """Immutable versioned complete cluster state.

    Mapping, alias and pipeline changes are published together with the
    routing generation they belong to; a request pins one snapshot and thus
    observes one consistent binding triple.
    """

    version: int
    master_term: int
    published_at_ms: int
    reason: str
    routing: Dict[str, RoutingEntry] = field(default_factory=dict)
    aliases: Dict[str, AliasBinding] = field(default_factory=dict)
    mappings: Dict[str, MappingSpec] = field(default_factory=dict)
    pipelines: Dict[str, PipelineSpec] = field(default_factory=dict)
    change_set: List[str] = field(default_factory=list)
    digest: str = ""

    def binding_triple(self, alias: str,
                       pipeline_id: str = "orders-enrich") -> Tuple[int, str, str]:
        binding = self.aliases.get(alias)
        index = binding.index if binding else alias
        mapping = self.mappings.get(index)
        if mapping is None:
            base = index.rsplit("-", 1)[0] if "-" in index else index
            mapping = self.mappings.get(base)
        pipeline = self.pipelines.get(pipeline_id)
        return (
            self.version,
            mapping.version_tag if mapping else "map-v?",
            pipeline.version_tag if pipeline else "pipe-v?",
        )

    def estimated_bytes(self) -> int:
        size = 256 + len(self.reason) + sum(len(c) for c in self.change_set)
        size += sum(len(k) + v.estimated_bytes() for k, v in self.routing.items())
        size += sum(len(k) + v.estimated_bytes() for k, v in self.aliases.items())
        size += sum(len(k) + v.estimated_bytes() for k, v in self.mappings.items())
        size += sum(len(k) + v.estimated_bytes() for k, v in self.pipelines.items())
        return size

    def to_dict(self) -> Dict[str, Any]:
        return {
            "version": self.version,
            "master_term": self.master_term,
            "published_at_ms": self.published_at_ms,
            "reason": self.reason,
            "change_set": list(self.change_set),
            "digest": self.digest,
            "routing": {k: v.to_dict() for k, v in self.routing.items()},
            "aliases": {k: v.to_dict() for k, v in self.aliases.items()},
            "mappings": {k: v.to_dict() for k, v in self.mappings.items()},
            "pipelines": {k: v.to_dict() for k, v in self.pipelines.items()},
        }


@dataclass
class TranslogEntry:
    term: int
    seq: int
    op_id: str
    doc_id: str
    payload_digest: str
    doc_version: int
    state_version: int
    node_id: str
    payload: Dict[str, Any] = field(default_factory=dict)
    acked: bool = True
    ack_at_ms: Optional[int] = None
    pipeline_tag: str = ""
    checksum: str = ""

    def __post_init__(self) -> None:
        if not self.checksum:
            self.checksum = canonical_digest(
                [self.term, self.seq, self.op_id, self.doc_id,
                 self.payload_digest, self.doc_version]
            )

    @property
    def token(self) -> str:
        return version_token(self.term, self.seq, self.doc_version)

    def estimated_bytes(self) -> int:
        return 220 + len(self.op_id) + len(self.doc_id) + len(self.payload_digest) \
            + len(self.node_id) + len(self.checksum) + len(self.pipeline_tag) \
            + len(json.dumps(self.payload, sort_keys=True, default=str))

    def to_dict(self) -> Dict[str, Any]:
        return {
            "term": self.term,
            "seq": self.seq,
            "op_id": self.op_id,
            "doc_id": self.doc_id,
            "payload_digest": self.payload_digest,
            "doc_version": self.doc_version,
            "state_version": self.state_version,
            "node_id": self.node_id,
            "acked": self.acked,
            "ack_at_ms": self.ack_at_ms,
            "pipeline_tag": self.pipeline_tag,
            "checksum": self.checksum,
            "token": self.token,
        }


@dataclass
class WriteRequest:
    op_id: str
    doc_id: str
    payload: Dict[str, Any]
    alias: str = "orders-current"
    client_state_version: Optional[int] = None
    sent_at_ms: int = 0
    attempt: int = 1
    client_id: str = "client-1"
    target_node: Optional[str] = None
    claimed_term: Optional[int] = None
    claimed_fence: Optional[int] = None
    shard_key: Optional[str] = None

    @property
    def payload_digest(self) -> str:
        return canonical_digest(self.payload)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "op_id": self.op_id,
            "doc_id": self.doc_id,
            "payload_digest": self.payload_digest,
            "alias": self.alias,
            "client_state_version": self.client_state_version,
            "sent_at_ms": self.sent_at_ms,
            "attempt": self.attempt,
            "client_id": self.client_id,
            "target_node": self.target_node,
            "claimed_term": self.claimed_term,
            "claimed_fence": self.claimed_fence,
            "shard_key": self.shard_key,
        }


@dataclass
class WriteReceipt:
    op_id: str
    doc_id: str
    accepted: bool
    code: str
    at_ms: int
    node_id: Optional[str] = None
    shard_key: Optional[str] = None
    term: Optional[int] = None
    seq: Optional[int] = None
    doc_version: Optional[int] = None
    token: Optional[str] = None
    state_version: Optional[int] = None
    binding_triple: Optional[Tuple[int, str, str]] = None
    duplicate: bool = False
    detail: str = ""

    def to_dict(self) -> Dict[str, Any]:
        return {
            "op_id": self.op_id,
            "doc_id": self.doc_id,
            "accepted": self.accepted,
            "code": self.code,
            "at_ms": self.at_ms,
            "node_id": self.node_id,
            "shard_key": self.shard_key,
            "term": self.term,
            "seq": self.seq,
            "doc_version": self.doc_version,
            "token": self.token,
            "state_version": self.state_version,
            "binding_triple": list(self.binding_triple) if self.binding_triple else None,
            "duplicate": self.duplicate,
            "detail": self.detail,
        }


@dataclass
class SearchRequest:
    query_id: str
    alias: str = "orders-current"
    doc_id: Optional[str] = None
    query: Optional[Dict[str, Any]] = None
    client_state_version: Optional[int] = None
    sent_at_ms: int = 0
    target_node: Optional[str] = None
    max_hits: int = 10
    max_result_bytes: int = 64 * 1024
    query_key: Optional[str] = None
    shard_key: Optional[str] = None

    def key(self) -> str:
        if self.query_key:
            return self.query_key
        if self.doc_id:
            return "doc:%s" % self.doc_id
        return "query:%s" % self.query_id

    def to_dict(self) -> Dict[str, Any]:
        return {
            "query_id": self.query_id,
            "alias": self.alias,
            "doc_id": self.doc_id,
            "query": self.query,
            "client_state_version": self.client_state_version,
            "sent_at_ms": self.sent_at_ms,
            "target_node": self.target_node,
            "query_key": self.key(),
        }


@dataclass
class SearchHit:
    doc_id: str
    op_id: str
    payload_digest: str
    payload: Dict[str, Any] = field(default_factory=dict)
    doc_version: int = 1
    term: int = 1
    seq: int = 0
    token: str = ""
    node_id: str = ""
    state_version: int = 1
    binding_triple: Optional[Tuple[int, str, str]] = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "doc_id": self.doc_id,
            "op_id": self.op_id,
            "payload_digest": self.payload_digest,
            "doc_version": self.doc_version,
            "term": self.term,
            "seq": self.seq,
            "token": self.token,
            "node_id": self.node_id,
            "state_version": self.state_version,
            "binding_triple": list(self.binding_triple) if self.binding_triple else None,
        }


@dataclass
class SearchResult:
    query_id: str
    query_key: str
    served: bool
    code: str
    at_ms: int
    served_by_node: Optional[str] = None
    shard_key: Optional[str] = None
    term: Optional[int] = None
    state_version: Optional[int] = None
    binding_triple: Optional[Tuple[int, str, str]] = None
    hits: List[SearchHit] = field(default_factory=list)
    detail: str = ""
    generation_valid: bool = True

    @property
    def tokens(self) -> List[str]:
        return [hit.token for hit in self.hits]

    def to_dict(self) -> Dict[str, Any]:
        return {
            "query_id": self.query_id,
            "query_key": self.query_key,
            "served": self.served,
            "code": self.code,
            "at_ms": self.at_ms,
            "served_by_node": self.served_by_node,
            "shard_key": self.shard_key,
            "term": self.term,
            "state_version": self.state_version,
            "binding_triple": list(self.binding_triple) if self.binding_triple else None,
            "hits": [h.to_dict() for h in self.hits],
            "tokens": self.tokens,
            "detail": self.detail,
            "generation_valid": self.generation_valid,
        }


@dataclass
class AllocationTask:
    task_id: str
    shard_key: str
    target_node: str
    kind: str = "replica"
    state_version: int = 1
    generation_term: int = 1
    created_at_ms: int = 0
    status: str = AllocTaskState.PENDING
    detail: str = ""

    def estimated_bytes(self) -> int:
        return 200 + len(self.task_id) + len(self.shard_key) + len(self.target_node) \
            + len(self.kind) + len(self.detail)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "task_id": self.task_id,
            "shard_key": self.shard_key,
            "target_node": self.target_node,
            "kind": self.kind,
            "state_version": self.state_version,
            "generation_term": self.generation_term,
            "created_at_ms": self.created_at_ms,
            "status": self.status,
            "detail": self.detail,
        }


@dataclass
class Finding:
    at_ms: int
    code: str
    severity: str
    subject: str
    detail: str
    evidence: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "at_ms": self.at_ms,
            "code": self.code,
            "severity": self.severity,
            "subject": self.subject,
            "detail": self.detail,
            "evidence": self.evidence,
        }


@dataclass
class CheckResult:
    name: str
    passed: bool
    detail: str
    code: str = ""

    def to_dict(self) -> Dict[str, Any]:
        return {"name": self.name, "passed": self.passed, "detail": self.detail,
                "code": self.code}


@dataclass
class CampaignResult:
    """Everything the independent validator and acceptance gate consume."""

    name: str
    mode: str
    seed: int
    trace: List[Dict[str, Any]] = field(default_factory=list)
    client_acks: List[Dict[str, Any]] = field(default_factory=list)
    search_probes: List[Dict[str, Any]] = field(default_factory=list)
    binding_records: List[Dict[str, Any]] = field(default_factory=list)
    evidence: Dict[str, Any] = field(default_factory=dict)
    metrics: Dict[str, Any] = field(default_factory=dict)
    timeline: Dict[str, int] = field(default_factory=dict)
    legacy_symptoms: Dict[str, bool] = field(default_factory=dict)
    checks: List[Dict[str, Any]] = field(default_factory=list)
    violations: List[Dict[str, Any]] = field(default_factory=list)
    passed: bool = False

    def codes(self) -> List[str]:
        return [v["code"] for v in self.violations]

    def to_dict(self) -> Dict[str, Any]:
        return {
            "name": self.name,
            "mode": self.mode,
            "seed": self.seed,
            "passed": self.passed,
            "metrics": self.metrics,
            "timeline": self.timeline,
            "legacy_symptoms": self.legacy_symptoms,
            "checks": self.checks,
            "violations": self.violations,
            "client_acks": self.client_acks,
            "search_probes": self.search_probes,
            "binding_records": self.binding_records,
            "evidence": self.evidence,
            "trace": self.trace,
        }
