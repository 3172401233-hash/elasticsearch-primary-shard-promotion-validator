"""Bounded shard translog and generation-safe log reconciliation.

A translog is an append-only sequence of :class:`TranslogEntry` records.  The
active (unflushed) part rolls into the flushed logical prefix at size
thresholds; the retained logical log still has hard total entry/byte caps so
memory cannot grow without a bound.  Reconciliation is keyed by the external
operation id (``op_id``), never by ``seq`` alone: divergent primary tenures
can reuse sequence numbers with different content.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

from .bounded import CapacityExceeded
from .model import TranslogEntry


class Translog:
    def __init__(
        self,
        shard_key: str,
        node_id: str,
        max_active_entries: int = 4096,
        max_active_bytes: int = 4 * 1024 * 1024,
        max_total_entries: int = 8192,
        max_total_bytes: int = 32 * 1024 * 1024,
    ) -> None:
        self.shard_key = shard_key
        self.node_id = node_id
        self.max_active_entries = max_active_entries
        self.max_active_bytes = max_active_bytes
        self.max_total_entries = max_total_entries
        self.max_total_bytes = max_total_bytes
        self.flushed: List[TranslogEntry] = []
        self.active: List[TranslogEntry] = []
        self.rolls = 0
        self.append_rejections = 0
        self.quarantined: List[TranslogEntry] = []
        self._flushed_bytes = 0
        self._active_bytes = 0
        self._quarantined_bytes = 0
        self._max_seq = 0
        self.view: Dict[str, Dict[str, Any]] = {}

    def _fold_into_view(self, entry: TranslogEntry) -> None:
        current = self.view.get(entry.doc_id)
        if current is None or (entry.term, entry.seq) >= (
                current["term"], current["seq"]):
            self.view[entry.doc_id] = {
                "doc_id": entry.doc_id,
                "op_id": entry.op_id,
                "payload": entry.payload,
                "payload_digest": entry.payload_digest,
                "doc_version": entry.doc_version,
                "term": entry.term,
                "seq": entry.seq,
                "token": entry.token,
                "state_version": entry.state_version,
                "pipeline_tag": entry.pipeline_tag,
                "node_id": entry.node_id,
            }

    # -- accounting -------------------------------------------------------

    @staticmethod
    def _bytes(entries: List[TranslogEntry]) -> int:
        return sum(entry.estimated_bytes() for entry in entries)

    def active_bytes(self) -> int:
        return self._active_bytes

    def total_bytes(self) -> int:
        return self._flushed_bytes + self._active_bytes + self._quarantined_bytes

    def all_entries(self) -> List[TranslogEntry]:
        return list(self.flushed) + list(self.active)

    def committed_entries(self) -> List[TranslogEntry]:
        return [e for e in self.all_entries() if e.acked]

    def max_seq(self) -> int:
        return self._max_seq

    def find_op(self, op_id: str) -> Optional[TranslogEntry]:
        for entry in self.all_entries():
            if entry.op_id == op_id:
                return entry
        return None

    def find_doc(self, doc_id: str) -> List[TranslogEntry]:
        return [e for e in self.all_entries() if e.doc_id == doc_id]

    # -- mutation ---------------------------------------------------------

    def append(self, entry: TranslogEntry) -> TranslogEntry:
        if len(self.flushed) + len(self.active) >= self.max_total_entries:
            self.append_rejections += 1
            raise CapacityExceeded(
                "translog %s@%s total entry cap %d reached"
                % (self.shard_key, self.node_id, self.max_total_entries))
        size = entry.estimated_bytes()
        prospective = self.total_bytes() + size
        if prospective > self.max_total_bytes:
            self.append_rejections += 1
            raise CapacityExceeded(
                "translog %s@%s total byte cap %d exceeded"
                % (self.shard_key, self.node_id, self.max_total_bytes))
        self.active.append(entry)
        self._active_bytes += size
        self._max_seq = max(self._max_seq, entry.seq)
        if entry.acked:
            self._fold_into_view(entry)
        if (len(self.active) >= self.max_active_entries
                or self.active_bytes() >= self.max_active_bytes):
            self.roll()
        return entry

    def roll(self) -> int:
        if not self.active:
            return 0
        self.flushed.extend(self.active)
        self._flushed_bytes += self._active_bytes
        self._active_bytes = 0
        self.active = []
        self.rolls += 1
        return len(self.flushed)

    def quarantine_entry(self, entry: TranslogEntry) -> None:
        """Move a divergent/unacknowledged tail record out of the log."""
        size = entry.estimated_bytes()
        for bucket in (self.active, self.flushed):
            for index, candidate in enumerate(bucket):
                if candidate is entry or (
                    candidate.op_id == entry.op_id and candidate.seq == entry.seq
                    and candidate.node_id == entry.node_id
                ):
                    bucket.pop(index)
                    if bucket is self.active:
                        self._active_bytes = max(0, self._active_bytes - size)
                    else:
                        self._flushed_bytes = max(0, self._flushed_bytes - size)
                    self.quarantined.append(candidate)
                    self._quarantined_bytes += size
                    self.view = build_doc_view(self)
                    self._max_seq = max(
                        (e.seq for e in self.all_entries()), default=0)
                    return
        self.quarantined.append(entry)
        self._quarantined_bytes += size

    def replace_prefix(self, canonical: List[TranslogEntry]) -> None:
        """Replace the retained logical log with the reconciled canonical log."""
        quarantined_ops = {e.op_id for e in self.quarantined}
        for entry in self.all_entries():
            if entry.op_id not in {c.op_id for c in canonical}:
                if entry not in self.quarantined:
                    self.quarantined.append(entry)
        self.flushed = list(canonical)
        self.active = []
        self.rolls += 1
        _ = quarantined_ops
        self._flushed_bytes = self._bytes(canonical)
        self._active_bytes = 0
        self._max_seq = max((e.seq for e in canonical), default=0)
        self.view = build_doc_view(self)

    def usage(self) -> Dict[str, Any]:
        return {
            "shard_key": self.shard_key,
            "node_id": self.node_id,
            "active_entries": len(self.active),
            "flushed_entries": len(self.flushed),
            "total_entries": len(self.flushed) + len(self.active),
            "quarantined_entries": len(self.quarantined),
            "active_bytes": self.active_bytes(),
            "total_bytes": self.total_bytes(),
            "max_active_entries": self.max_active_entries,
            "max_active_bytes": self.max_active_bytes,
            "max_total_entries": self.max_total_entries,
            "max_total_bytes": self.max_total_bytes,
            "rolls": self.rolls,
            "append_rejections": self.append_rejections,
        }


@dataclass
class ReconcileResult:
    canonical: List[TranslogEntry]
    merged_from_old: List[TranslogEntry] = field(default_factory=list)
    quarantined: List[TranslogEntry] = field(default_factory=list)
    conflicts: List[Dict[str, Any]] = field(default_factory=list)
    op_versions: Dict[str, str] = field(default_factory=dict)

    @property
    def ok(self) -> bool:
        return not self.conflicts


def reconcile_logs(
    primary_log: Translog,
    old_primary_log: Optional[Translog] = None,
) -> ReconcileResult:
    """Merge two divergent translog lineages by external operation id.

    Rules:
    * An ``op_id`` with an acknowledged record contributes exactly one
      canonical commit.  Identical retries (same digest/version) deduplicate;
      conflicting payloads for one acknowledged op are a hard conflict and
      the caller must fail closed rather than serve two versions.
    * Unacknowledged tail records are quarantined -- they were never confirmed
      to a client and may be retried safely.
    * Canonical sequence numbers are re-assigned in deterministic order while
      the original commit coordinates remain on each entry for evidence.
    """
    logs = [primary_log]
    if old_primary_log is not None:
        logs.append(old_primary_log)

    acknowledged: Dict[str, TranslogEntry] = {}
    unacked: List[TranslogEntry] = []
    conflicts: List[Dict[str, Any]] = []

    for log in logs:
        for entry in log.all_entries():
            if not entry.acked:
                unacked.append(entry)
                continue
            existing = acknowledged.get(entry.op_id)
            if existing is None:
                acknowledged[entry.op_id] = entry
                continue
            same_commit = (
                existing.payload_digest == entry.payload_digest
                and existing.doc_version == entry.doc_version
            )
            if not same_commit:
                conflicts.append({
                    "op_id": entry.op_id,
                    "first": existing.to_dict(),
                    "second": entry.to_dict(),
                })
            # identical retry: keep the earliest acknowledged coordinate

    quarantined = list(unacked)
    canonical: List[TranslogEntry] = []
    op_versions: Dict[str, str] = {}
    ordered_ops = sorted(
        acknowledged.values(),
        key=lambda e: (e.ack_at_ms if e.ack_at_ms is not None else e.seq,
                       e.term, e.seq, e.op_id),
    )
    for new_seq, entry in enumerate(ordered_ops, start=1):
        canonical.append(TranslogEntry(
            term=entry.term,
            seq=new_seq,
            op_id=entry.op_id,
            doc_id=entry.doc_id,
            payload_digest=entry.payload_digest,
            doc_version=entry.doc_version,
            state_version=entry.state_version,
            node_id=entry.node_id,
            payload=entry.payload,
            acked=True,
            ack_at_ms=entry.ack_at_ms,
            pipeline_tag=entry.pipeline_tag,
        ))
        op_versions[entry.op_id] = entry.token

    merged_from_old = []
    if old_primary_log is not None:
        primary_ops = {e.op_id for e in primary_log.all_entries()}
        for entry in old_primary_log.committed_entries():
            if entry.op_id not in primary_ops:
                merged_from_old.append(entry)

    return ReconcileResult(
        canonical=canonical,
        merged_from_old=merged_from_old,
        quarantined=quarantined,
        conflicts=conflicts,
        op_versions=op_versions,
    )


def build_doc_view(log: Translog) -> Dict[str, Dict[str, Any]]:
    """Fold a translog into the latest committed document view."""
    view: Dict[str, Dict[str, Any]] = {}
    for entry in log.committed_entries():
        current = view.get(entry.doc_id)
        if current is None or (entry.term, entry.seq) >= (
            current["term"], current["seq"]
        ):
            view[entry.doc_id] = {
                "doc_id": entry.doc_id,
                "op_id": entry.op_id,
                "payload": entry.payload,
                "payload_digest": entry.payload_digest,
                "doc_version": entry.doc_version,
                "term": entry.term,
                "seq": entry.seq,
                "token": entry.token,
                "state_version": entry.state_version,
                "pipeline_tag": entry.pipeline_tag,
                "node_id": entry.node_id,
            }
    return view
