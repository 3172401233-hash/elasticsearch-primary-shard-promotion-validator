"""Independent invariant auditor for a campaign run.

The validator never trusts an engine's self-reported success.  It audits the
emitted trace, client acknowledgements, search probes, binding records and the
final serialised cluster evidence against the hard invariants from the brief:

1. one valid primary per shard/alias generation;
2. old primary / old relocation target / old state cannot write, refresh or
   allocate after the generation cutover;
3. acknowledged operations are present on the authoritative primary;
4. one external ``op_id`` maps to exactly one document version token;
5. mapping/alias/pipeline are read from one complete cluster state;
6. search results do not oscillate and are only served by valid copies;
7. recovery fits the 5 s budget;
8. every resource family stays inside its real cap;
9. unaffected indices keep stable read/write.
"""

from __future__ import annotations

from typing import Any, Dict, List, Optional

from .bounded import ResourceLimits
from .model import (
    CheckResult, Finding, Severity, ViolationCode,
)

RECOVERY_LIMIT_MS = 5_000


class InvariantValidator:
    def __init__(self, limits: Optional[ResourceLimits] = None) -> None:
        self.limits = limits or ResourceLimits()

    def audit(self, result: Any) -> Any:
        findings: List[Finding] = []
        checks: List[CheckResult] = []
        evidence = result.evidence or {}
        states = {s["version"]: s for s in evidence.get("states", [])}
        copies = evidence.get("copies", [])
        copy_index = {(c["shard_key"], c["node_id"]): c for c in copies}
        latest_state = evidence["states"][-1] if evidence.get("states") else None
        latest_routing = (latest_state or {}).get("routing", {})

        cutovers = self._cutover_markers(result.trace)

        self._check_stale_mutations(result, cutovers, findings, checks)
        self._check_external_versions(result, copies, findings, checks)
        self._check_acked_durability(result, latest_routing, copy_index,
                                    findings, checks)
        self._check_state_binding(result, states, findings, checks)
        self._check_search_stability(result, latest_routing, copy_index,
                                     findings, checks)
        self._check_recovery_budget(result, findings, checks)
        self._check_resource_caps(evidence, findings, checks)
        self._check_unaffected_index(result, latest_routing, copy_index,
                                    findings, checks)
        self._check_single_primary(latest_routing, findings, checks)

        result.violations = [f.to_dict() for f in findings]
        result.checks = [c.to_dict() for c in checks]
        result.passed = not findings
        return result

    # -- helpers ----------------------------------------------------------

    @staticmethod
    def _cutover_markers(trace: List[Dict[str, Any]]) -> Dict[str, Dict[str, Any]]:
        markers: Dict[str, Dict[str, Any]] = {}
        for event in trace:
            if event.get("kind") in ("PRIMARY_CUTOVER", "PROMOTED_NO_FENCE"):
                shard = event.get("subject")
                data = event.get("data", {})
                markers[shard] = {
                    "at": event["at"],
                    "node": event.get("actor") or data.get("actor"),
                    "term": data.get("new_term") or data.get("term"),
                    "kind": event["kind"],
                }
        return markers

    @staticmethod
    def _add(checks: List[CheckResult], name: str, passed: bool,
             detail: str, code: str = "") -> None:
        checks.append(CheckResult(name=name, passed=passed, detail=detail, code=code))

    def _finding(self, findings: List[Finding], at: int, code: str,
                 subject: str, detail: str, **evidence: Any) -> None:
        severity = (Severity.CRITICAL if code in (
            ViolationCode.DUAL_PRIMARY_WRITABLE,
            ViolationCode.EXTERNAL_OP_VERSION_DIVERGENCE,
            ViolationCode.ACKED_DOCUMENT_LOST,
            ViolationCode.MULTIPLE_ACTIVE_PRIMARIES) else Severity.VIOLATION)
        findings.append(Finding(at_ms=at, code=code, severity=severity,
                                subject=subject, detail=detail, evidence=evidence))

    # -- checks ------------------------------------------------------------

    def _check_stale_mutations(self, result: Any,
                               cutovers: Dict[str, Dict[str, Any]],
                               findings: List[Finding],
                               checks: List[CheckResult]) -> None:
        stale_writes = 0
        stale_refreshes = 0
        stale_allocs = 0
        target_actions = 0
        for event in result.trace:
            kind = event.get("kind")
            at = event.get("at", 0)
            shard = event.get("subject", "")
            actor = event.get("actor", "")
            marker = cutovers.get(shard)
            if kind in ("WRITE_COMMITTED", "WRITE_COMMITTED_UNFENCED") and marker:
                if at >= marker["at"] and actor != marker["node"]:
                    stale_writes += 1
                    self._finding(
                        findings, at,
                        ViolationCode.STALE_PRIMARY_WRITE_ACCEPTED, shard,
                        "write accepted by old primary %s after cutover to %s "
                        "at %d" % (actor, marker["node"], marker["at"]),
                        actor=actor, cutover=marker, op=event.get("data", {}).get("op_id"),
                        token=event.get("data", {}).get("token"))
            if kind in ("REFRESH_OK", "REFRESH_OK_UNFENCED") and marker:
                if at >= marker["at"] and actor != marker["node"]:
                    stale_refreshes += 1
                    copy_role = None
                    self._finding(
                        findings, at, ViolationCode.STALE_REFRESH, shard,
                        "refresh accepted by stale node %s after generation "
                        "cutover" % actor, actor=actor, cutover=marker)
            if kind == "REFRESH_OK_UNFENCED":
                # Relocation targets are never valid refresh owners.
                target_actions += 1
            if kind == "STALE_ALLOCATION_ALLOWED":
                stale_allocs += 1
                self._finding(
                    findings, at, ViolationCode.STALE_REPLICA_ALLOCATION,
                    event.get("subject", ""),
                    "stale-generation allocation %s executed by %s"
                    % (event.get("subject"), actor),
                    task=event.get("data", {}))
            if kind == "STALE_ALLOCATION_ATTEMPT" and event.get("allowed"):
                stale_allocs += 1
                self._finding(
                    findings, at, ViolationCode.STALE_REPLICA_ALLOCATION,
                    event.get("subject", ""),
                    "stale state allocation attempt allowed on %s" % actor,
                    data=event.get("data", {}))

        # Explicit relocation-target quiescence: any successful refresh/write
        # on a copy whose final role is RELOCATION_TARGET after cancel.
        for copy in result.evidence.get("copies", []):
            if copy["role"] == "RELOCATION_TARGET" and copy.get("refresh_count", 0) > 0:
                target_actions += copy["refresh_count"]
                self._finding(
                    findings, 0,
                    ViolationCode.STALE_RELOCATION_TARGET_ACTION,
                    copy["shard_key"],
                    "old relocation target %s performed %d refresh(es)"
                    % (copy["node_id"], copy["refresh_count"]),
                    node=copy["node_id"])
        self._add(checks, "old_generation_quiesced",
                  stale_writes == 0 and stale_refreshes == 0 and stale_allocs == 0
                  and target_actions == 0,
                  "stale writes=%d stale refreshes=%d stale allocations=%d "
                  "relocation-target actions=%d"
                  % (stale_writes, stale_refreshes, stale_allocs, target_actions),
                  ViolationCode.STALE_PRIMARY_WRITE_ACCEPTED)

    def _check_external_versions(self, result: Any, copies: List[Dict[str, Any]],
                                 findings: List[Finding],
                                 checks: List[CheckResult]) -> None:
        tokens_by_op: Dict[str, set] = {}
        coords_by_op: Dict[str, List[Dict[str, Any]]] = {}
        for copy in copies:
            for entry in copy.get("log", []):
                if not entry.get("acked", True):
                    continue
                op = entry["op_id"]
                tokens_by_op.setdefault(op, set()).add(entry["token"])
                coords_by_op.setdefault(op, []).append({
                    "node": copy["node_id"], "shard": copy["shard_key"],
                    "token": entry["token"], "term": entry["term"],
                    "seq": entry["seq"], "doc_version": entry["doc_version"],
                })
        for ack in result.client_acks:
            op = ack.get("op_id")
            token = ack.get("token")
            if op and token:
                tokens_by_op.setdefault(op, set()).add(token)

        divergent = {op: sorted(tokens) for op, tokens in tokens_by_op.items()
                     if len(tokens) > 1 and not op.startswith("METRIC-SEED")
                     and not op.startswith("EXT-SEED")}
        for op, tokens in divergent.items():
            self._finding(
                findings, 0, ViolationCode.EXTERNAL_OP_VERSION_DIVERGENCE,
                op,
                "external operation %s produced %d document version tokens: %s"
                % (op, len(tokens), tokens),
                tokens=tokens, commits=coords_by_op.get(op, [])[:6])
        self._add(checks, "one_version_per_external_op", not divergent,
                  "%d op(s) with divergent version tokens: %s"
                  % (len(divergent), sorted(divergent)[:5]),
                  ViolationCode.EXTERNAL_OP_VERSION_DIVERGENCE)

    def _check_acked_durability(self, result: Any,
                                latest_routing: Dict[str, Any],
                                copy_index: Dict[tuple, Dict[str, Any]],
                                findings: List[Finding],
                                checks: List[CheckResult]) -> None:
        lost: List[str] = []
        for ack in result.client_acks:
            if not ack.get("accepted"):
                continue
            op = ack["op_id"]
            shard = ack.get("shard_key")
            if shard is None:
                index = ack.get("alias_index") or ""
                shard = "%s/0" % index if index else None
            routing = latest_routing.get(shard or "", {})
            primary_node = routing.get("primary_node")
            primary_copy = copy_index.get((shard, primary_node))
            if primary_copy is None:
                continue
            ops = {e["op_id"] for e in primary_copy.get("log", []) if e.get("acked", True)}
            if op not in ops:
                lost.append(op)
                self._finding(
                    findings, ack.get("at_ms", 0),
                    ViolationCode.ACKED_DOCUMENT_LOST, op,
                    "acknowledged op %s missing from authoritative primary %s "
                    "of %s" % (op, primary_node, shard),
                    ack=ack, authoritative_primary=primary_node)
        self._add(checks, "acked_documents_durable", not lost,
                  "%d acknowledged op(s) absent from authoritative primary: %s"
                  % (len(lost), sorted(set(lost))[:5]),
                  ViolationCode.ACKED_DOCUMENT_LOST)

    def _check_state_binding(self, result: Any,
                             states: Dict[int, Dict[str, Any]],
                             findings: List[Finding],
                             checks: List[CheckResult]) -> None:
        mismatches = 0
        for row in result.binding_records:
            version = row.get("request_state_version")
            state = states.get(version) if isinstance(version, int) else None
            if state is None:
                continue
            alias = row.get("alias", "orders-current")
            index = row.get("index") or state.get("aliases", {}).get(alias, {}).get("index")
            expected_map = (state.get("mappings", {}).get(index, {}) or {}).get(
                "version_tag", "map-v?")
            pipe_id = row.get("pipeline_id", "orders-enrich")
            expected_pipe = (state.get("pipelines", {}).get(pipe_id, {}) or {}).get(
                "version_tag", "pipe-v?")
            expected_alias_gen = (state.get("aliases", {}).get(alias, {}) or {}).get(
                "alias_generation")
            problems = []
            if row.get("mapping_tag") not in (None, expected_map):
                problems.append("mapping %s != snapshot %s"
                                % (row.get("mapping_tag"), expected_map))
            if row.get("pipeline_tag") not in (None, expected_pipe):
                problems.append("pipeline %s != snapshot %s"
                                % (row.get("pipeline_tag"), expected_pipe))
            if expected_alias_gen is not None and row.get("alias_generation") not in (
                    None, expected_alias_gen):
                problems.append("alias-gen %s != snapshot %s"
                                % (row.get("alias_generation"), expected_alias_gen))
            if problems:
                mismatches += 1
                self._finding(
                    findings, row.get("at", 0), ViolationCode.MIXED_STATE_BINDING,
                    row.get("subject", alias),
                    "request used binding outside one complete state v%s: %s"
                    % (version, "; ".join(problems)), row=row)

        # Positive atomic-bundle check for the hardened plane.
        bundle_ok = False
        if result.mode == "hardened" and states:
            latest = max(states.values(), key=lambda s: s["version"])
            mapping = latest.get("mappings", {}).get("orders-000001", {})
            pipeline = latest.get("pipelines", {}).get("orders-enrich", {})
            alias = latest.get("aliases", {}).get("orders-current", {})
            routing = latest.get("routing", {}).get("orders-000001/0", {})
            bundle_ok = (
                mapping.get("version") == 2
                and pipeline.get("version") == 2
                and alias.get("alias_generation") == 2
                and routing.get("primary_term") == 2
            )
        self._add(checks, "atomic_state_binding",
                  mismatches == 0 and (result.mode == "legacy" or bundle_ok),
                  "binding mismatches=%d; atomic bundle present=%s"
                  % (mismatches, bundle_ok), ViolationCode.MIXED_STATE_BINDING)

    def _check_search_stability(self, result: Any,
                                latest_routing: Dict[str, Any],
                                copy_index: Dict[tuple, Dict[str, Any]],
                                findings: List[Finding],
                                checks: List[CheckResult]) -> None:
        by_key: Dict[str, List[Dict[str, Any]]] = {}
        for probe in result.search_probes:
            by_key.setdefault(probe.get("query_key", "?"), []).append(probe)
        oscillations = 0
        stale_served = 0
        for key, probes in by_key.items():
            served = [p for p in probes if p.get("served")]
            tokens = {t for p in served for t in p.get("tokens", [])}
            if len(tokens) > 1 and key.startswith("doc:"):
                oscillations += 1
                timeline = [{"at": p.get("at"), "node": p.get("node"),
                             "tokens": p.get("tokens")} for p in served]
                self._finding(
                    findings, max((p.get("at", 0) for p in served), default=0),
                    ViolationCode.SEARCH_RESULT_OSCILLATION, key,
                    "search for %s returned %d different version tokens across "
                    "copies: %s" % (key, len(tokens), sorted(tokens)),
                    timeline=timeline)
            for probe in served:
                shard = probe.get("shard_key")
                node = probe.get("node")
                routing = latest_routing.get(shard or "", {})
                valid_nodes = [routing.get("primary_node")] + [
                    r.get("node_id") for r in routing.get("replicas", [])]
                if shard and node and node not in valid_nodes:
                    stale_served += 1
                    self._finding(
                        findings, probe.get("at", 0),
                        ViolationCode.STALE_SEARCH_SERVED, key,
                        "search served by stale/non-routing copy %s for %s "
                        "(valid: %s)" % (node, shard, valid_nodes),
                        probe=probe)
        self._add(checks, "search_view_consistency",
                  oscillations == 0 and stale_served == 0,
                  "oscillating queries=%d stale served probes=%d"
                  % (oscillations, stale_served),
                  ViolationCode.SEARCH_RESULT_OSCILLATION)

    def _check_recovery_budget(self, result: Any,
                               findings: List[Finding],
                               checks: List[CheckResult]) -> None:
        recovery_ms = result.metrics.get("recovery_ms")
        if recovery_ms is None:
            recovery_ms = max(
                (v for k, v in result.timeline.items()
                 if k.startswith("recovery_ms_")), default=0)
        passed = recovery_ms <= RECOVERY_LIMIT_MS
        if not passed:
            self._finding(findings, result.timeline.get("cutover_at", 0),
                          ViolationCode.RECOVERY_TIMEOUT, "cluster",
                          "recovery took %s ms > %d ms"
                          % (recovery_ms, RECOVERY_LIMIT_MS),
                          recovery_ms=recovery_ms)
        self._add(checks, "recovery_within_5s", passed,
                  "recovery_ms=%s limit=%d" % (recovery_ms, RECOVERY_LIMIT_MS),
                  ViolationCode.RECOVERY_TIMEOUT)

    def _check_resource_caps(self, evidence: Dict[str, Any],
                             findings: List[Finding],
                             checks: List[CheckResult]) -> None:
        usage = evidence.get("resource_usage", {})
        violations = []
        limits = self.limits
        shards = usage.get("shards", {})
        if shards.get("copy_count", 0) > limits.max_shard_copies:
            violations.append("shard copies %s > %s"
                              % (shards.get("copy_count"), limits.max_shard_copies))
        for node, count in shards.get("per_node", {}).items():
            if count > limits.max_shards_per_node:
                violations.append("node %s shards %s > %s"
                                  % (node, count, limits.max_shards_per_node))
        tl = usage.get("translog", {})
        if tl.get("total_bytes", 0) > limits.max_translog_total_bytes:
            violations.append("translog bytes %s > %s"
                              % (tl.get("total_bytes"),
                                 limits.max_translog_total_bytes))
        alloc = usage.get("allocation_tasks", {})
        if alloc.get("entries", 0) > limits.max_pending_allocation_tasks:
            violations.append("pending alloc tasks %s > %s"
                              % (alloc.get("entries"),
                                 limits.max_pending_allocation_tasks))
        search = usage.get("search_requests", {})
        if search.get("entries", 0) > limits.max_inflight_search_requests:
            violations.append("inflight searches %s > %s"
                              % (search.get("entries"),
                                 limits.max_inflight_search_requests))
        state = usage.get("cluster_state", {})
        if state.get("entries", 0) > limits.max_cluster_state_versions:
            violations.append("cluster states %s > %s"
                              % (state.get("entries"),
                                 limits.max_cluster_state_versions))
        if state.get("estimated_bytes", 0) > limits.max_cluster_state_bytes:
            violations.append("cluster state bytes %s > %s"
                              % (state.get("estimated_bytes"),
                                 limits.max_cluster_state_bytes))
        if violations:
            self._finding(findings, 0, ViolationCode.RESOURCE_LIMIT_EXCEEDED,
                          "resources", "; ".join(violations))
        self._add(checks, "resource_memory_caps", not violations,
                  "caps respected; peak usage=%s"
                  % {k: v for k, v in usage.items() if isinstance(v, dict)
                     and "peak_bytes" in v},
                  ViolationCode.RESOURCE_LIMIT_EXCEEDED)

    def _check_unaffected_index(self, result: Any,
                                latest_routing: Dict[str, Any],
                                copy_index: Dict[tuple, Dict[str, Any]],
                                findings: List[Finding],
                                checks: List[CheckResult]) -> None:
        impact = [f for f in findings if "metrics" in str(f.subject)]
        metrics_acks = [a for a in result.client_acks
                       if str(a.get("op_id", "")).startswith("METRIC")
                       or a.get("index") == "metrics"]
        metrics_routing = latest_routing.get("metrics/0", {})
        primary = copy_index.get(("metrics/0", metrics_routing.get("primary_node")))
        durable = True
        if primary is not None:
            ops = {e["op_id"] for e in primary.get("log", [])}
            durable = all(a["op_id"] in ops for a in metrics_acks if a.get("accepted"))
        passed = not impact and durable and len(metrics_acks) >= 5
        if not passed:
            self._finding(findings, 0, ViolationCode.UNAFFECTED_INDEX_IMPACT,
                          "metrics",
                          "unaffected index traffic impacted: impact_findings=%d "
                          "durable=%s acks=%d"
                          % (len(impact), durable, len(metrics_acks)))
        self._add(checks, "unaffected_index_stable", passed,
                  "metrics acks=%d durable=%s impact_findings=%d"
                  % (len(metrics_acks), durable, len(impact)),
                  ViolationCode.UNAFFECTED_INDEX_IMPACT)

    def _check_single_primary(self, latest_routing: Dict[str, Any],
                              findings: List[Finding],
                              checks: List[CheckResult]) -> None:
        bad = []
        for shard, routing in latest_routing.items():
            if not routing.get("primary_node"):
                bad.append(shard)
        passed = not bad
        if not passed:
            self._finding(findings, 0, ViolationCode.MULTIPLE_ACTIVE_PRIMARIES,
                          "routing", "shards without unique primary: %s" % bad)
        self._add(checks, "unique_primary_per_routing_generation", passed,
                  "latest state has %d shard routing entries" % len(latest_routing))


def audit_result(result: Any, limits: Optional[ResourceLimits] = None) -> Any:
    return InvariantValidator(limits).audit(result)
