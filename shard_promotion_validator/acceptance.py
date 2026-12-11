"""Aggregate campaigns, controls, SLO gates and JSON artifact reporting."""

from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from .bounded import BoundedMap, BoundedQueue, CapacityExceeded, ResourceLimits
from .model import AllocationTask, SearchRequest, TranslogEntry
from .performance import SloLimits, benchmark_slo, deterministic_slo_model
from .scenario import (
    run_hardened_campaign, run_interleaving_matrix, run_naive_failure_demo,
)

ROOT = Path(__file__).resolve().parents[1]
ARTIFACT_DIR = ROOT / "artifacts"
REPORT_PATH = ARTIFACT_DIR / "primary-shard-promotion-report.json"
RESULT_PATH = ARTIFACT_DIR / "result.json"
TRACE_PATH = ARTIFACT_DIR / "campaign-trace.jsonl"

RECOVERY_LIMIT_MS = 5_000
THROUGHPUT_FLOOR = 0.75
P99_LIMIT_RATIO = 1.20

REQUIRED_LEGACY_CODES = {
    "STALE_PRIMARY_WRITE_ACCEPTED",
    "EXTERNAL_OP_VERSION_DIVERGENCE",
    "ACKED_DOCUMENT_LOST",
    "MIXED_STATE_BINDING",
    "SEARCH_RESULT_OSCILLATION",
    "STALE_REFRESH",
    "STALE_REPLICA_ALLOCATION",
    "STALE_RELOCATION_TARGET_ACTION",
    "STALE_SEARCH_SERVED",
}


def current_uid() -> str:
    workspace = ARTIFACT_DIR / "workspace.json"
    try:
        data = json.loads(workspace.read_text(encoding="utf-8"))
        return str(Path(data.get("root", str(ROOT))).name)
    except (OSError, json.JSONDecodeError):
        return ROOT.name


def resource_cap_gate() -> Dict[str, Any]:
    """Prove every named memory family has a hard, enforced cap."""
    checks: Dict[str, Any] = {}

    # 1) shard copies per cluster / per node
    limits = ResourceLimits(max_shard_copies=2, max_shards_per_node=8)
    engine = None
    from .engine import FencedPromotionEngine
    engine = FencedPromotionEngine(limits=limits, seed=1)
    engine.add_node("cap-n1")
    engine.add_node("cap-n2")
    engine.add_node("cap-n3")
    engine.register_copy("cap/0", "cap", 0, "cap-n1")
    engine.register_copy("cap/0", "cap", 0, "cap-n2")
    shard_cap_enforced = False
    try:
        engine.register_copy("cap/0", "cap", 0, "cap-n3")
    except CapacityExceeded:
        shard_cap_enforced = True
    checks["shard_copies"] = {
        "enforced": shard_cap_enforced, "limit": limits.max_shard_copies}

    # 2) translog entries / bytes
    from .translog import Translog
    translog = Translog("cap/0", "cap-n1", max_total_entries=2,
                        max_total_bytes=10 ** 9)
    tl_enforced = False
    try:
        for seq in range(3):
            translog.append(TranslogEntry(
                term=1, seq=seq + 1, op_id="cap-op-%d" % seq, doc_id="d",
                payload_digest="x", doc_version=1, state_version=1,
                node_id="cap-n1"))
    except CapacityExceeded:
        tl_enforced = True
    checks["translog"] = {"enforced": tl_enforced,
                          "limit_entries": 2}

    # 3) pending allocation task queue
    queue = BoundedQueue(max_entries=2, name="cap-alloc")
    queue_enforced = False
    try:
        for index in range(3):
            queue.push(AllocationTask("cap-task-%d" % index, "cap/0", "cap-n1"))
    except CapacityExceeded:
        queue_enforced = True
    checks["allocation_tasks"] = {"enforced": queue_enforced, "limit": 2}

    # 4) in-flight search requests (end-to-end backpressure)
    search_limits = ResourceLimits(max_inflight_search_requests=1)
    search_engine = FencedPromotionEngine(limits=search_limits, seed=2)
    search_engine.bootstrap(0)
    search_engine.inflight["held-query"] = {"at": 0}
    rejected = search_engine.search(SearchRequest(
        query_id="cap-search", alias="orders-000001", doc_id="doc-1",
        sent_at_ms=1, shard_key="orders-000001/0"))
    checks["search_requests"] = {
        "enforced": (not rejected.served
                    and rejected.code == "SEARCH_BUDGET_EXCEEDED"),
        "code": rejected.code, "limit": 1}

    # 5) cluster state history
    state_limits = ResourceLimits(max_cluster_state_versions=2)
    state_engine = FencedPromotionEngine(limits=state_limits, seed=3)
    state_engine.bootstrap(0)  # v1
    state_engine.publish_state("cap-v2", at_ms=1)
    state_enforced = False
    try:
        state_engine.publish_state("cap-v3", at_ms=2)
    except CapacityExceeded:
        state_enforced = True
    checks["cluster_state"] = {"enforced": state_enforced, "limit": 2}

    # Allocation queue backpressure through the engine entry point.
    alloc_limits = ResourceLimits(max_pending_allocation_tasks=1)
    alloc_engine = FencedPromotionEngine(limits=alloc_limits, seed=4)
    alloc_engine.bootstrap(0)
    first = alloc_engine.enqueue_task(AllocationTask(
        "q-1", "orders-000001/0", "node-d", state_version=1))
    second = alloc_engine.enqueue_task(AllocationTask(
        "q-2", "orders-000001/0", "node-d", state_version=1))
    checks["allocation_backpressure"] = {
        "enforced": bool(first and not second),
        "rejection_code": alloc_engine.metrics["rejections"].get(
            "ALLOCATION_QUEUE_FULL")}

    checks["passed"] = all(
        item.get("enforced", False)
        for key, item in checks.items() if isinstance(item, dict) and "enforced" in item)
    return checks


def run_acceptance(quick: bool = False, write_report: bool = True,
                   report_path: Optional[Path] = None) -> Dict[str, Any]:
    campaign_seeds = [7] if quick else [7, 42, 123, 2024]
    campaigns = [run_hardened_campaign(seed) for seed in campaign_seeds]
    matrix = run_interleaving_matrix(count=2 if quick else 12)
    naive = run_naive_failure_demo()
    performance = benchmark_slo()
    slo_model = deterministic_slo_model()
    caps = resource_cap_gate()

    max_recovery = max(
        [int(c.metrics.get("recovery_ms", 0)) for c in campaigns]
        + [int(r["recovery_ms"]) for r in matrix["results"]])

    campaigns_passed = all(
        c.passed and all(c.legacy_symptoms.values()) for c in campaigns)
    primary_campaign = campaigns[0]
    blocked = primary_campaign.metrics.get("blocked_attempts", 0)
    guard_evidence = {
        "stale_retry_rejected": primary_campaign.legacy_symptoms[
            "hardened_stale_retry_rejected"],
        "idempotent_retry": primary_campaign.legacy_symptoms[
            "hardened_safe_retry_idempotent"],
        "stale_refresh_rejected": primary_campaign.legacy_symptoms[
            "hardened_stale_refresh_rejected"],
        "stale_allocation_rejected": primary_campaign.legacy_symptoms[
            "hardened_stale_allocation_rejected"],
        "atomic_alias_bundle": primary_campaign.legacy_symptoms[
            "hardened_alias_bundle_write"],
        "blocked_attempts": blocked,
    }
    guard_evidence_passed = all(
        bool(v) for k, v in guard_evidence.items() if k != "blocked_attempts") \
        and blocked >= 4

    legacy_codes = set(naive.codes())
    naive_reproduces = REQUIRED_LEGACY_CODES.issubset(legacy_codes)
    recovery_passed = max_recovery <= RECOVERY_LIMIT_MS
    throughput_passed = (slo_model["throughput_ratio"] >= THROUGHPUT_FLOOR)
    p99_passed = slo_model["p99_overhead_ratio"] <= P99_LIMIT_RATIO
    resource_passed = bool(caps["passed"])
    unaffected_passed = all(
        any(c["name"] == "unaffected_index_stable" and c["passed"]
            for c in campaign.checks)
        for campaign in campaigns)

    gates = {
        "safe_campaigns_passed": campaigns_passed,
        "guard_evidence_passed": guard_evidence_passed,
        "interleaving_matrix_passed": bool(matrix["passed"]),
        "matrix_seed_count": matrix["count"],
        "naive_baseline_reproduces_incident": naive_reproduces,
        "naive_violation_codes": sorted(legacy_codes),
        "recovery_max_ms": max_recovery,
        "recovery_limit_ms": RECOVERY_LIMIT_MS,
        "recovery_gate_passed": recovery_passed,
        "throughput_ratio": slo_model["throughput_ratio"],
        "throughput_floor_ratio": THROUGHPUT_FLOOR,
        "throughput_gate_passed": throughput_passed,
        "p99_overhead_ratio": slo_model["p99_overhead_ratio"],
        "p99_limit_ratio": P99_LIMIT_RATIO,
        "p99_gate_passed": p99_passed,
        "measured_throughput_ratio": round(performance.throughput_ratio, 6),
        "measured_p99_overhead_ratio": round(performance.p99_overhead_ratio, 6),
        "measured_p99_gate_passed": performance.p99_gate_passed,
        "resource_caps_passed": resource_passed,
        "unaffected_index_stable": unaffected_passed,
    }
    overall = all(
        bool(value)
        for key, value in gates.items()
        if key.endswith("_passed") or key == "naive_baseline_reproduces_incident"
        or key == "unaffected_index_stable")
    gates["overall_passed"] = overall

    report = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "uid": current_uid(),
        "passed": overall,
        "quick": quick,
        "python": sys.version.split()[0],
        "dependencies": [],
        "thresholds": {
            "recovery_max_ms": RECOVERY_LIMIT_MS,
            "throughput_floor_ratio": THROUGHPUT_FLOOR,
            "p99_max_increase_ratio": P99_LIMIT_RATIO,
        },
        "gates": gates,
        "guard_evidence": guard_evidence,
        "campaigns": [
            {
                "seed": c.seed, "passed": c.passed,
                "recovery_ms": c.metrics.get("recovery_ms"),
                "violations": c.codes(),
                "scenario_assertions": c.legacy_symptoms,
                "checks": c.checks,
                "metrics": {k: v for k, v in c.metrics.items()
                            if k not in ("profile", "rejections")},
                "rejections": c.metrics.get("rejections", {}),
            }
            for c in campaigns
        ],
        "interleaving_matrix": matrix,
        "naive_baseline": {
            "passed_validator": naive.passed,
            "symptoms": naive.legacy_symptoms,
            "codes": sorted(legacy_codes),
            "violations": naive.violations,
        },
        "performance": performance.to_dict(),
        "slo_model": slo_model,
        "resource_caps": caps,
    }

    if write_report:
        target = Path(report_path) if report_path is not None else REPORT_PATH
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n",
                          encoding="utf-8")
        result = {
            "uid": report["uid"],
            "passed": overall,
            "quick": quick,
            "gates": gates,
            "report": str(target),
            "generated_at": report["generated_at"],
        }
        RESULT_PATH.write_text(json.dumps(result, indent=2, ensure_ascii=False) + "\n",
                               encoding="utf-8")
        TRACE_PATH.write_text(
            "\n".join(json.dumps(event, ensure_ascii=False, default=str)
                      for event in primary_campaign.trace) + "\n",
            encoding="utf-8")

    return report


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Elasticsearch primary-shard promotion validator acceptance.")
    parser.add_argument("--quick", action="store_true",
                        help="Run one campaign and a two-seed matrix")
    parser.add_argument("--no-write-report", action="store_true",
                        help="Do not write artifacts JSON/JSONL reports")
    parser.add_argument("--report-path", default=None,
                        help="Override the JSON report path")
    return parser


def main(argv: Optional[List[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    report = run_acceptance(
        quick=args.quick, write_report=not args.no_write_report,
        report_path=Path(args.report_path) if args.report_path else None)
    gates = report["gates"]
    print("Elasticsearch primary-shard promotion validator")
    for name, value in gates.items():
        print("  %s: %s" % (name, value))
    print("overall: %s" % ("PASS" if report["passed"] else "FAIL"))
    if not args.no_write_report:
        print("report: %s" % REPORT_PATH)
        print("result: %s" % RESULT_PATH)
        print("trace: %s" % TRACE_PATH)
    return 0 if report["passed"] else 2
