"""Elasticsearch primary-shard promotion validator.

Deterministic, standard-library-only offline validator and reference protocol
for generation-fenced primary promotion, delayed replica promotion, shard
relocation fencing and atomic mapping/alias/pipeline state binding.
"""

from .acceptance import main, run_acceptance
from .bounded import BoundedMap, BoundedQueue, CapacityExceeded, ResourceLimits
from .engine import FencedPromotionEngine, ShardInstance
from .legacy import LegacyPromotionEngine
from .model import (
    DecisionCode, Finding, ViolationCode, WriteRequest, WriteReceipt,
    SearchRequest, SearchResult, CampaignResult, ClusterStateSnapshot,
)
from .performance import PerformanceResult, SloLimits, benchmark_slo
from .scenario import (
    run_hardened_campaign, run_interleaving_matrix, run_legacy_campaign,
    run_naive_failure_demo,
)
from .validator import InvariantValidator, audit_result

__version__ = "1.0.0"
__all__ = [
    "main", "run_acceptance",
    "BoundedMap", "BoundedQueue", "CapacityExceeded", "ResourceLimits",
    "FencedPromotionEngine", "ShardInstance", "LegacyPromotionEngine",
    "DecisionCode", "Finding", "ViolationCode", "WriteRequest", "WriteReceipt",
    "SearchRequest", "SearchResult", "CampaignResult", "ClusterStateSnapshot",
    "PerformanceResult", "SloLimits", "benchmark_slo",
    "run_hardened_campaign", "run_interleaving_matrix", "run_legacy_campaign",
    "run_naive_failure_demo",
    "InvariantValidator", "audit_result", "__version__",
]
