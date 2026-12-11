#!/usr/bin/env python3
"""Convenience facade for the Elasticsearch primary-shard promotion validator.

The canonical implementation lives in the ``shard_promotion_validator``
package; this module re-exports the public API so both
``import validator`` and ``from shard_promotion_validator import ...`` work.
"""

from shard_promotion_validator import (  # noqa: F401
    CampaignResult,
    CapacityExceeded,
    DecisionCode,
    FencedPromotionEngine,
    InvariantValidator,
    LegacyPromotionEngine,
    ResourceLimits,
    SearchRequest,
    ViolationCode,
    WriteRequest,
    audit_result,
    benchmark_slo,
    main,
    run_acceptance,
    run_hardened_campaign,
    run_interleaving_matrix,
    run_legacy_campaign,
    run_naive_failure_demo,
)

__all__ = [
    "main", "run_acceptance", "InvariantValidator", "audit_result",
    "FencedPromotionEngine", "LegacyPromotionEngine", "ResourceLimits",
    "CapacityExceeded", "DecisionCode", "ViolationCode", "WriteRequest",
    "SearchRequest", "CampaignResult", "benchmark_slo",
    "run_hardened_campaign", "run_legacy_campaign",
    "run_interleaving_matrix", "run_naive_failure_demo",
]


if __name__ == "__main__":
    raise SystemExit(main())
