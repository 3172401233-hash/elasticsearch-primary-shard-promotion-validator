import json
import unittest

from shard_promotion_validator.scenario import (
    run_hardened_campaign, run_interleaving_matrix, run_legacy_campaign,
)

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


class HardenedCampaignTests(unittest.TestCase):
    def test_main_campaign_passes_all_invariants(self):
        campaign = run_hardened_campaign(7)
        self.assertTrue(
            campaign.passed,
            msg=json.dumps(campaign.violations, ensure_ascii=False, indent=2))
        self.assertEqual(campaign.violations, [])
        self.assertLessEqual(campaign.metrics["recovery_ms"], 5_000)
        for assertion, value in campaign.legacy_symptoms.items():
            self.assertTrue(value, msg=assertion)

    def test_every_check_is_green(self):
        campaign = run_hardened_campaign(42)
        failed = [c for c in campaign.checks if not c["passed"]]
        self.assertEqual(failed, [], msg=failed)

    def test_external_op_has_single_version_and_no_ack_loss(self):
        campaign = run_hardened_campaign(7)
        codes = set(campaign.codes())
        self.assertNotIn("EXTERNAL_OP_VERSION_DIVERGENCE", codes)
        self.assertNotIn("ACKED_DOCUMENT_LOST", codes)
        doc43_tokens = {
            token for probe in campaign.search_probes
            if probe["query_key"] == "doc:doc-43" and probe["served"]
            for token in probe["tokens"]
        }
        self.assertEqual(doc43_tokens, {"t1-s12-v2"})

    def test_unaffected_metrics_index_stable(self):
        campaign = run_hardened_campaign(7)
        metrics_check = next(
            c for c in campaign.checks if c["name"] == "unaffected_index_stable")
        self.assertTrue(metrics_check["passed"], metrics_check["detail"])
        metrics_acks = [a for a in campaign.client_acks
                        if str(a["op_id"]).startswith("METRIC-TRAFFIC")]
        self.assertGreaterEqual(len(metrics_acks), 10)

    def test_interleaving_matrix_all_seeds_within_budget(self):
        matrix = run_interleaving_matrix(count=12)
        self.assertTrue(matrix["passed"], msg=matrix["results"])
        self.assertLessEqual(matrix["max_recovery_ms"], 5_000)
        self.assertEqual(len(matrix["results"]), 12)
        for result in matrix["results"]:
            self.assertTrue(result["passed"], msg=result)
            self.assertEqual(result["violations"], [])


class LegacyReproductionTests(unittest.TestCase):
    def test_naive_engine_reproduces_every_headline_hazard(self):
        campaign = run_legacy_campaign(7)
        codes = set(campaign.codes())
        missing = REQUIRED_LEGACY_CODES - codes
        self.assertEqual(missing, set(), msg="missing hazard codes: %s" % missing)
        self.assertFalse(campaign.passed)
        for symptom, observed in campaign.legacy_symptoms.items():
            self.assertTrue(observed, msg="symptom not reproduced: %s" % symptom)

    def test_duplicate_external_op_has_two_version_tokens(self):
        campaign = run_legacy_campaign(7)
        divergence = next(
            v for v in campaign.violations
            if v["code"] == "EXTERNAL_OP_VERSION_DIVERGENCE")
        self.assertEqual(divergence["subject"], "EXT-1002")
        self.assertIn("t1-s12-v2", divergence["evidence"]["tokens"])
        self.assertIn("t2-s12-v2", divergence["evidence"]["tokens"])

    def test_search_polls_oscillate_across_generations(self):
        campaign = run_legacy_campaign(7)
        oscillation = [v for v in campaign.violations
                       if v["code"] == "SEARCH_RESULT_OSCILLATION"]
        self.assertTrue(oscillation)
        timeline = oscillation[0]["evidence"]["timeline"]
        nodes = {step["node"] for step in timeline}
        self.assertIn("node-a", nodes)
        self.assertIn("node-b", nodes)


if __name__ == "__main__":
    unittest.main()
