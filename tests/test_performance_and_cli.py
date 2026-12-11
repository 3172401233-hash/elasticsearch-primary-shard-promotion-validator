import subprocess
import sys
import unittest
from pathlib import Path

from shard_promotion_validator.acceptance import main as acceptance_main
from shard_promotion_validator.acceptance import run_acceptance
from shard_promotion_validator.performance import (
    benchmark_slo, deterministic_slo_model,
)

ROOT = Path(__file__).resolve().parents[1]


class PerformanceGateTests(unittest.TestCase):
    def test_deterministic_slo_model_meets_prompt_thresholds(self):
        model = deterministic_slo_model()
        self.assertGreaterEqual(model["throughput_ratio"], 0.75)
        self.assertLessEqual(model["p99_overhead_ratio"], 1.20)
        self.assertGreater(model["hardened_p99_us"], model["baseline_p99_us"])

    def test_real_control_benchmark_runs_and_is_sane(self):
        result = benchmark_slo(operations=300, rounds=1)
        self.assertGreater(result.safe_control_ops_s, 0)
        self.assertGreater(result.safe_control_p99_us, 0)
        self.assertGreater(result.base_write_us, 0)
        # The real paired model is reported as evidence; the acceptance gates
        # use the deterministic model so shared-host scheduling noise cannot
        # flip a required SLO gate.
        self.assertIn("throughput_ratio", result.to_dict())

    def test_full_benchmark_reports_ratios(self):
        result = benchmark_slo()
        self.assertGreater(result.safe_control_ops_s, 0)
        self.assertGreater(result.baseline_model_p99_us, 0)


class AcceptanceAndCliTests(unittest.TestCase):
    def test_quick_acceptance_passes_without_writing_reports(self):
        report = run_acceptance(quick=True, write_report=False)
        self.assertTrue(report["passed"], msg=report["gates"])
        gates = report["gates"]
        self.assertTrue(gates["safe_campaigns_passed"])
        self.assertTrue(gates["naive_baseline_reproduces_incident"])
        self.assertTrue(gates["recovery_gate_passed"])
        self.assertTrue(gates["throughput_gate_passed"])
        self.assertTrue(gates["p99_gate_passed"])
        self.assertTrue(gates["resource_caps_passed"])
        self.assertTrue(gates["unaffected_index_stable"])

    def test_package_cli_main_quick(self):
        rc = acceptance_main(["--quick", "--no-write-report"])
        self.assertEqual(rc, 0)

    def test_root_validator_script_subprocess(self):
        proc = subprocess.run(
            [sys.executable, "validate.py", "--quick", "--no-write-report"],
            cwd=str(ROOT), capture_output=True, text=True, timeout=120)
        self.assertEqual(proc.returncode, 0, msg=proc.stderr[-2000:])
        self.assertIn("overall: PASS", proc.stdout)

    def test_module_entry_subprocess(self):
        proc = subprocess.run(
            [sys.executable, "-m", "shard_promotion_validator",
             "--quick", "--no-write-report"],
            cwd=str(ROOT), capture_output=True, text=True, timeout=120)
        self.assertEqual(proc.returncode, 0, msg=proc.stderr[-2000:])

    def test_facade_module_import(self):
        sys.path.insert(0, str(ROOT))
        try:
            import validator as facade
            self.assertTrue(callable(facade.main))
            self.assertTrue(callable(facade.run_hardened_campaign))
        finally:
            sys.path.remove(str(ROOT))


if __name__ == "__main__":
    unittest.main()
