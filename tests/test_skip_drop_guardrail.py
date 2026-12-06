"""Unit tests for skip_drop_guardrail sequential LogSumExp SPRT and empty bucket safety."""

from __future__ import annotations

import math
import tempfile
import unittest
from pathlib import Path

from audio_ab_sentinel.ab_policy_versioner import (
    AbPolicyService,
    AllocationQuota,
    EffectiveWindow,
    LayerPolicySpec,
)
from audio_ab_sentinel.core import SentinelSqliteStore
from audio_ab_sentinel.cuped_variance_est.contracts import (
    CupedCovariateStats,
    CupedExperimentDelta,
    CupedFenceReport,
)
from audio_ab_sentinel.skip_drop_guardrail import BucketTelemetryCounts, GuardrailService


def _policy(tmpdir: str):
    store = SentinelSqliteStore(Path(tmpdir) / "guard.sqlite3")
    svc = AbPolicyService(store)
    spec = LayerPolicySpec(
        policy_id="pol-guard",
        channel_domain="audiobook_main_feed",
        schema_tag="audio-ab-v1.8",
        domain_salt="salt",
        total_slots=10_000,
        effective_window=EffectiveWindow(1_000_000, 2_000_000),
        allocations=(
            AllocationQuota("exp_ctrl", 0.5, is_control=True),
            AllocationQuota("exp_treat", 0.25),
            AllocationQuota("exp_empty", 0.25),
        ),
        guardrail_thresholds={
            "max_skip_rate_lift": 0.035,
            "min_completion_delta": -0.025,
            "max_complaint_rate": 0.008,
            "sprt_upper_log_odds": 3.5,
            "min_exposures_for_decision": 50,
        },
    )
    d = svc.register_draft(spec)
    pol = svc.activate(d.policy_id, expected_lock_version=1).activated_policy
    return store, pol


def _cuped(delta_treat: float = 0.0) -> CupedFenceReport:
    return CupedFenceReport(
        accepted_count=100,
        leaked_covariates_rejected=0,
        covariate_stats=CupedCovariateStats(100, 0.6, 0.6, 0.04, 0.04, 0.03, 0.75, 0.56),
        experiment_deltas={
            "exp_ctrl": CupedExperimentDelta("exp_ctrl", 50, 0.6, 0.6, 0.0, 0.01),
            "exp_treat": CupedExperimentDelta("exp_treat", 50, 0.6 + delta_treat, 0.6 + delta_treat, delta_treat, 0.01),
        },
    )


class TestSkipDropGuardrail(unittest.TestCase):
    """Tests for M5 skip_drop_guardrail."""

    def setUp(self) -> None:
        self.svc = GuardrailService()

    def test_extreme_logits_logsumexp_and_logistic_stability(self) -> None:
        """extreme ±500 logits compute finite LogSumExp and logistic probabilities without NaN/Inf."""
        lse_hi = self.svc.logsumexp([500.0, 502.0, 495.0])
        self.assertTrue(math.isfinite(lse_hi))
        self.assertAlmostEqual(lse_hi, 502.0 + math.log(1.0 + math.exp(-2.0) + math.exp(-7.0)), places=6)

        lse_lo = self.svc.logsumexp([-500.0, -502.0])
        self.assertTrue(math.isfinite(lse_lo))
        self.assertAlmostEqual(self.svc.logistic(500.0), 1.0, places=9)
        self.assertAlmostEqual(self.svc.logistic(-500.0), 0.0, places=9)

    def test_empty_exposure_bucket_returns_status_without_zero_division(self) -> None:
        """zero-exposure experiment bucket emits EMPTY_EXPOSURE_BUCKET without 0/0 error."""
        with tempfile.TemporaryDirectory() as tmpdir:
            store, pol = _policy(tmpdir)
            try:
                buckets = [
                    BucketTelemetryCounts("exp_ctrl", exposures=1000, early_skips=100, complaints=2),
                    BucketTelemetryCounts("exp_treat", exposures=500, early_skips=55, complaints=1),
                    BucketTelemetryCounts("exp_empty", exposures=0, early_skips=0, complaints=0),
                ]
                res = self.svc.evaluate(
                    policy=pol,
                    bucket_counts=buckets,
                    cuped_report=_cuped(0.01),
                    control_experiment_id="exp_ctrl",
                )
                self.assertEqual(res.evaluations["exp_empty"].status_code, "EMPTY_EXPOSURE_BUCKET")
                self.assertIn("exp_empty", res.insufficient_sample_experiments)
                self.assertFalse(res.evaluations["exp_empty"].breached)
            finally:
                store.close()

    def test_zero_control_exposures_degrades_safely(self) -> None:
        """missing/zero control exposures safely yields INSUFFICIENT_CONTROL_SAMPLE."""
        with tempfile.TemporaryDirectory() as tmpdir:
            store, pol = _policy(tmpdir)
            try:
                buckets = [
                    BucketTelemetryCounts("exp_ctrl", exposures=0, early_skips=0, complaints=0),
                    BucketTelemetryCounts("exp_treat", exposures=500, early_skips=150, complaints=10),
                ]
                res = self.svc.evaluate(
                    policy=pol,
                    bucket_counts=buckets,
                    cuped_report=_cuped(-0.08),
                    control_experiment_id="exp_ctrl",
                )
                self.assertEqual(res.evaluations["exp_treat"].status_code, "INSUFFICIENT_CONTROL_SAMPLE")
                self.assertEqual(res.breached_experiments, ())
            finally:
                store.close()

    def test_skip_spike_and_completion_slide_breaches_guardrail(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            store, pol = _policy(tmpdir)
            try:
                buckets = [
                    BucketTelemetryCounts("exp_ctrl", exposures=2000, early_skips=200, complaints=2),
                    BucketTelemetryCounts("exp_treat", exposures=1000, early_skips=250, complaints=15),
                    BucketTelemetryCounts("exp_empty", exposures=1000, early_skips=102, complaints=2),
                ]
                res = self.svc.evaluate(
                    policy=pol,
                    bucket_counts=buckets,
                    cuped_report=_cuped(-0.06),
                    control_experiment_id="exp_ctrl",
                )
                self.assertEqual(res.breached_experiments, ("exp_treat",))
                ev = res.evaluations["exp_treat"]
                self.assertTrue(ev.breached)
                self.assertIn("SKIP_RATE_SPRT_BREACH", ev.breach_reasons)
                self.assertIn("CUPED_COMPLETION_SLIDE", ev.breach_reasons)
                self.assertIn("COMPLAINT_RATE_SPIKE", ev.breach_reasons)
            finally:
                store.close()

    def test_below_min_exposures_defers_decision(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            store, pol = _policy(tmpdir)
            try:
                buckets = [
                    BucketTelemetryCounts("exp_ctrl", exposures=1000, early_skips=100, complaints=1),
                    BucketTelemetryCounts("exp_treat", exposures=20, early_skips=10, complaints=2),
                    BucketTelemetryCounts("exp_empty", exposures=1000, early_skips=100, complaints=1),
                ]
                res = self.svc.evaluate(
                    policy=pol,
                    bucket_counts=buckets,
                    cuped_report=_cuped(-0.1),
                    control_experiment_id="exp_ctrl",
                )
                self.assertEqual(res.evaluations["exp_treat"].status_code, "INSUFFICIENT_SAMPLE")
                self.assertFalse(res.evaluations["exp_treat"].breached)
            finally:
                store.close()

    def test_healthy_treatment_passes_all_guardrails(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            store, pol = _policy(tmpdir)
            try:
                buckets = [
                    BucketTelemetryCounts("exp_ctrl", exposures=2000, early_skips=240, complaints=4),
                    BucketTelemetryCounts("exp_treat", exposures=1000, early_skips=118, complaints=2),
                    BucketTelemetryCounts("exp_empty", exposures=1000, early_skips=120, complaints=2),
                ]
                res = self.svc.evaluate(
                    policy=pol,
                    bucket_counts=buckets,
                    cuped_report=_cuped(0.02),
                    control_experiment_id="exp_ctrl",
                )
                self.assertEqual(res.breached_experiments, ())
                self.assertEqual(res.evaluations["exp_treat"].status_code, "HEALTHY")
            finally:
                store.close()


if __name__ == "__main__":
    unittest.main()
