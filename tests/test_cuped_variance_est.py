"""Unit tests for cuped_variance_est Welford covariance and pre-period causal fence."""

from __future__ import annotations

import math
import unittest

from audio_ab_sentinel.cuped_variance_est import CupedService, ListenerMetricSample


def _sample(
    lid: str,
    exp_id: str,
    pre: float,
    post: float,
    exp_ts: int = 2_000_000,
    cov_ts: int = 1_000_000,
) -> ListenerMetricSample:
    return ListenerMetricSample(
        listener_id=lid,
        experiment_id=exp_id,
        exposure_ts_ms=exp_ts,
        covariate_ts_ms=cov_ts,
        pre_completion_rate=pre,
        post_completion_rate=post,
        skipped_early=False,
        complained=False,
    )


class TestCupedVarianceEst(unittest.TestCase):
    """Tests for M4 cuped_variance_est."""

    def setUp(self) -> None:
        self.svc = CupedService()

    def test_welford_bivariate_large_offset_stability(self) -> None:
        """single-pass Welford covariance stays exact under huge offset 1e8 + delta."""
        offset = 1e8
        xs = [offset + 1.0, offset + 2.0, offset + 3.0, offset + 4.0, offset + 5.0]
        ys = [offset + 2.0, offset + 4.0, offset + 6.0, offset + 8.0, offset + 10.0]
        stats = self.svc.compute_bivariate_welford(xs, ys)
        self.assertAlmostEqual(stats.var_x, 2.0, places=9)
        self.assertAlmostEqual(stats.cov_xy, 4.0, places=9)
        self.assertAlmostEqual(stats.theta, 2.0, places=9)

    def test_constant_covariate_avoids_zero_division(self) -> None:
        """constant pre-period covariate yields Var(X)=0 and safe theta=0.0."""
        samples = [
            _sample("L1", "exp_ctrl", 0.5, 0.52),
            _sample("L2", "exp_ctrl", 0.5, 0.58),
            _sample("L3", "exp_treat", 0.5, 0.65),
        ]
        rep = self.svc.estimate_from_samples(samples, control_experiment_id="exp_ctrl")
        self.assertEqual(rep.covariate_stats.var_x, 0.0)
        self.assertEqual(rep.covariate_stats.theta, 0.0)
        self.assertTrue(math.isfinite(rep.experiment_deltas["exp_treat"].cuped_delta_vs_control))

    def test_post_exposure_covariate_leakage_blocked(self) -> None:
        """samples with covariate_ts_ms >= exposure_ts_ms are rejected and do not alter delta."""
        clean = [
            _sample("L1", "exp_ctrl", 0.50, 0.52, exp_ts=2_000_000, cov_ts=1_500_000),
            _sample("L2", "exp_ctrl", 0.70, 0.72, exp_ts=2_000_000, cov_ts=1_600_000),
            _sample("L3", "exp_treat", 0.60, 0.68, exp_ts=2_000_000, cov_ts=1_700_000),
        ]
        contaminated = clean + [
            _sample("L-LEAK-1", "exp_treat", 0.99, 0.99, exp_ts=2_000_000, cov_ts=2_000_000),
            _sample("L-LEAK-2", "exp_treat", 0.01, 0.01, exp_ts=2_000_000, cov_ts=2_500_000),
        ]
        rep_clean = self.svc.estimate_from_samples(clean, control_experiment_id="exp_ctrl")
        rep_contam = self.svc.estimate_from_samples(contaminated, control_experiment_id="exp_ctrl")
        self.assertEqual(rep_contam.leaked_covariates_rejected, 2)
        self.assertEqual(rep_contam.accepted_count, 3)
        self.assertEqual(rep_clean.experiment_deltas, rep_contam.experiment_deltas)

    def test_cuped_reduces_standard_error_when_pre_post_correlated(self) -> None:
        samples = [
            _sample(f"C{i}", "exp_ctrl", 0.2 + 0.1 * i, 0.22 + 0.1 * i)
            for i in range(6)
        ] + [
            _sample(f"T{i}", "exp_treat", 0.2 + 0.1 * i, 0.30 + 0.1 * i)
            for i in range(6)
        ]
        rep = self.svc.estimate_from_samples(samples, control_experiment_id="exp_ctrl")
        self.assertGreater(rep.covariate_stats.variance_reduction_ratio, 0.95)
        self.assertAlmostEqual(rep.experiment_deltas["exp_treat"].cuped_delta_vs_control, 0.08, places=4)

    def test_all_leaked_samples_returns_zero_accepted_without_error(self) -> None:
        leaked_only = [_sample("L1", "exp_ctrl", 0.5, 0.6, exp_ts=1_000, cov_ts=1_000)]
        rep = self.svc.estimate_from_samples(leaked_only, control_experiment_id="exp_ctrl")
        self.assertEqual(rep.accepted_count, 0)
        self.assertEqual(rep.leaked_covariates_rejected, 1)
        self.assertEqual(rep.experiment_deltas, {})

    def test_parse_samples_from_dicts(self) -> None:
        raw = [
            {
                "listener_id": "L-9",
                "experiment_id": "exp_ctrl",
                "exposure_ts_ms": 2_000_000,
                "covariate_ts_ms": 1_000_000,
                "pre_completion_rate": 0.6,
                "post_completion_rate": 0.64,
            }
        ]
        rep = self.svc.estimate_from_samples(raw, control_experiment_id="exp_ctrl")
        self.assertEqual(rep.accepted_count, 1)


if __name__ == "__main__":
    unittest.main()
