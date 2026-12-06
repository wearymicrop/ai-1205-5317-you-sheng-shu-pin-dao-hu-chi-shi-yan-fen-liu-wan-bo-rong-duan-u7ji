"""Single-pass Welford CUPED covariance estimator with pre-exposure fence."""

from __future__ import annotations

import math
from typing import Iterable

from .contracts import (
    CupedCovariateStats,
    CupedExperimentDelta,
    CupedFenceReport,
    ListenerMetricSample,
)


def welford_bivariate_stats(xs: Iterable[float], ys: Iterable[float], eps: float = 1e-12) -> CupedCovariateStats:
    """Single-pass Welford covariance & variance avoiding cancellation and 0/0."""
    n = 0
    mean_x = 0.0
    mean_y = 0.0
    m2_x = 0.0
    m2_y = 0.0
    c_xy = 0.0

    for x_raw, y_raw in zip(xs, ys):
        x = float(x_raw)
        y = float(y_raw)
        n += 1
        dx = x - mean_x
        mean_x += dx / float(n)
        dx2 = x - mean_x
        dy = y - mean_y
        mean_y += dy / float(n)
        dy2 = y - mean_y
        m2_x += dx * dx2
        m2_y += dy * dy2
        c_xy += dx * dy2

    if n == 0:
        return CupedCovariateStats(
            sample_count=0,
            mean_x=0.0,
            mean_y=0.0,
            var_x=0.0,
            var_y=0.0,
            cov_xy=0.0,
            theta=0.0,
            variance_reduction_ratio=0.0,
        )

    var_x = max(0.0, m2_x / float(n))
    var_y = max(0.0, m2_y / float(n))
    cov_xy = c_xy / float(n)
    if var_x <= eps:
        theta = 0.0
        red_ratio = 0.0
    else:
        theta = cov_xy / var_x
        corr_sq = (cov_xy * cov_xy) / (var_x * max(var_y, eps))
        red_ratio = min(1.0, max(0.0, corr_sq))

    return CupedCovariateStats(
        sample_count=n,
        mean_x=mean_x,
        mean_y=mean_y,
        var_x=var_x,
        var_y=var_y,
        cov_xy=cov_xy,
        theta=theta,
        variance_reduction_ratio=red_ratio,
    )


def _welford_variance_1d(values: Iterable[float]) -> tuple[int, float, float]:
    n = 0
    mean = 0.0
    m2 = 0.0
    for val in values:
        x = float(val)
        n += 1
        d = x - mean
        mean += d / float(n)
        m2 += d * (x - mean)
    if n == 0:
        return 0, 0.0, 0.0
    return n, mean, max(0.0, m2 / float(n))


def estimate_cuped_with_causal_fence(
    samples: Iterable[ListenerMetricSample],
    *,
    control_experiment_id: str,
) -> CupedFenceReport:
    """ + Enforce covariate_ts_ms < exposure_ts_ms and fit theta strictly on valid pre-period data."""
    accepted: list[ListenerMetricSample] = []
    leaked = 0
    for s in samples:
        if s.covariate_ts_ms >= s.exposure_ts_ms:
            leaked += 1
            continue
        accepted.append(s)

    if not accepted:
        empty_stats = welford_bivariate_stats([], [])
        return CupedFenceReport(
            accepted_count=0,
            leaked_covariates_rejected=leaked,
            covariate_stats=empty_stats,
            experiment_deltas={},
        )

    # Fit global pooled theta strictly on causal-clean pre-exposure covariates (and control baseline when available)
    control_samples = [s for s in accepted if s.experiment_id == control_experiment_id]
    fit_pool = control_samples if len(control_samples) >= 2 else accepted
    stats = welford_bivariate_stats(
        (s.pre_completion_rate for s in fit_pool),
        (s.post_completion_rate for s in fit_pool),
    )

    by_exp: dict[str, list[ListenerMetricSample]] = {}
    for s in accepted:
        by_exp.setdefault(s.experiment_id, []).append(s)

    adj_by_exp: dict[str, list[float]] = {}
    raw_by_exp: dict[str, list[float]] = {}
    for exp_id, items in sorted(by_exp.items()):
        raw_vals = [it.post_completion_rate for it in items]
        adj_vals = [
            it.post_completion_rate - stats.theta * (it.pre_completion_rate - stats.mean_x)
            for it in items
        ]
        raw_by_exp[exp_id] = raw_vals
        adj_by_exp[exp_id] = adj_vals

    ctrl_adj = adj_by_exp.get(control_experiment_id, [])
    ctrl_n, ctrl_mean, ctrl_var = _welford_variance_1d(ctrl_adj)

    deltas: dict[str, CupedExperimentDelta] = {}
    for exp_id, adj_vals in sorted(adj_by_exp.items()):
        n, exp_cuped_mean, exp_var = _welford_variance_1d(adj_vals)
        _, raw_mean, _ = _welford_variance_1d(raw_by_exp[exp_id])
        delta = exp_cuped_mean - ctrl_mean if ctrl_n > 0 else 0.0
        if n > 0 and ctrl_n > 0 and exp_id != control_experiment_id:
            se = math.sqrt((exp_var / float(n)) + (ctrl_var / float(ctrl_n)) + 1e-12)
        elif n > 0:
            se = math.sqrt((exp_var / float(n)) + 1e-12)
        else:
            se = 0.0
        deltas[exp_id] = CupedExperimentDelta(
            experiment_id=exp_id,
            sample_count=n,
            raw_mean_completion=round(raw_mean, 6),
            cuped_mean_completion=round(exp_cuped_mean, 6),
            cuped_delta_vs_control=round(delta, 6),
            cuped_se=round(se, 6),
        )

    return CupedFenceReport(
        accepted_count=len(accepted),
        leaked_covariates_rejected=leaked,
        covariate_stats=stats,
        experiment_deltas=deltas,
    )
