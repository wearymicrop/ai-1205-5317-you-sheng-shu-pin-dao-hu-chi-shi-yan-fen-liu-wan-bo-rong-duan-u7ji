"""Data contracts for CUPED pre-period variance estimation."""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True)
class ListenerMetricSample:
    """Single listener exposure metric with pre-period completion covariate."""

    listener_id: str
    experiment_id: str
    exposure_ts_ms: int
    covariate_ts_ms: int
    pre_completion_rate: float
    post_completion_rate: float
    skipped_early: bool
    complained: bool

    @classmethod
    def from_dict(cls, raw: dict) -> ListenerMetricSample:
        return cls(
            listener_id=str(raw["listener_id"]),
            experiment_id=str(raw["experiment_id"]),
            exposure_ts_ms=int(raw["exposure_ts_ms"]),
            covariate_ts_ms=int(raw["covariate_ts_ms"]),
            pre_completion_rate=float(raw["pre_completion_rate"]),
            post_completion_rate=float(raw["post_completion_rate"]),
            skipped_early=bool(raw.get("skipped_early", False)),
            complained=bool(raw.get("complained", False)),
        )


@dataclass(frozen=True)
class CupedCovariateStats:
    """Single-pass Welford mean, variance, and covariance summary for CUPED."""

    sample_count: int
    mean_x: float
    mean_y: float
    var_x: float
    var_y: float
    cov_xy: float
    theta: float
    variance_reduction_ratio: float


@dataclass(frozen=True)
class CupedExperimentDelta:
    """Variance-reduced completion lift estimate for one treatment vs control."""

    experiment_id: str
    sample_count: int
    raw_mean_completion: float
    cuped_mean_completion: float
    cuped_delta_vs_control: float
    cuped_se: float


@dataclass(frozen=True)
class CupedFenceReport:
    """Result of CUPED estimation with pre-exposure causal fence diagnostics."""

    accepted_count: int
    leaked_covariates_rejected: int
    covariate_stats: CupedCovariateStats
    experiment_deltas: dict[str, CupedExperimentDelta] = field(default_factory=dict)
