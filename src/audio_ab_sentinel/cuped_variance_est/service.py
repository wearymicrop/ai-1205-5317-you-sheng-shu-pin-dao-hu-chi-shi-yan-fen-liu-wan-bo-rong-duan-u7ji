"""Public service facade for CUPED pre-period variance estimation."""

from __future__ import annotations

from typing import Any

from .contracts import (
    CupedCovariateStats,
    CupedFenceReport,
    ListenerMetricSample,
)
from .cuped_estimator import estimate_cuped_with_causal_fence, welford_bivariate_stats


class CupedService:
    """Parses listener completion metrics and computes causal-clean CUPED adjustments."""

    def parse_samples(self, records: list[dict[str, Any]]) -> list[ListenerMetricSample]:
        return [ListenerMetricSample.from_dict(r) for r in records]

    def estimate_from_samples(
        self,
        samples: list[ListenerMetricSample] | list[dict[str, Any]],
        *,
        control_experiment_id: str,
    ) -> CupedFenceReport:
        parsed = (
            self.parse_samples(samples)  # type: ignore[arg-type]
            if samples and isinstance(samples[0], dict)
            else list(samples)  # type: ignore[arg-type]
        )
        return estimate_cuped_with_causal_fence(
            parsed,
            control_experiment_id=control_experiment_id,
        )

    @staticmethod
    def compute_bivariate_welford(xs: list[float], ys: list[float]) -> CupedCovariateStats:
        return welford_bivariate_stats(xs, ys)
