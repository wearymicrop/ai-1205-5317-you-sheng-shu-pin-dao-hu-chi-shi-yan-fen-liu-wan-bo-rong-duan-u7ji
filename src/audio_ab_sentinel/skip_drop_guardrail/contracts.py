"""Data contracts for audiobook skip-rate and completion drop guardrails."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class BucketTelemetryCounts:
    """Observed exposure, early-skip, and user-complaint counts for one experiment bucket."""

    experiment_id: str
    exposures: int
    early_skips: int
    complaints: int

    @classmethod
    def from_dict(cls, raw: dict) -> BucketTelemetryCounts:
        return cls(
            experiment_id=str(raw["experiment_id"]),
            exposures=int(raw["exposures"]),
            early_skips=int(raw["early_skips"]),
            complaints=int(raw["complaints"]),
        )


@dataclass(frozen=True)
class GuardrailEvaluation:
    """Sequential guardrail verdict for a single treatment bucket."""

    experiment_id: str
    exposures: int
    skip_rate: float
    skip_rate_lift: float
    complaint_rate: float
    cuped_completion_delta: float
    sprt_log_odds: float
    breached: bool
    status_code: str
    breach_reasons: tuple[str, ...]


@dataclass(frozen=True)
class GuardrailAuditBatch:
    """Aggregated guardrail monitoring report across all experiments in a policy."""

    policy_id: str
    control_experiment_id: str
    control_skip_rate: float
    evaluations: dict[str, GuardrailEvaluation]
    breached_experiments: tuple[str, ...]
    insufficient_sample_experiments: tuple[str, ...]
