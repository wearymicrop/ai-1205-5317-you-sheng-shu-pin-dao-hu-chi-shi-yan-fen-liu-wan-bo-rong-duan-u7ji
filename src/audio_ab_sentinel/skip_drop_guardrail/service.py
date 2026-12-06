"""Public service facade for audiobook skip/completion guardrail evaluation."""

from __future__ import annotations

from typing import Any

from audio_ab_sentinel.ab_policy_versioner.contracts import LayerPolicyVersion
from audio_ab_sentinel.cuped_variance_est.contracts import CupedFenceReport

from .contracts import BucketTelemetryCounts, GuardrailAuditBatch
from .sprt_monitor import evaluate_guardrails, stable_logistic, stable_logsumexp


class GuardrailService:
    """Evaluates sequential skip/complaint/completion guardrails across A/B buckets."""

    def parse_buckets(self, records: list[dict[str, Any]]) -> list[BucketTelemetryCounts]:
        return [BucketTelemetryCounts.from_dict(r) for r in records]

    def evaluate(
        self,
        *,
        policy: LayerPolicyVersion,
        bucket_counts: list[BucketTelemetryCounts] | list[dict[str, Any]],
        cuped_report: CupedFenceReport,
        control_experiment_id: str,
    ) -> GuardrailAuditBatch:
        parsed = (
            self.parse_buckets(bucket_counts)  # type: ignore[arg-type]
            if bucket_counts and isinstance(bucket_counts[0], dict)
            else list(bucket_counts)  # type: ignore[arg-type]
        )
        return evaluate_guardrails(
            policy=policy,
            bucket_counts=parsed,
            cuped_report=cuped_report,
            control_experiment_id=control_experiment_id,
        )

    @staticmethod
    def logsumexp(values: list[float]) -> float:
        return stable_logsumexp(values)

    @staticmethod
    def logistic(logit: float) -> float:
        return stable_logistic(logit)
