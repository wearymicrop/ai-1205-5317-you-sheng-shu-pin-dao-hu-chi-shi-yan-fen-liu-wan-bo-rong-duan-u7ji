"""Numerically stable LogSumExp sequential SPRT and 0/0 guardrail protection."""

from __future__ import annotations

import math

from audio_ab_sentinel.ab_policy_versioner.contracts import LayerPolicyVersion
from audio_ab_sentinel.cuped_variance_est.contracts import CupedFenceReport

from .contracts import (
    BucketTelemetryCounts,
    GuardrailAuditBatch,
    GuardrailEvaluation,
)


def stable_logsumexp(values: list[float]) -> float:
    """Max-shifted LogSumExp avoiding overflow/underflow on extreme logits (±500)."""
    if not values:
        return float("-inf")
    max_v = max(values)
    if math.isinf(max_v):
        return max_v
    acc = sum(math.exp(v - max_v) for v in values)
    return max_v + math.log(acc)


def stable_logistic(logit: float) -> float:
    """Overflow-safe logistic probability via logsumexp."""
    denom = stable_logsumexp([0.0, logit])
    return math.exp(logit - denom)


def compute_sequential_sprt_log_odds(
    *,
    treat_skips: int,
    treat_exposures: int,
    ctrl_rate: float,
    max_skip_lift: float,
) -> float:
    """Compute bounded log-space sequential SPRT log-likelihood ratio against H1 skip spike."""
    if treat_exposures <= 0:
        return 0.0
    p0 = min(max(ctrl_rate, 1e-6), 1.0 - 1e-6)
    p1 = min(max(p0 + max_skip_lift, p0 + 1e-4), 1.0 - 1e-6)
    k = max(0, min(treat_skips, treat_exposures))
    n_minus_k = treat_exposures - k

    # Evaluate log-likelihoods in log-space via stable_logsumexp normalization
    ll_h0 = k * math.log(p0) + n_minus_k * math.log(1.0 - p0)
    ll_h1 = k * math.log(p1) + n_minus_k * math.log(1.0 - p1)
    log_norm = stable_logsumexp([ll_h0, ll_h1])
    post_h1 = math.exp(ll_h1 - log_norm)
    post_h0 = math.exp(ll_h0 - log_norm)
    llr = ll_h1 - ll_h0
    if not math.isfinite(llr):
        return 0.0
    # Bound extreme log-odds consistently with posterior ratio when finite
    if post_h0 > 0.0 and post_h1 > 0.0:
        return round(math.log(post_h1 / post_h0), 6)
    return round(max(-500.0, min(500.0, llr)), 6)


def evaluate_guardrails(
    *,
    policy: LayerPolicyVersion,
    bucket_counts: list[BucketTelemetryCounts],
    cuped_report: CupedFenceReport,
    control_experiment_id: str,
) -> GuardrailAuditBatch:
    """ + Monitor skip spike, complaint surge, and CUPED completion slide safely."""
    thresholds = policy.spec.guardrail_thresholds
    max_skip_lift = float(thresholds.get("max_skip_rate_lift", 0.035))
    min_comp_delta = float(thresholds.get("min_completion_delta", -0.025))
    max_complaint = float(thresholds.get("max_complaint_rate", 0.008))
    sprt_upper = float(thresholds.get("sprt_upper_log_odds", 3.66356))
    min_exposures = int(thresholds.get("min_exposures_for_decision", 50))

    counts_map = {b.experiment_id: b for b in bucket_counts}
    ctrl_bucket = counts_map.get(control_experiment_id)
    if ctrl_bucket is None or ctrl_bucket.exposures <= 0:
        # Zero control denominator handled safely without 0/0 ZeroDivisionError
        evals: dict[str, GuardrailEvaluation] = {}
        insufficient: list[str] = []
        for b in sorted(bucket_counts, key=lambda x: x.experiment_id):
            insufficient.append(b.experiment_id)
            evals[b.experiment_id] = GuardrailEvaluation(
                experiment_id=b.experiment_id,
                exposures=b.exposures,
                skip_rate=0.0,
                skip_rate_lift=0.0,
                complaint_rate=0.0,
                cuped_completion_delta=0.0,
                sprt_log_odds=0.0,
                breached=False,
                status_code="INSUFFICIENT_CONTROL_SAMPLE",
                breach_reasons=(),
            )
        return GuardrailAuditBatch(
            policy_id=policy.policy_id,
            control_experiment_id=control_experiment_id,
            control_skip_rate=0.0,
            evaluations=evals,
            breached_experiments=(),
            insufficient_sample_experiments=tuple(insufficient),
        )

    ctrl_skip_rate = ctrl_bucket.early_skips / float(ctrl_bucket.exposures)
    evals = {}
    breached_exps: list[str] = []
    insufficient_exps: list[str] = []

    for alloc in sorted(policy.spec.allocations, key=lambda a: a.experiment_id):
        exp_id = alloc.experiment_id
        b = counts_map.get(exp_id)
        if b is None or b.exposures <= 0:
            # Empty experiment bucket produces explicit status code without 0/0 error
            insufficient_exps.append(exp_id)
            evals[exp_id] = GuardrailEvaluation(
                experiment_id=exp_id,
                exposures=0,
                skip_rate=0.0,
                skip_rate_lift=0.0,
                complaint_rate=0.0,
                cuped_completion_delta=0.0,
                sprt_log_odds=0.0,
                breached=False,
                status_code="EMPTY_EXPOSURE_BUCKET",
                breach_reasons=(),
            )
            continue

        skip_rate = b.early_skips / float(b.exposures)
        complaint_rate = b.complaints / float(b.exposures)
        skip_lift = skip_rate - ctrl_skip_rate
        cuped_delta = (
            cuped_report.experiment_deltas[exp_id].cuped_delta_vs_control
            if exp_id in cuped_report.experiment_deltas
            else 0.0
        )

        if b.exposures < min_exposures:
            insufficient_exps.append(exp_id)
            evals[exp_id] = GuardrailEvaluation(
                experiment_id=exp_id,
                exposures=b.exposures,
                skip_rate=round(skip_rate, 6),
                skip_rate_lift=round(skip_lift, 6),
                complaint_rate=round(complaint_rate, 6),
                cuped_completion_delta=round(cuped_delta, 6),
                sprt_log_odds=0.0,
                breached=False,
                status_code="INSUFFICIENT_SAMPLE",
                breach_reasons=(),
            )
            continue

        log_odds = compute_sequential_sprt_log_odds(
            treat_skips=b.early_skips,
            treat_exposures=b.exposures,
            ctrl_rate=ctrl_skip_rate,
            max_skip_lift=max_skip_lift,
        )
        reasons: list[str] = []
        if not alloc.is_control:
            if skip_lift > max_skip_lift and log_odds >= sprt_upper:
                reasons.append("SKIP_RATE_SPRT_BREACH")
            elif skip_lift > max_skip_lift:
                reasons.append("SKIP_RATE_LIFT_EXCEEDED")
            if cuped_delta < min_comp_delta:
                reasons.append("CUPED_COMPLETION_SLIDE")
            if complaint_rate > max_complaint:
                reasons.append("COMPLAINT_RATE_SPIKE")

        is_breached = bool(reasons)
        if is_breached:
            breached_exps.append(exp_id)
        evals[exp_id] = GuardrailEvaluation(
            experiment_id=exp_id,
            exposures=b.exposures,
            skip_rate=round(skip_rate, 6),
            skip_rate_lift=round(skip_lift, 6),
            complaint_rate=round(complaint_rate, 6),
            cuped_completion_delta=round(cuped_delta, 6),
            sprt_log_odds=log_odds,
            breached=is_breached,
            status_code="GUARDRAIL_BREACHED" if is_breached else "HEALTHY",
            breach_reasons=tuple(reasons),
        )

    return GuardrailAuditBatch(
        policy_id=policy.policy_id,
        control_experiment_id=control_experiment_id,
        control_skip_rate=round(ctrl_skip_rate, 6),
        evaluations=evals,
        breached_experiments=tuple(breached_exps),
        insufficient_sample_experiments=tuple(insufficient_exps),
    )
