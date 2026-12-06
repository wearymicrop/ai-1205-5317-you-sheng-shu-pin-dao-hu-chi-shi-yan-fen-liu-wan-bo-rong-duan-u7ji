"""Deterministic salted hashing into exclusive slots and SRM chi-square diagnostics."""

from __future__ import annotations

import hashlib
import math
from typing import Any, Iterable

from audio_ab_sentinel.ab_policy_versioner.contracts import LayerPolicyVersion
from audio_ab_sentinel.exclusive_slot_pool.contracts import SlotPoolSnapshot

from .contracts import (
    ListenerRoutingRequest,
    RoutingDecision,
    TrafficBalanceAudit,
)


def compute_listener_slot(
    *,
    listener_id: str,
    domain_salt: str,
    channel_domain: str,
    total_slots: int,
) -> int:
    """Map listener_id deterministically to [0, total_slots) via keyed BLAKE2b."""
    if total_slots <= 0:
        raise ValueError(f"total_slots must be positive, got {total_slots}")
    material = f"{domain_salt}|{channel_domain}|{listener_id}".encode("utf-8")
    digest = hashlib.blake2b(material, digest_size=8).digest()
    raw_int = int.from_bytes(digest, byteorder="big", signed=False)
    return raw_int % total_slots


def route_listener(
    req: ListenerRoutingRequest,
    policy: LayerPolicyVersion,
    snapshot: SlotPoolSnapshot,
) -> RoutingDecision:
    """Assign a single listener to an exclusive experiment slot."""
    slot = compute_listener_slot(
        listener_id=req.listener_id,
        domain_salt=policy.spec.domain_salt,
        channel_domain=req.channel_domain,
        total_slots=snapshot.total_slots,
    )
    rng = snapshot.lookup_experiment(slot)
    if rng is None:
        raise RuntimeError(f"Unmapped slot {slot} in snapshot {snapshot.snapshot_key}")
    return RoutingDecision(
        listener_id=req.listener_id,
        slot_id=slot,
        experiment_id=rng.experiment_id,
        is_control=rng.is_control,
        policy_id=policy.policy_id,
        policy_digest=policy.policy_digest,
    )


def audit_sample_ratio_mismatch(
    decisions: Iterable[RoutingDecision],
    snapshot: SlotPoolSnapshot,
    *,
    srm_alpha: float = 0.001,
) -> TrafficBalanceAudit:
    """Evaluate SRM chi-square goodness-of-fit across allocated slot ranges."""
    observed: dict[str, int] = {rng.experiment_id: 0 for rng in snapshot.ranges}
    total = 0
    for dec in decisions:
        total += 1
        observed[dec.experiment_id] = observed.get(dec.experiment_id, 0) + 1

    if total == 0:
        return TrafficBalanceAudit(
            total_routed=0,
            chi_square_stat=0.0,
            g_test_stat=0.0,
            srm_alert=False,
            status_code="EMPTY_TRAFFIC_SEGMENT",
            observed_counts=observed,
            expected_counts={rng.experiment_id: 0.0 for rng in snapshot.ranges},
            max_relative_deviation=0.0,
        )

    expected: dict[str, float] = {}
    chi_sq = 0.0
    g_stat = 0.0
    max_rel_dev = 0.0
    active_buckets = 0
    for rng in snapshot.ranges:
        frac = rng.slot_count / float(snapshot.total_slots)
        exp_cnt = total * frac
        expected[rng.experiment_id] = round(exp_cnt, 4)
        obs_cnt = observed[rng.experiment_id]
        if exp_cnt > 0.0:
            active_buckets += 1
            diff = obs_cnt - exp_cnt
            chi_sq += (diff * diff) / exp_cnt
            rel_dev = abs(diff) / exp_cnt
            if rel_dev > max_rel_dev:
                max_rel_dev = rel_dev
            if obs_cnt > 0:
                g_stat += 2.0 * obs_cnt * math.log(obs_cnt / exp_cnt)

    df = max(1, active_buckets - 1)
    # Wilson-Hilferty approximation for chi-square survival function p-value check
    if chi_sq <= 0.0:
        p_approx = 1.0
    else:
        z_wh = ((chi_sq / df) ** (1.0 / 3.0) - (1.0 - 2.0 / (9.0 * df))) / math.sqrt(2.0 / (9.0 * df))
        p_approx = 0.5 * math.erfc(z_wh / math.sqrt(2.0))

    alert = active_buckets > 1 and total >= 30 and p_approx < srm_alpha
    return TrafficBalanceAudit(
        total_routed=total,
        chi_square_stat=round(chi_sq, 6),
        g_test_stat=round(g_stat, 6),
        srm_alert=alert,
        status_code="SRM_SKEW_DETECTED" if alert else "TRAFFIC_BALANCED",
        observed_counts=observed,
        expected_counts=expected,
        max_relative_deviation=round(max_rel_dev, 6),
    )


def summarize_slot_distribution(
    decisions: Iterable[RoutingDecision],
    snapshot: SlotPoolSnapshot,
) -> dict[str, Any]:
    """Summarize routed listener share vs allocated slot capacity per experiment."""
    counts: dict[str, int] = {rng.experiment_id: 0 for rng in snapshot.ranges}
    total = 0
    for dec in decisions:
        total += 1
        counts[dec.experiment_id] = counts.get(dec.experiment_id, 0) + 1
    breakdown: dict[str, dict[str, float | int]] = {}
    for rng in snapshot.ranges:
        obs = counts.get(rng.experiment_id, 0)
        target_share = rng.slot_count / float(snapshot.total_slots)
        observed_share = (obs / float(total)) if total > 0 else 0.0
        breakdown[rng.experiment_id] = {
            "allocated_slots": rng.slot_count,
            "target_share": round(target_share, 6),
            "observed_count": obs,
            "observed_share": round(observed_share, 6),
        }
    return {"total_routed": total, "experiments": breakdown}
