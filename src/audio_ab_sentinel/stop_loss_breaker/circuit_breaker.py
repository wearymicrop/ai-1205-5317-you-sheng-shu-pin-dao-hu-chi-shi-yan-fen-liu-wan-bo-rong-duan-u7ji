"""Stop-loss breaker state machine executing CAS slot rollback and cache invalidation."""

from __future__ import annotations

import json

from audio_ab_sentinel.ab_policy_versioner.contracts import AllocationQuota, LayerPolicyVersion
from audio_ab_sentinel.ab_policy_versioner.service import AbPolicyService
from audio_ab_sentinel.core import SentinelSqliteStore, compute_digest
from audio_ab_sentinel.exclusive_slot_pool.contracts import SlotPoolSnapshot
from audio_ab_sentinel.exclusive_slot_pool.service import ExclusiveSlotService
from audio_ab_sentinel.skip_drop_guardrail.contracts import GuardrailAuditBatch

from .contracts import (
    BreakerDecisionReport,
    BreakerState,
    BreakerTripCredential,
)


class StopLossCircuitBreaker:
    """Trips breached experiments, reclaims traffic slots to control, and records credentials."""

    def __init__(self, store: SentinelSqliteStore) -> None:
        self._store = store
        self._policy_svc = AbPolicyService(store)
        self._slot_svc = ExclusiveSlotService(store)

    def evaluate_and_trip(
        self,
        *,
        policy: LayerPolicyVersion,
        snapshot: SlotPoolSnapshot,
        guardrail_batch: GuardrailAuditBatch,
        now_ms: int | None = None,
    ) -> tuple[BreakerDecisionReport, LayerPolicyVersion, SlotPoolSnapshot]:
        self._slot_svc.check_dag(policy)
        breached = set(guardrail_batch.breached_experiments)
        if not breached:
            return (
                BreakerDecisionReport(
                    policy_id=policy.policy_id,
                    previous_lock_version=policy.lock_version,
                    new_lock_version=policy.lock_version,
                    new_policy_digest=policy.policy_digest,
                    breaker_state=BreakerState.ARMED,
                    tripped_credentials=(),
                    purged_slot_snapshots=0,
                ),
                policy,
                snapshot,
            )

        slot_map = {rng.experiment_id: rng.slot_count for rng in snapshot.ranges}
        reclaimed_total = 0
        new_allocs: list[AllocationQuota] = []
        control_id = guardrail_batch.control_experiment_id
        tripped_weight = 0.0

        for alloc in policy.spec.allocations:
            if alloc.experiment_id in breached and not alloc.is_control:
                tripped_weight += alloc.weight
                reclaimed_total += slot_map.get(alloc.experiment_id, 0)
                new_allocs.append(AllocationQuota(experiment_id=alloc.experiment_id, weight=0.0, is_control=False))
            else:
                new_allocs.append(alloc)

        merged_allocs: list[AllocationQuota] = []
        for alloc in new_allocs:
            if alloc.experiment_id == control_id:
                merged_allocs.append(
                    AllocationQuota(
                        experiment_id=alloc.experiment_id,
                        weight=alloc.weight + tripped_weight,
                        is_control=True,
                    )
                )
            else:
                merged_allocs.append(alloc)

        updated_policy, purged = self._policy_svc.apply_rollback_allocations(
            policy.policy_id,
            expected_lock_version=policy.lock_version,
            new_allocations=tuple(merged_allocs),
            now_ms=now_ms,
        )
        new_snapshot = self._slot_svc.allocate_snapshot(updated_policy, now_ms=now_ms)

        credentials: list[BreakerTripCredential] = []
        for exp_id in sorted(breached):
            eval_item = guardrail_batch.evaluations[exp_id]
            reclaimed_cnt = slot_map.get(exp_id, 0)
            trip_id = f"trip-{policy.policy_id}-v{updated_policy.lock_version}-{exp_id}"
            cred_payload = {
                "trip_id": trip_id,
                "policy_id": policy.policy_id,
                "experiment_id": exp_id,
                "breaker_state": BreakerState.TRIPPED.value,
                "trigger_reasons": list(eval_item.breach_reasons),
                "sprt_log_odds": eval_item.sprt_log_odds,
                "reclaimed_slots": reclaimed_cnt,
                "control_experiment_id": control_id,
                "new_policy_digest": updated_policy.policy_digest,
            }
            cred_digest = compute_digest(cred_payload)
            cred = BreakerTripCredential(
                trip_id=trip_id,
                policy_id=policy.policy_id,
                experiment_id=exp_id,
                breaker_state=BreakerState.TRIPPED.value,
                trigger_reasons=eval_item.breach_reasons,
                sprt_log_odds=eval_item.sprt_log_odds,
                reclaimed_slots=reclaimed_cnt,
                control_experiment_id=control_id,
                credential_digest=cred_digest,
            )
            credentials.append(cred)
            self._store.record_breaker_trip(
                trip_id=trip_id,
                policy_id=policy.policy_id,
                experiment_id=exp_id,
                breaker_state=BreakerState.TRIPPED.value,
                trigger_reason=",".join(eval_item.breach_reasons),
                sprt_log_odds=eval_item.sprt_log_odds,
                reclaimed_slots=reclaimed_cnt,
                credential_json=json.dumps(cred_payload, sort_keys=True),
                now_ms=now_ms,
            )

        self._store.append_transition(
            policy_id=policy.policy_id,
            stage_from="skip_drop_guardrail",
            stage_to="stop_loss_breaker",
            verb="TRIP_AND_RECLAIM_SLOTS",
            detail={
                "tripped_experiments": sorted(breached),
                "reclaimed_slots": reclaimed_total,
                "new_lock_version": updated_policy.lock_version,
                "purged_slot_snapshots": purged,
            },
            now_ms=now_ms,
        )

        report = BreakerDecisionReport(
            policy_id=policy.policy_id,
            previous_lock_version=policy.lock_version,
            new_lock_version=updated_policy.lock_version,
            new_policy_digest=updated_policy.policy_digest,
            breaker_state=BreakerState.TRIPPED,
            tripped_credentials=tuple(credentials),
            purged_slot_snapshots=purged,
        )
        return report, updated_policy, new_snapshot
