"""Stop-loss breaker state machine executing CAS slot rollback and cache invalidation."""

from __future__ import annotations

import json

from audio_ab_sentinel.ab_policy_versioner.contracts import AllocationQuota, LayerPolicyVersion
from audio_ab_sentinel.ab_policy_versioner.service import AbPolicyService
from audio_ab_sentinel.core import SentinelSqliteStore, compute_digest
from audio_ab_sentinel.exclusive_slot_pool.contracts import (
    SlotPoolSnapshot,
    SlotReclaimAudit,
    SlotReclaimRequest,
)
from audio_ab_sentinel.exclusive_slot_pool.service import ExclusiveSlotService
from audio_ab_sentinel.listener_salt_router.contracts import ListenerRoutingRequest
from audio_ab_sentinel.skip_drop_guardrail.contracts import GuardrailAuditBatch

from .contracts import (
    BreakerDecisionReport,
    BreakerState,
    BreakerTripCredential,
    TrafficReconciliationReport,
)
from .reconciliation import reconcile_traffic_split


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
        listener_requests: list[ListenerRoutingRequest] | tuple[ListenerRoutingRequest, ...] | None = None,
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

        # Accumulate per-owner counts: an experiment (notably control) can already own several
        # disjoint segments after a previous reclaim, so a plain dict comprehension would undercount.
        slot_map: dict[str, int] = {}
        for rng in snapshot.ranges:
            slot_map[rng.experiment_id] = slot_map.get(rng.experiment_id, 0) + rng.slot_count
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

        # In-place segment reclaim: tripped intervals transfer to control, healthy intervals never move.
        reclaim_request = SlotReclaimRequest(
            policy_id=updated_policy.policy_id,
            tripped_experiment_ids=tuple(sorted(breached)),
            control_experiment_id=control_id,
        )
        new_snapshot, reclaim_audit = self._slot_svc.reclaim_snapshot(
            snapshot,
            updated_policy,
            reclaim_request,
            now_ms=now_ms,
        )
        self._assert_reclaim_invariants(
            snapshot,
            new_snapshot,
            reclaim_audit,
            reclaimed_total,
            breached,
            control_id,
        )

        reconciliation = self._reconcile(
            previous_policy=policy,
            previous_snapshot=snapshot,
            updated_policy=updated_policy,
            updated_snapshot=new_snapshot,
            control_id=control_id,
            breached=breached,
            listener_requests=listener_requests,
        )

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
                "reclaim_mode": "IN_PLACE_SEGMENT_TAKEOVER",
                "healthy_experiments_pinned": list(reclaim_audit.healthy_experiments_pinned),
                "reconciliation_status": reconciliation.status_code,
                "cross_bucket_streams": len(reconciliation.cross_bucket_streams),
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
            reconciliation=reconciliation,
            reclaimed_slot_total=reclaimed_total,
        )
        return report, updated_policy, new_snapshot

    def _assert_reclaim_invariants(
        self,
        previous_snapshot: SlotPoolSnapshot,
        new_snapshot: SlotPoolSnapshot,
        reclaim_audit: SlotReclaimAudit,
        reclaimed_total: int,
        breached: set[str],
        control_id: str,
    ) -> None:
        """Fail loudly if the refreshed pool violates the no-hole / no-overlap / one-owner invariants."""
        if not reclaim_audit.disjoint_verified or not reclaim_audit.fully_covered:
            raise SlotReclaimInvariantError("Refreshed slot pool has holes or overlapping ranges")
        if reclaim_audit.reclaimed_slot_total != reclaimed_total:
            raise SlotReclaimInvariantError(
                f"Reclaimed total mismatch: audit={reclaim_audit.reclaimed_slot_total} expected={reclaimed_total}"
            )
        if new_snapshot.total_slots != previous_snapshot.total_slots:
            raise SlotReclaimInvariantError("Reclamation created or removed slots; pool size must be conserved")
        # Every slot maps to exactly one experiment: the explicit bitmap above already proves
        # zero overlap and full coverage. An experiment may legitimately own several disjoint
        # segments after takeover, so enforce per-slot single ownership via an explicit owner map.
        owner_by_slot: dict[int, str] = {}
        for rng in new_snapshot.ranges:
            for slot_id in range(rng.start_slot, rng.end_slot):
                if slot_id in owner_by_slot:
                    raise SlotReclaimInvariantError(
                        f"Slot {slot_id} maps to more than one experiment after reclamation"
                    )
                owner_by_slot[slot_id] = rng.experiment_id
        # Healthy NON-CONTROL experiments must keep their exact pre-trip interval (pinning). The
        # control bucket may grow by absorbing adjacent reclaimed segments, but its original
        # interval must remain fully covered and no healthy interval may shrink or relocate.
        new_coverage: dict[str, list[tuple[int, int]]] = {}
        for rng in new_snapshot.ranges:
            new_coverage.setdefault(rng.experiment_id, []).append((rng.start_slot, rng.end_slot))
        prev_healthy_treatment = {
            r.experiment_id: (r.start_slot, r.end_slot)
            for r in previous_snapshot.ranges
            if r.experiment_id not in breached and r.experiment_id != control_id and r.slot_count > 0
        }
        for exp_id, interval in prev_healthy_treatment.items():
            if interval not in new_coverage.get(exp_id, []):
                raise SlotReclaimInvariantError(
                    f"Healthy experiment {exp_id} interval {interval} was relocated during reclamation"
                )
        control_intervals = new_coverage.get(control_id, [])
        prev_control = [
            (r.start_slot, r.end_slot)
            for r in previous_snapshot.ranges
            if r.experiment_id == control_id and r.slot_count > 0
        ]

        def _fully_covered(target: tuple[int, int], covers: list[tuple[int, int]]) -> bool:
            start, end = target
            cursor = start
            for c_start, c_end in sorted(covers):
                if c_start <= cursor < c_end:
                    cursor = max(cursor, c_end)
                    if cursor >= end:
                        return True
            return cursor >= end

        for interval in prev_control:
            if not _fully_covered(interval, control_intervals):
                raise SlotReclaimInvariantError(
                    f"Control bucket lost coverage of its original interval {interval} during reclamation"
                )

    def _reconcile(
        self,
        *,
        previous_policy: LayerPolicyVersion,
        previous_snapshot: SlotPoolSnapshot,
        updated_policy: LayerPolicyVersion,
        updated_snapshot: SlotPoolSnapshot,
        control_id: str,
        breached: set[str],
        listener_requests: list[ListenerRoutingRequest] | tuple[ListenerRoutingRequest, ...] | None,
    ) -> TrafficReconciliationReport:
        cohort = tuple(listener_requests or ())
        if not cohort:
            # No listener cohort supplied: still return a structurally complete, clean reconciliation.
            return TrafficReconciliationReport(
                policy_id=updated_policy.policy_id,
                previous_policy_digest=previous_policy.policy_digest,
                new_policy_digest=updated_policy.policy_digest,
                control_experiment_id=control_id,
                tripped_experiment_ids=tuple(sorted(breached)),
                listeners_evaluated=0,
                cross_bucket_streams=(),
                reclaimed_to_control=0,
                unchanged_assignments=0,
                healthy_listeners_rebucketed=False,
                status_code="RECONCILED_NO_LISTENER_COHORT",
            )
        return reconcile_traffic_split(
            policy_id=updated_policy.policy_id,
            previous_policy=previous_policy,
            previous_snapshot=previous_snapshot,
            updated_policy=updated_policy,
            updated_snapshot=updated_snapshot,
            control_experiment_id=control_id,
            tripped_experiment_ids=tuple(sorted(breached)),
            listener_requests=cohort,
        )


class SlotReclaimInvariantError(RuntimeError):
    """Raised when an in-place slot reclamation breaks a pool conservation or pinning invariant."""
