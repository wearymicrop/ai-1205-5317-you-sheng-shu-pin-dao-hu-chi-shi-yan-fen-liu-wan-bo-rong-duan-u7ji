"""Orchestrates exclusive slot allocation, CUPED, guardrails, breaker trips, and WAL chronicles."""

from __future__ import annotations

import json
from dataclasses import asdict
from typing import Any

from audio_ab_sentinel.ab_policy_versioner.contracts import LayerPolicyVersion
from audio_ab_sentinel.core import SentinelSqliteStore
from audio_ab_sentinel.cuped_variance_est.service import CupedService
from audio_ab_sentinel.exclusive_slot_pool.service import ExclusiveSlotService
from audio_ab_sentinel.listener_salt_router.contracts import ListenerRoutingRequest
from audio_ab_sentinel.listener_salt_router.service import ListenerRouterService
from audio_ab_sentinel.skip_drop_guardrail.service import GuardrailService
from audio_ab_sentinel.stop_loss_breaker.service import StopLossBreakerService

from .contracts import (
    ChronicleAuditReport,
    ChronicleReceipt,
    SlotConservationAudit,
)


class ChronicleLedger:
    """Runs full A/B sentinel evaluation cycles and persists verifiable WAL chronicles."""

    def __init__(self, store: SentinelSqliteStore) -> None:
        self._store = store
        self._slot_svc = ExclusiveSlotService(store)
        self._router_svc = ListenerRouterService()
        self._cuped_svc = CupedService()
        self._guardrail_svc = GuardrailService()
        self._breaker_svc = StopLossBreakerService(store)

    def execute_governance_cycle(
        self,
        *,
        chronicle_id: str,
        policy: LayerPolicyVersion,
        listener_requests: list[ListenerRoutingRequest],
        metric_samples: list[dict[str, Any]],
        bucket_counts: list[dict[str, Any]],
        now_ms: int | None = None,
    ) -> ChronicleReceipt:
        control_exp = next(
            (a.experiment_id for a in policy.spec.allocations if a.is_control),
            policy.spec.allocations[0].experiment_id,
        )
        snapshot = self._slot_svc.allocate_snapshot(policy, now_ms=now_ms)
        disjoint_ok, allocated = self._slot_svc.verify_snapshot_disjoint(snapshot)

        _, srm_audit = self._router_svc.assign_batch(
            listener_requests,
            policy=policy,
            snapshot=snapshot,
        )
        cuped_report = self._cuped_svc.estimate_from_samples(
            metric_samples,
            control_experiment_id=control_exp,
        )
        guardrail_batch = self._guardrail_svc.evaluate(
            policy=policy,
            bucket_counts=bucket_counts,
            cuped_report=cuped_report,
            control_experiment_id=control_exp,
        )
        breaker_report, final_policy, final_snapshot = self._breaker_svc.evaluate_and_trip(
            policy=policy,
            snapshot=snapshot,
            guardrail_batch=guardrail_batch,
            listener_requests=listener_requests,
            now_ms=now_ms,
        )
        final_disjoint, final_allocated = self._slot_svc.verify_snapshot_disjoint(final_snapshot)

        reconciliation_payload = (
            asdict(breaker_report.reconciliation)
            if breaker_report.reconciliation is not None
            else None
        )
        payload = {
            "chronicle_id": chronicle_id,
            "policy_id": final_policy.policy_id,
            "lock_version": final_policy.lock_version,
            "policy_digest": final_policy.policy_digest,
            "srm_audit": asdict(srm_audit),
            "cuped_report": asdict(cuped_report),
            "guardrail_batch": asdict(guardrail_batch),
            "breaker_report": asdict(breaker_report),
            "traffic_reconciliation": reconciliation_payload,
            "final_ranges": [asdict(r) for r in final_snapshot.ranges],
        }
        overlap_detected = not (disjoint_ok and final_disjoint)
        self._store.save_chronicle(
            chronicle_id=chronicle_id,
            policy_id=final_policy.policy_id,
            lock_version=final_policy.lock_version,
            policy_digest=final_policy.policy_digest,
            overlap_detected=overlap_detected,
            allocated_slots=final_allocated,
            tripped_experiments=len(breaker_report.tripped_credentials),
            snapshot_json=json.dumps(payload, sort_keys=True),
            now_ms=now_ms,
        )
        self._store.append_transition(
            policy_id=final_policy.policy_id,
            stage_from="stop_loss_breaker",
            stage_to="audio_ab_chronicle",
            verb="COMMIT_CHRONICLE_SNAPSHOT",
            detail={
                "chronicle_id": chronicle_id,
                "breaker_state": breaker_report.breaker_state.value,
                "allocated_slots": final_allocated,
            },
            now_ms=now_ms,
        )
        reconciliation = breaker_report.reconciliation
        return ChronicleReceipt(
            chronicle_id=chronicle_id,
            policy_id=final_policy.policy_id,
            lock_version=final_policy.lock_version,
            policy_digest=final_policy.policy_digest,
            overlap_detected=overlap_detected,
            allocated_slots=final_allocated,
            total_slots=final_snapshot.total_slots,
            srm_alert=srm_audit.srm_alert,
            cuped_leaked_rejected=cuped_report.leaked_covariates_rejected,
            tripped_experiments=tuple(c.experiment_id for c in breaker_report.tripped_credentials),
            breaker_state=breaker_report.breaker_state.value,
            snapshot_payload=payload,
            cross_bucket_streams_detected=(
                len(reconciliation.cross_bucket_streams) if reconciliation is not None else 0
            ),
            healthy_listeners_rebucketed=(
                reconciliation.healthy_listeners_rebucketed if reconciliation is not None else False
            ),
            reclaimed_slot_total=breaker_report.reclaimed_slot_total,
        )

    def audit_chronicle(self, chronicle_id: str, policy: LayerPolicyVersion) -> SlotConservationAudit:
        row = self._store.fetch_chronicle(chronicle_id)
        if row is None:
            raise KeyError(f"Unknown chronicle_id: {chronicle_id}")
        snapshot = self._slot_svc.allocate_snapshot(policy)
        disjoint_ok, allocated = self._slot_svc.verify_snapshot_disjoint(snapshot)
        transitions = self._store.list_transitions(policy.policy_id)
        trips = [t for t in self._store.list_breaker_trips() if t["policy_id"] == policy.policy_id]
        return SlotConservationAudit(
            chronicle_id=chronicle_id,
            policy_id=policy.policy_id,
            disjoint_verified=disjoint_ok and not bool(row["overlap_detected"]),
            allocated_slots=allocated,
            total_slots=snapshot.total_slots,
            transition_count=len(transitions),
            trip_record_count=len(trips),
        )

    def summary(self) -> ChronicleAuditReport:
        rows = self._store.list_chronicles(limit=100)
        trips = self._store.list_breaker_trips()
        return ChronicleAuditReport(
            wal_mode=self._store.journal_mode(),
            chronicle_count=len(rows),
            total_trips=len(trips),
            latest_chronicle_ids=tuple(str(r["chronicle_id"]) for r in rows[:10]),
        )
