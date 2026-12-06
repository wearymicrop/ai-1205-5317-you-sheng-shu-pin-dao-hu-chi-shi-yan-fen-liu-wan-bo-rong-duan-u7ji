"""Unit tests for stop_loss_breaker circuit trips and CAS slot reclamation."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from audio_ab_sentinel.ab_policy_versioner import (
    AbPolicyService,
    AllocationQuota,
    EffectiveWindow,
    LayerPolicySpec,
)
from audio_ab_sentinel.core import SentinelSqliteStore
from audio_ab_sentinel.cuped_variance_est.contracts import (
    CupedCovariateStats,
    CupedExperimentDelta,
    CupedFenceReport,
)
from audio_ab_sentinel.exclusive_slot_pool import ExclusiveSlotService, SlotRuleCycleError
from audio_ab_sentinel.skip_drop_guardrail import BucketTelemetryCounts, GuardrailService
from audio_ab_sentinel.stop_loss_breaker import BreakerState, StopLossBreakerService


def _setup_breaker(tmpdir: str, dag_deps: dict[str, tuple[str, ...]] | None = None):
    store = SentinelSqliteStore(Path(tmpdir) / "breaker.sqlite3")
    pol_svc = AbPolicyService(store)
    slot_svc = ExclusiveSlotService(store)
    spec = LayerPolicySpec(
        policy_id="pol-brk",
        channel_domain="audiobook_main_feed",
        schema_tag="audio-ab-v1.8",
        domain_salt="salt-brk",
        total_slots=10_000,
        effective_window=EffectiveWindow(1_000_000, 2_000_000),
        allocations=(
            AllocationQuota("exp_ctrl", 0.50, is_control=True),
            AllocationQuota("exp_bad", 0.25),
            AllocationQuota("exp_good", 0.25),
        ),
        guardrail_thresholds={
            "max_skip_rate_lift": 0.035,
            "min_completion_delta": -0.025,
            "max_complaint_rate": 0.008,
            "sprt_upper_log_odds": 3.5,
            "min_exposures_for_decision": 50,
        },
        dag_dependencies=dag_deps or {"stop_loss_breaker": ("skip_drop_guardrail",)},
    )
    d = pol_svc.register_draft(spec)
    pol = pol_svc.activate(d.policy_id, expected_lock_version=1).activated_policy
    snap = slot_svc.allocate_snapshot(pol)
    return store, pol, snap


def _cuped_bad() -> CupedFenceReport:
    return CupedFenceReport(
        accepted_count=100,
        leaked_covariates_rejected=0,
        covariate_stats=CupedCovariateStats(100, 0.6, 0.6, 0.04, 0.04, 0.03, 0.75, 0.56),
        experiment_deltas={
            "exp_ctrl": CupedExperimentDelta("exp_ctrl", 50, 0.65, 0.65, 0.0, 0.01),
            "exp_bad": CupedExperimentDelta("exp_bad", 25, 0.50, 0.50, -0.15, 0.01),
            "exp_good": CupedExperimentDelta("exp_good", 25, 0.67, 0.67, 0.02, 0.01),
        },
    )


class TestStopLossBreaker(unittest.TestCase):
    """Tests for M6 stop_loss_breaker."""

    def test_healthy_guardrails_keep_breaker_armed(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            store, pol, snap = _setup_breaker(tmpdir)
            try:
                guard = GuardrailService()
                brk = StopLossBreakerService(store)
                batch = guard.evaluate(
                    policy=pol,
                    bucket_counts=[
                        BucketTelemetryCounts("exp_ctrl", 2000, 200, 2),
                        BucketTelemetryCounts("exp_bad", 1000, 102, 1),
                        BucketTelemetryCounts("exp_good", 1000, 98, 1),
                    ],
                    cuped_report=CupedFenceReport(0, 0, CupedCovariateStats(0, 0, 0, 0, 0, 0, 0, 0), {}),
                    control_experiment_id="exp_ctrl",
                )
                rep, new_pol, new_snap = brk.evaluate_and_trip(policy=pol, snapshot=snap, guardrail_batch=batch)
                self.assertEqual(rep.breaker_state, BreakerState.ARMED)
                self.assertEqual(rep.tripped_credentials, ())
                self.assertEqual(new_pol.lock_version, pol.lock_version)
                self.assertEqual(new_snap.snapshot_key, snap.snapshot_key)
            finally:
                store.close()

    def test_breached_experiment_trips_breaker_and_reclaims_slots_to_control(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            store, pol, snap = _setup_breaker(tmpdir)
            try:
                guard = GuardrailService()
                brk = StopLossBreakerService(store)
                batch = guard.evaluate(
                    policy=pol,
                    bucket_counts=[
                        BucketTelemetryCounts("exp_ctrl", 2000, 200, 2),
                        BucketTelemetryCounts("exp_bad", 1000, 280, 18),
                        BucketTelemetryCounts("exp_good", 1000, 95, 1),
                    ],
                    cuped_report=_cuped_bad(),
                    control_experiment_id="exp_ctrl",
                )
                rep, new_pol, new_snap = brk.evaluate_and_trip(policy=pol, snapshot=snap, guardrail_batch=batch)
                self.assertEqual(rep.breaker_state, BreakerState.TRIPPED)
                self.assertEqual(len(rep.tripped_credentials), 1)
                self.assertEqual(rep.tripped_credentials[0].experiment_id, "exp_bad")
                self.assertEqual(rep.tripped_credentials[0].reclaimed_slots, 2500)
                self.assertEqual(new_pol.lock_version, pol.lock_version + 1)

                counts = {r.experiment_id: r.slot_count for r in new_snap.ranges}
                self.assertEqual(counts["exp_bad"], 0)
                self.assertEqual(counts["exp_ctrl"], 7500)
                self.assertEqual(counts["exp_good"], 2500)
                self.assertEqual(sum(counts.values()), 10_000)
            finally:
                store.close()

    def test_trip_credential_persisted_to_wal_table(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            store, pol, snap = _setup_breaker(tmpdir)
            try:
                guard = GuardrailService()
                brk = StopLossBreakerService(store)
                batch = guard.evaluate(
                    policy=pol,
                    bucket_counts=[
                        BucketTelemetryCounts("exp_ctrl", 2000, 200, 2),
                        BucketTelemetryCounts("exp_bad", 1000, 290, 20),
                        BucketTelemetryCounts("exp_good", 1000, 100, 1),
                    ],
                    cuped_report=_cuped_bad(),
                    control_experiment_id="exp_ctrl",
                )
                rep, _, _ = brk.evaluate_and_trip(policy=pol, snapshot=snap, guardrail_batch=batch)
                trips = store.list_breaker_trips()
                self.assertEqual(len(trips), 1)
                self.assertEqual(trips[0]["trip_id"], rep.tripped_credentials[0].trip_id)
                self.assertEqual(trips[0]["reclaimed_slots"], 2500)
            finally:
                store.close()

    def test_trip_purges_superseded_slot_snapshots(self) -> None:
        """tripping breaker updates policy digest and purges stale slot snapshot."""
        with tempfile.TemporaryDirectory() as tmpdir:
            store, pol, snap = _setup_breaker(tmpdir)
            try:
                self.assertEqual(store.count_slot_snapshots(), 1)
                guard = GuardrailService()
                brk = StopLossBreakerService(store)
                batch = guard.evaluate(
                    policy=pol,
                    bucket_counts=[
                        BucketTelemetryCounts("exp_ctrl", 2000, 200, 2),
                        BucketTelemetryCounts("exp_bad", 1000, 290, 20),
                        BucketTelemetryCounts("exp_good", 1000, 100, 1),
                    ],
                    cuped_report=_cuped_bad(),
                    control_experiment_id="exp_ctrl",
                )
                rep, new_pol, _ = brk.evaluate_and_trip(policy=pol, snapshot=snap, guardrail_batch=batch)
                self.assertGreaterEqual(rep.purged_slot_snapshots, 1)
                self.assertIsNone(store.load_slot_snapshot(snap.snapshot_key))
                self.assertNotEqual(new_pol.policy_digest, pol.policy_digest)
            finally:
                store.close()

    def test_breaker_rejects_cyclic_policy_dag(self) -> None:
        from audio_ab_sentinel.exclusive_slot_pool import SlotPoolSnapshot, SlotRange

        with tempfile.TemporaryDirectory() as tmpdir2:
            store2 = SentinelSqliteStore(Path(tmpdir2) / "cyc.sqlite3")
            try:
                pol_svc = AbPolicyService(store2)
                spec = LayerPolicySpec(
                    policy_id="pol-cyc-brk",
                    channel_domain="audiobook_main_feed",
                    schema_tag="audio-ab-v1.8",
                    domain_salt="salt",
                    total_slots=1000,
                    effective_window=EffectiveWindow(1_000_000, 2_000_000),
                    allocations=(AllocationQuota("exp_ctrl", 1.0, is_control=True),),
                    guardrail_thresholds={},
                    dag_dependencies={"stop_loss_breaker": ("guardrail",), "guardrail": ("stop_loss_breaker",)},
                )
                d = pol_svc.register_draft(spec)
                pol_c = pol_svc.activate(d.policy_id, expected_lock_version=1).activated_policy
                brk = StopLossBreakerService(store2)
                guard = GuardrailService()
                batch = guard.evaluate(
                    policy=pol_c,
                    bucket_counts=[BucketTelemetryCounts("exp_ctrl", 100, 10, 0)],
                    cuped_report=CupedFenceReport(0, 0, CupedCovariateStats(0, 0, 0, 0, 0, 0, 0, 0), {}),
                    control_experiment_id="exp_ctrl",
                )
                dummy_snap = SlotPoolSnapshot(
                    snapshot_key="snap-cyc",
                    policy_id=pol_c.policy_id,
                    lock_version=pol_c.lock_version,
                    policy_digest=pol_c.policy_digest,
                    total_slots=1000,
                    ranges=(SlotRange("exp_ctrl", 0, 1000, is_control=True),),
                )
                with self.assertRaises(SlotRuleCycleError):
                    brk.evaluate_and_trip(policy=pol_c, snapshot=dummy_snap, guardrail_batch=batch)
            finally:
                store2.close()

    def test_reclaimed_slots_preserve_exact_total_pool_size(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            store, pol, snap = _setup_breaker(tmpdir)
            try:
                guard = GuardrailService()
                brk = StopLossBreakerService(store)
                batch = guard.evaluate(
                    policy=pol,
                    bucket_counts=[
                        BucketTelemetryCounts("exp_ctrl", 2000, 200, 2),
                        BucketTelemetryCounts("exp_bad", 1000, 300, 22),
                        BucketTelemetryCounts("exp_good", 1000, 310, 25),
                    ],
                    cuped_report=_cuped_bad(),
                    control_experiment_id="exp_ctrl",
                )
                rep, _, new_snap = brk.evaluate_and_trip(policy=pol, snapshot=snap, guardrail_batch=batch)
                self.assertEqual(len(rep.tripped_credentials), 2)
                ok, allocated = ExclusiveSlotService(store).verify_snapshot_disjoint(new_snap)
                self.assertTrue(ok)
                self.assertEqual(allocated, 10_000)
            finally:
                store.close()


if __name__ == "__main__":
    unittest.main()
