"""Regression tests for in-place breaker slot reclamation and pre/post-trip reconciliation.

Covers the invariants required for audiobook channel circuit-breaker recovery:
- reclaimed quota is merged back into the control bucket;
- healthy experiment listeners are never silently re-bucketed regardless of trip position;
- refreshed pool has no holes, zero overlap, no new slots, one owner per slot;
- repeated reclamation runs do not create additional slots;
- the ledger reconciliation detects any anomalous healthy cross-bucket stream.
"""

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
from audio_ab_sentinel.cuped_variance_est.contracts import CupedCovariateStats, CupedFenceReport
from audio_ab_sentinel.exclusive_slot_pool import (
    ExclusiveSlotService,
    SlotPoolSnapshot,
    SlotRange,
    SlotReclaimAudit,
    SlotReclaimRequest,
)
from audio_ab_sentinel.listener_salt_router import ListenerRoutingRequest, ListenerRouterService
from audio_ab_sentinel.skip_drop_guardrail import BucketTelemetryCounts, GuardrailService
from audio_ab_sentinel.stop_loss_breaker import (
    BreakerState,
    StopLossBreakerService,
)
from audio_ab_sentinel.stop_loss_breaker.circuit_breaker import SlotReclaimInvariantError
from audio_ab_sentinel.stop_loss_breaker.reconciliation import reconcile_traffic_split

_EMPTY_CUPED = CupedFenceReport(0, 0, CupedCovariateStats(0, 0, 0, 0, 0, 0, 0, 0), {})
_THRESHOLDS = {
    "max_skip_rate_lift": 0.035,
    "min_completion_delta": -0.025,
    "max_complaint_rate": 0.008,
    "sprt_upper_log_odds": 3.5,
    "min_exposures_for_decision": 50,
}


def _build_policy(store: SentinelSqliteStore, allocations, total_slots: int = 10_000):
    pol_svc = AbPolicyService(store)
    spec = LayerPolicySpec(
        policy_id="pol-reclaim",
        channel_domain="audiobook_main_feed",
        schema_tag="audio-ab-v1.8",
        domain_salt="salt-reclaim",
        total_slots=total_slots,
        effective_window=EffectiveWindow(1_000_000, 2_000_000),
        allocations=allocations,
        guardrail_thresholds=dict(_THRESHOLDS),
        dag_dependencies={"stop_loss_breaker": ("skip_drop_guardrail",)},
    )
    draft = pol_svc.register_draft(spec)
    policy = pol_svc.activate(draft.policy_id, expected_lock_version=1).activated_policy
    snapshot = ExclusiveSlotService(store).allocate_snapshot(policy)
    return policy, snapshot


def _trip(store, policy, snapshot, bucket_counts, control_id, reqs=None):
    guard = GuardrailService()
    batch = guard.evaluate(
        policy=policy,
        bucket_counts=[BucketTelemetryCounts(e, *c) for e, c in bucket_counts.items()],
        cuped_report=_EMPTY_CUPED,
        control_experiment_id=control_id,
    )
    return StopLossBreakerService(store).evaluate_and_trip(
        policy=policy,
        snapshot=snapshot,
        guardrail_batch=batch,
        listener_requests=reqs,
    )


class TestInPlaceSlotReclaim(unittest.TestCase):
    """Slot-level in-place reclamation invariants."""

    def test_tripped_first_treatment_pins_healthy_intervals_and_gives_control_segments(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            store = SentinelSqliteStore(Path(tmpdir) / "r.sqlite3")
            try:
                allocs = (
                    AllocationQuota("exp_aaa", 0.20),
                    AllocationQuota("exp_bbb", 0.20),
                    AllocationQuota("exp_ccc", 0.20),
                    AllocationQuota("exp_ctrl", 0.40, is_control=True),
                )
                policy, snapshot = _build_policy(store, allocs)
                before = {r.experiment_id: (r.start_slot, r.end_slot) for r in snapshot.ranges}

                rep, new_policy, new_snap = _trip(
                    store,
                    policy,
                    snapshot,
                    {
                        "exp_aaa": (1000, 300, 25),
                        "exp_bbb": (1000, 100, 1),
                        "exp_ccc": (1000, 100, 1),
                        "exp_ctrl": (2000, 200, 2),
                    },
                    "exp_ctrl",
                )
                self.assertEqual(rep.breaker_state, BreakerState.TRIPPED)
                after = {}
                for r in new_snap.ranges:
                    after.setdefault(r.experiment_id, []).append((r.start_slot, r.end_slot))

                # Healthy non-control experiments keep their exact pre-trip interval.
                self.assertEqual(after["exp_bbb"], [before["exp_bbb"]])
                self.assertEqual(after["exp_ccc"], [before["exp_ccc"]])
                # Tripped segment is taken over by control in place.
                self.assertIn(before["exp_aaa"], after["exp_ctrl"])
                # Tripped experiment retains a zero-width range (still exactly one logical owner entry).
                self.assertTrue(all(end == start for start, end in after.get("exp_aaa", [])))

                ok, allocated = ExclusiveSlotService(store).verify_snapshot_disjoint(new_snap)
                self.assertTrue(ok)
                self.assertEqual(allocated, 10_000)
                self.assertEqual(new_snap.total_slots, snapshot.total_slots)
            finally:
                store.close()

    def test_tripped_middle_treatment_does_not_shift_any_healthy_listener(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            store = SentinelSqliteStore(Path(tmpdir) / "r.sqlite3")
            try:
                allocs = (
                    AllocationQuota("exp_aaa", 0.25),
                    AllocationQuota("exp_bbb", 0.25),
                    AllocationQuota("exp_ctrl", 0.50, is_control=True),
                )
                policy, snapshot = _build_policy(store, allocs)
                before = {r.experiment_id: (r.start_slot, r.end_slot) for r in snapshot.ranges}
                rep, _, new_snap = _trip(
                    store,
                    policy,
                    snapshot,
                    {
                        "exp_aaa": (1000, 100, 1),
                        "exp_bbb": (1000, 300, 25),
                        "exp_ctrl": (2000, 200, 2),
                    },
                    "exp_ctrl",
                )
                after = {}
                for r in new_snap.ranges:
                    after.setdefault(r.experiment_id, []).append((r.start_slot, r.end_slot))
                self.assertEqual(after["exp_aaa"], [before["exp_aaa"]])
                # The reclaimed middle segment is fully absorbed by control (coalesced into one range).
                ctrl_span = sum(end - start for start, end in after["exp_ctrl"])
                self.assertEqual(ctrl_span, 7500)
                self.assertTrue(
                    all(start >= before["exp_bbb"][0] and end <= before["exp_ctrl"][1]
                        for start, end in after["exp_ctrl"])
                )
                self.assertEqual(rep.reclaimed_slot_total, 2500)
            finally:
                store.close()

    def test_multiple_adjacent_tripped_segments_merge_into_single_control_range(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            store = SentinelSqliteStore(Path(tmpdir) / "r.sqlite3")
            try:
                allocs = (
                    AllocationQuota("exp_aaa", 0.20),
                    AllocationQuota("exp_bbb", 0.20),
                    AllocationQuota("exp_ccc", 0.20),
                    AllocationQuota("exp_ctrl", 0.40, is_control=True),
                )
                policy, snapshot = _build_policy(store, allocs)
                # Trip the two adjacent treatments exp_aaa and exp_bbb.
                rep, _, new_snap = _trip(
                    store,
                    policy,
                    snapshot,
                    {
                        "exp_aaa": (1000, 300, 25),
                        "exp_bbb": (1000, 300, 25),
                        "exp_ccc": (1000, 100, 1),
                        "exp_ctrl": (2000, 200, 2),
                    },
                    "exp_ctrl",
                )
                self.assertEqual(rep.reclaimed_slot_total, 4000)
                ctrl_ranges = [r for r in new_snap.ranges if r.experiment_id == "exp_ctrl"]
                # Adjacent reclaimed segments coalesce into one compact control range [0,4000).
                self.assertIn((0, 4000), [(r.start_slot, r.end_slot) for r in ctrl_ranges])
                ok, allocated = ExclusiveSlotService(store).verify_snapshot_disjoint(new_snap)
                self.assertTrue(ok)
                self.assertEqual(allocated, 10_000)
            finally:
                store.close()

    def test_reclaim_creates_no_new_slots_and_each_slot_has_one_owner(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            store = SentinelSqliteStore(Path(tmpdir) / "r.sqlite3")
            try:
                allocs = (
                    AllocationQuota("exp_bad", 0.25),
                    AllocationQuota("exp_good", 0.25),
                    AllocationQuota("exp_ctrl", 0.50, is_control=True),
                )
                policy, snapshot = _build_policy(store, allocs, total_slots=1000)
                rep, _, new_snap = _trip(
                    store,
                    policy,
                    snapshot,
                    {
                        "exp_bad": (100, 40, 5),
                        "exp_good": (100, 10, 0),
                        "exp_ctrl": (200, 20, 0),
                    },
                    "exp_ctrl",
                )
                self.assertEqual(new_snap.total_slots, 1000)
                owners: dict[int, str] = {}
                for rng in new_snap.ranges:
                    for slot_id in range(rng.start_slot, rng.end_slot):
                        self.assertNotIn(slot_id, owners)
                        owners[slot_id] = rng.experiment_id
                self.assertEqual(len(owners), 1000)
                self.assertEqual(rep.reclaimed_slot_total, 250)
            finally:
                store.close()

    def test_repeated_reclaim_runs_do_not_add_slots(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            store = SentinelSqliteStore(Path(tmpdir) / "r.sqlite3")
            try:
                allocs = (
                    AllocationQuota("exp_bad1", 0.20),
                    AllocationQuota("exp_bad2", 0.20),
                    AllocationQuota("exp_good", 0.20),
                    AllocationQuota("exp_ctrl", 0.40, is_control=True),
                )
                policy, snapshot = _build_policy(store, allocs)
                rep1, policy1, snap1 = _trip(
                    store,
                    policy,
                    snapshot,
                    {
                        "exp_bad1": (1000, 300, 25),
                        "exp_bad2": (1000, 100, 1),
                        "exp_good": (1000, 100, 1),
                        "exp_ctrl": (2000, 200, 2),
                    },
                    "exp_ctrl",
                )
                self.assertEqual(rep1.breaker_state, BreakerState.TRIPPED)
                self.assertEqual(rep1.reclaimed_slot_total, 2000)
                self.assertEqual(rep1.tripped_credentials[0].reclaimed_slots, 2000)
                self.assertEqual(snap1.total_slots, 10_000)
                # Second cycle trips the remaining treatment; control grows cumulatively to 80% while
                # the pool size stays identical and no extra slots are created.
                rep2, policy2, snap2 = _trip(
                    store,
                    policy1,
                    snap1,
                    {
                        "exp_bad1": (0, 0, 0),
                        "exp_bad2": (1000, 300, 25),
                        "exp_good": (1000, 100, 1),
                        "exp_ctrl": (3000, 300, 3),
                    },
                    "exp_ctrl",
                )
                self.assertEqual(rep2.breaker_state, BreakerState.TRIPPED)
                # Credential for the second trip must report exactly exp_bad2's 2000 slots, proving
                # the multi-range control count entering this reclaim was accumulated, not overwritten.
                self.assertEqual(rep2.reclaimed_slot_total, 2000)
                self.assertEqual(rep2.tripped_credentials[0].experiment_id, "exp_bad2")
                self.assertEqual(rep2.tripped_credentials[0].reclaimed_slots, 2000)
                self.assertEqual(snap2.total_slots, 10_000)
                ok, allocated = ExclusiveSlotService(store).verify_snapshot_disjoint(snap2)
                self.assertTrue(ok)
                self.assertEqual(allocated, 10_000)
                final_counts: dict[str, int] = {}
                for r in snap2.ranges:
                    final_counts[r.experiment_id] = final_counts.get(r.experiment_id, 0) + r.slot_count
                self.assertEqual(final_counts, {"exp_ctrl": 8000, "exp_good": 2000, "exp_bad1": 0, "exp_bad2": 0})
                # exp_good interval remains pinned across both reclamation runs.
                good_before = next(
                    (r.start_slot, r.end_slot) for r in snapshot.ranges if r.experiment_id == "exp_good"
                )
                good_after = [
                    (r.start_slot, r.end_slot) for r in snap2.ranges if r.experiment_id == "exp_good"
                ]
                self.assertIn(good_before, good_after)
            finally:
                store.close()

    def test_reclaim_audit_reports_exact_quota_movement_and_pinned_experiments(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            store = SentinelSqliteStore(Path(tmpdir) / "r.sqlite3")
            try:
                allocs = (
                    AllocationQuota("exp_bad", 0.25),
                    AllocationQuota("exp_good", 0.25),
                    AllocationQuota("exp_ctrl", 0.50, is_control=True),
                )
                policy, snapshot = _build_policy(store, allocs)
                # Build the post-trip policy (bad zeroed, control absorbs the weight) directly.
                updated, _ = AbPolicyService(store).apply_rollback_allocations(
                    policy.policy_id,
                    expected_lock_version=policy.lock_version,
                    new_allocations=(
                        AllocationQuota("exp_bad", 0.0),
                        AllocationQuota("exp_good", 0.25),
                        AllocationQuota("exp_ctrl", 0.75, is_control=True),
                    ),
                )
                request = SlotReclaimRequest(
                    policy_id=policy.policy_id,
                    tripped_experiment_ids=("exp_bad",),
                    control_experiment_id="exp_ctrl",
                )
                new_snap, audit = ExclusiveSlotService.reclaim_in_place(snapshot, updated, request)
                self.assertIsInstance(audit, SlotReclaimAudit)
                self.assertEqual(audit.reclaimed_slot_total, 2500)
                self.assertEqual(audit.tripped_experiment_ids, ("exp_bad",))
                self.assertEqual(audit.healthy_experiments_pinned, ("exp_good",))
                self.assertTrue(audit.no_new_slots_created)
                self.assertTrue(audit.disjoint_verified)
                self.assertTrue(audit.fully_covered)
                self.assertEqual(
                    audit.before_slot_counts,
                    {"exp_bad": 2500, "exp_ctrl": 5000, "exp_good": 2500},
                )
                self.assertEqual(
                    audit.after_slot_counts,
                    {"exp_bad": 0, "exp_ctrl": 7500, "exp_good": 2500},
                )
                # The single reclaimed segment keeps the tripped experiment's exact interval.
                self.assertEqual(
                    [(r.start_slot, r.end_slot) for r in audit.reclaimed_segments],
                    [(0, 2500)],
                )
                self.assertTrue(all(r.experiment_id == "exp_ctrl" for r in audit.reclaimed_segments))
            finally:
                store.close()

    def test_direct_reclaim_function_rejects_cross_policy_request(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            store = SentinelSqliteStore(Path(tmpdir) / "r.sqlite3")
            try:
                allocs = (
                    AllocationQuota("exp_ctrl", 1.0, is_control=True),
                )
                policy, snapshot = _build_policy(store, allocs, total_slots=100)
                other_spec = LayerPolicySpec(
                    policy_id="pol-other",
                    channel_domain=policy.channel_domain,
                    schema_tag=policy.spec.schema_tag,
                    domain_salt=policy.spec.domain_salt,
                    total_slots=100,
                    effective_window=EffectiveWindow(3_000_000, 4_000_000),
                    allocations=allocs,
                    guardrail_thresholds={},
                )
                draft = AbPolicyService(store).register_draft(other_spec, allow_overlap=True)
                other_policy = AbPolicyService(store).activate(
                    draft.policy_id, expected_lock_version=1
                ).activated_policy
                req = SlotReclaimRequest(
                    policy_id="pol-other",
                    tripped_experiment_ids=(),
                    control_experiment_id="exp_ctrl",
                )
                with self.assertRaises(Exception):
                    ExclusiveSlotService.reclaim_in_place(snapshot, other_policy, req)
            finally:
                store.close()

    def test_invariant_guard_detects_manual_range_relocation(self) -> None:
        """A hand-built reclaim that moves a healthy interval must be rejected by the audit path."""
        with tempfile.TemporaryDirectory() as tmpdir:
            store = SentinelSqliteStore(Path(tmpdir) / "r.sqlite3")
            try:
                allocs = (
                    AllocationQuota("exp_bad", 0.25),
                    AllocationQuota("exp_good", 0.25),
                    AllocationQuota("exp_ctrl", 0.50, is_control=True),
                )
                policy, snapshot = _build_policy(store, allocs)
                # Simulate a corrupted reclaim where the healthy exp_good interval was relocated.
                corrupted = SlotPoolSnapshot(
                    snapshot_key="corrupt",
                    policy_id=snapshot.policy_id,
                    lock_version=snapshot.lock_version + 1,
                    policy_digest="deadbeef",
                    total_slots=10_000,
                    ranges=(
                        SlotRange("exp_ctrl", 0, 5000, is_control=True),
                        SlotRange("exp_good", 5000, 7500),  # moved from [7500,10000)
                        SlotRange("exp_bad", 7500, 7500),
                    ),
                )
                audit = SlotReclaimAudit(
                    policy_id=policy.policy_id,
                    control_experiment_id="exp_ctrl",
                    tripped_experiment_ids=("exp_bad",),
                    reclaimed_slot_total=2500,
                    before_slot_counts={},
                    after_slot_counts={},
                    disjoint_verified=True,
                    fully_covered=True,
                )
                breaker = StopLossBreakerService(store)._breaker
                with self.assertRaises(SlotReclaimInvariantError):
                    breaker._assert_reclaim_invariants(
                        snapshot,
                        corrupted,
                        audit,
                        2500,
                        {"exp_bad"},
                        "exp_ctrl",
                    )
            finally:
                store.close()


class TestTrafficReconciliation(unittest.TestCase):
    """Pre/post-trip traffic split reconciliation and cross-bucket stream detection."""

    def test_healthy_listeners_never_silently_rebucketed_any_trip_position(self) -> None:
        for tripped in ("exp_aaa", "exp_bbb", "exp_ccc"):
            with self.subTest(tripped=tripped):
                with tempfile.TemporaryDirectory() as tmpdir:
                    store = SentinelSqliteStore(Path(tmpdir) / f"r_{tripped}.sqlite3")
                    try:
                        allocs = (
                            AllocationQuota("exp_aaa", 0.20),
                            AllocationQuota("exp_bbb", 0.20),
                            AllocationQuota("exp_ccc", 0.20),
                            AllocationQuota("exp_ctrl", 0.40, is_control=True),
                        )
                        policy, snapshot = _build_policy(store, allocs)
                        reqs = [
                            ListenerRoutingRequest(f"L-{i}", "audiobook_main_feed", 1_100_000)
                            for i in range(2000)
                        ]
                        counts = {
                            "exp_aaa": (1000, 100, 1),
                            "exp_bbb": (1000, 100, 1),
                            "exp_ccc": (1000, 100, 1),
                            "exp_ctrl": (2000, 200, 2),
                        }
                        # Force the chosen treatment to breach via complaint + skip spike.
                        counts[tripped] = (1000, 300, 25)
                        rep, new_policy, new_snap = _trip(store, policy, snapshot, counts, "exp_ctrl", reqs)

                        rec = rep.reconciliation
                        self.assertIsNotNone(rec)
                        self.assertEqual(rec.status_code, "RECONCILED_CLEAN")
                        self.assertFalse(rec.healthy_listeners_rebucketed)
                        self.assertEqual(rec.cross_bucket_streams, ())
                        # Tripped listeners moved only into control; every other listener stayed.
                        self.assertGreater(rec.reclaimed_to_control, 0)
                        self.assertEqual(
                            rec.unchanged_assignments + rec.reclaimed_to_control,
                            rec.listeners_evaluated,
                        )
                    finally:
                        store.close()

    def test_reconciliation_detects_injected_healthy_cross_bucket_stream(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            store = SentinelSqliteStore(Path(tmpdir) / "r.sqlite3")
            try:
                allocs = (
                    AllocationQuota("exp_aaa", 0.25),
                    AllocationQuota("exp_bbb", 0.25),
                    AllocationQuota("exp_ctrl", 0.50, is_control=True),
                )
                policy, snapshot = _build_policy(store, allocs)
                reqs = [
                    ListenerRoutingRequest(f"L-{i}", "audiobook_main_feed", 1_100_000)
                    for i in range(500)
                ]
                rep, new_policy, new_snap = _trip(
                    store,
                    policy,
                    snapshot,
                    {
                        "exp_aaa": (1000, 300, 25),
                        "exp_bbb": (1000, 100, 1),
                        "exp_ctrl": (2000, 200, 2),
                    },
                    "exp_ctrl",
                    reqs,
                )
                # The real refresh is clean. Now fabricate a tampered snapshot that shifts exp_bbb.
                tampered_ranges = (
                    SlotRange("exp_ctrl", 0, 7500, is_control=True),
                    SlotRange("exp_bbb", 7500, 10000),  # exp_bbb silently relocated
                    SlotRange("exp_aaa", 10000, 10000),
                )
                tampered = SlotPoolSnapshot(
                    snapshot_key="tampered",
                    policy_id=new_policy.policy_id,
                    lock_version=new_policy.lock_version,
                    policy_digest=new_policy.policy_digest,
                    total_slots=10_000,
                    ranges=tampered_ranges,
                )
                report = reconcile_traffic_split(
                    policy_id=new_policy.policy_id,
                    previous_policy=policy,
                    previous_snapshot=snapshot,
                    updated_policy=new_policy,
                    updated_snapshot=tampered,
                    control_experiment_id="exp_ctrl",
                    tripped_experiment_ids=("exp_aaa",),
                    listener_requests=reqs,
                )
                self.assertTrue(report.healthy_listeners_rebucketed)
                self.assertEqual(report.status_code, "HEALTHY_CROSS_BUCKET_STREAM_DETECTED")
                self.assertGreater(len(report.cross_bucket_streams), 0)
                # The displacement leaks healthy listeners in both directions across the moved
                # boundary; every detected stream must involve the displaced healthy treatment.
                affected = {s.from_experiment_id for s in report.cross_bucket_streams}
                self.assertIn("exp_bbb", affected)
                # No stream may originate from the already-tripped bucket (those are the intended
                # reclaim path and must never be mis-flagged).
                self.assertTrue(all(s.from_experiment_id != "exp_aaa" for s in report.cross_bucket_streams))
                # All victim listener ids are real members of the cohort.
                victims = {s.listener_id for s in report.cross_bucket_streams}
                router = ListenerRouterService()
                before = {
                    d.listener_id: d.experiment_id
                    for d in router.assign_batch(reqs, policy=policy, snapshot=snapshot)[0]
                }
                self.assertTrue(all(lid in before for lid in victims))
                # The genuine (non-tampered) breaker refresh produces zero such streams.
                self.assertEqual(rep.reconciliation.cross_bucket_streams, ())
            finally:
                store.close()

    def test_no_listener_cohort_returns_structurally_complete_clean_report(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            store = SentinelSqliteStore(Path(tmpdir) / "r.sqlite3")
            try:
                allocs = (
                    AllocationQuota("exp_bad", 0.25),
                    AllocationQuota("exp_good", 0.25),
                    AllocationQuota("exp_ctrl", 0.50, is_control=True),
                )
                policy, snapshot = _build_policy(store, allocs)
                rep, _, _ = _trip(
                    store,
                    policy,
                    snapshot,
                    {
                        "exp_bad": (1000, 300, 25),
                        "exp_good": (1000, 100, 1),
                        "exp_ctrl": (2000, 200, 2),
                    },
                    "exp_ctrl",
                )
                rec = rep.reconciliation
                self.assertEqual(rec.status_code, "RECONCILED_NO_LISTENER_COHORT")
                self.assertEqual(rec.listeners_evaluated, 0)
                self.assertFalse(rec.healthy_listeners_rebucketed)
            finally:
                store.close()


if __name__ == "__main__":
    unittest.main()
