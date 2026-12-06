"""Unit tests for exclusive_slot_pool Hamilton rounding and DAG/cache invalidation."""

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
from audio_ab_sentinel.exclusive_slot_pool import (
    ExclusiveSlotService,
    SlotAllocationError,
    SlotRange,
    SlotRuleCycleError,
)


def _active_policy(
    store: SentinelSqliteStore,
    policy_id: str,
    allocations: tuple[AllocationQuota, ...],
    total_slots: int = 10_000,
    dag_deps: dict[str, tuple[str, ...]] | None = None,
):
    svc = AbPolicyService(store)
    spec = LayerPolicySpec(
        policy_id=policy_id,
        channel_domain="audiobook_main_feed",
        schema_tag="audio-ab-v1.8",
        domain_salt="salt-2026",
        total_slots=total_slots,
        effective_window=EffectiveWindow(1_000_000, 2_000_000),
        allocations=allocations,
        guardrail_thresholds={"max_skip_rate_lift": 0.035},
        dag_dependencies=dag_deps or {"skip_drop_guardrail": ("cuped_variance_est",)},
    )
    draft = svc.register_draft(spec, allow_overlap=True)
    return svc.activate(draft.policy_id, expected_lock_version=1).activated_policy


class TestExclusiveSlotPool(unittest.TestCase):
    """Tests for M2 exclusive_slot_pool."""

    def test_hamilton_quota_conserves_exact_total_slots(self) -> None:
        """Largest-Remainder Hamilton rounding sums exactly to total_slots across 3rds."""
        with tempfile.TemporaryDirectory() as tmpdir:
            store = SentinelSqliteStore(Path(tmpdir) / "slots.sqlite3")
            try:
                pol = _active_policy(
                    store,
                    "pol-ham",
                    allocations=(
                        AllocationQuota("exp_a", 1.0, is_control=True),
                        AllocationQuota("exp_b", 1.0),
                        AllocationQuota("exp_c", 1.0),
                    ),
                    total_slots=10_000,
                )
                svc = ExclusiveSlotService(store)
                counts = svc.compute_hamilton_counts(pol)
                self.assertEqual(sum(counts.values()), 10_000)
                self.assertEqual(counts, {"exp_a": 3334, "exp_b": 3333, "exp_c": 3333})
            finally:
                store.close()

    def test_zero_overlap_disjoint_bitmap_across_allocated_ranges(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            store = SentinelSqliteStore(Path(tmpdir) / "slots.sqlite3")
            try:
                pol = _active_policy(
                    store,
                    "pol-disjoint",
                    allocations=(
                        AllocationQuota("exp_ctrl", 0.5, is_control=True),
                        AllocationQuota("exp_v1", 0.25),
                        AllocationQuota("exp_v2", 0.25),
                    ),
                    total_slots=1_000,
                )
                svc = ExclusiveSlotService(store)
                snap = svc.allocate_snapshot(pol)
                ok, allocated = svc.verify_snapshot_disjoint(snap)
                self.assertTrue(ok)
                self.assertEqual(allocated, 1_000)
            finally:
                store.close()

    def test_overlapping_custom_ranges_detected_and_rejected(self) -> None:
        bad_ranges = (
            SlotRange("exp_a", 0, 600, is_control=True),
            SlotRange("exp_b", 500, 1000, is_control=False),
        )
        with self.assertRaises(SlotAllocationError):
            ExclusiveSlotService.verify_custom_ranges(bad_ranges, 1000)

    def test_policy_change_invalidates_slot_cache_snapshot(self) -> None:
        """updating policy allocations purges old slot snapshot and forces fresh build."""
        with tempfile.TemporaryDirectory() as tmpdir:
            store = SentinelSqliteStore(Path(tmpdir) / "slots.sqlite3")
            try:
                pol_svc = AbPolicyService(store)
                slot_svc = ExclusiveSlotService(store)
                pol = _active_policy(
                    store,
                    "pol-cache",
                    allocations=(
                        AllocationQuota("exp_ctrl", 0.5, is_control=True),
                        AllocationQuota("exp_v1", 0.5),
                    ),
                    total_slots=1_000,
                )
                s1 = slot_svc.allocate_snapshot(pol)
                self.assertFalse(s1.cache_hit)
                s1_hit = slot_svc.allocate_snapshot(pol)
                self.assertTrue(s1_hit.cache_hit)

                pol2, purged = pol_svc.apply_rollback_allocations(
                    pol.policy_id,
                    expected_lock_version=pol.lock_version,
                    new_allocations=(
                        AllocationQuota("exp_ctrl", 1.0, is_control=True),
                        AllocationQuota("exp_v1", 0.0),
                    ),
                )
                self.assertEqual(purged, 1)
                s2 = slot_svc.allocate_snapshot(pol2)
                self.assertFalse(s2.cache_hit)
                self.assertNotEqual(s2.snapshot_key, s1.snapshot_key)
                ctrl_rng = next(r for r in s2.ranges if r.experiment_id == "exp_ctrl")
                self.assertEqual(ctrl_rng.slot_count, 1_000)
            finally:
                store.close()

    def test_cycle_in_policy_dag_raises_error(self) -> None:
        """cyclic guardrail/slot dependency graph raises SlotRuleCycleError."""
        with tempfile.TemporaryDirectory() as tmpdir:
            store = SentinelSqliteStore(Path(tmpdir) / "slots.sqlite3")
            try:
                pol = _active_policy(
                    store,
                    "pol-cyc",
                    allocations=(AllocationQuota("exp_ctrl", 1.0, is_control=True),),
                    dag_deps={"a": ("b",), "b": ("a",)},
                )
                slot_svc = ExclusiveSlotService(store)
                with self.assertRaises(SlotRuleCycleError):
                    slot_svc.allocate_snapshot(pol)
            finally:
                store.close()

    def test_zero_weight_experiment_receives_empty_zero_slot_range(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            store = SentinelSqliteStore(Path(tmpdir) / "slots.sqlite3")
            try:
                pol = _active_policy(
                    store,
                    "pol-zero",
                    allocations=(
                        AllocationQuota("exp_ctrl", 1.0, is_control=True),
                        AllocationQuota("exp_paused", 0.0),
                    ),
                    total_slots=500,
                )
                slot_svc = ExclusiveSlotService(store)
                snap = slot_svc.allocate_snapshot(pol)
                paused = next(r for r in snap.ranges if r.experiment_id == "exp_paused")
                self.assertEqual(paused.slot_count, 0)
                self.assertFalse(paused.contains(0))
            finally:
                store.close()


if __name__ == "__main__":
    unittest.main()
