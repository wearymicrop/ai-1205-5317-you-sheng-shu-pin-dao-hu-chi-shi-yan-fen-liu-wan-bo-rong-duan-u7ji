"""Unit tests for ab_policy_versioner UTC effective windows and CAS locking."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from audio_ab_sentinel.ab_policy_versioner import (
    AbPolicyService,
    AllocationQuota,
    EffectiveWindow,
    LayerPolicySpec,
    StalePolicyCommitError,
    WindowOverlapError,
)
from audio_ab_sentinel.core import SentinelSqliteStore


def _spec(policy_id: str, start_ms: int, end_ms: int) -> LayerPolicySpec:
    return LayerPolicySpec(
        policy_id=policy_id,
        channel_domain="audiobook_main_feed",
        schema_tag="audio-ab-v1.8",
        domain_salt="salt-2026",
        total_slots=10_000,
        effective_window=EffectiveWindow(start_ms, end_ms),
        allocations=(
            AllocationQuota("exp_ctrl", 0.5, is_control=True),
            AllocationQuota("exp_treat", 0.5, is_control=False),
        ),
        guardrail_thresholds={"max_skip_rate_lift": 0.035},
    )


class TestAbPolicyVersioner(unittest.TestCase):
    """Tests for M1 ab_policy_versioner."""

    def test_overlapping_effective_windows_rejected(self) -> None:
        """overlapping half-open UTC effective windows must raise WindowOverlapError."""
        with tempfile.TemporaryDirectory() as tmpdir:
            store = SentinelSqliteStore(Path(tmpdir) / "policy.sqlite3")
            try:
                svc = AbPolicyService(store)
                svc.register_draft(_spec("pol-1", 10_000, 20_000))
                with self.assertRaises(WindowOverlapError) as ctx:
                    svc.register_draft(_spec("pol-2", 15_000, 25_000))
                self.assertIn("pol-1", ctx.exception.conflicting_policy_ids)
            finally:
                store.close()

    def test_adjacent_half_open_windows_allowed(self) -> None:
        """contiguous [10000, 20000) and [20000, 30000) share boundary without overlap."""
        with tempfile.TemporaryDirectory() as tmpdir:
            store = SentinelSqliteStore(Path(tmpdir) / "policy.sqlite3")
            try:
                svc = AbPolicyService(store)
                svc.register_draft(_spec("pol-1", 10_000, 20_000))
                p2 = svc.register_draft(_spec("pol-2", 20_000, 30_000))
                self.assertEqual(p2.policy_id, "pol-2")
            finally:
                store.close()

    def test_stale_lock_version_rejected(self) -> None:
        """stale expected_lock_version cannot overwrite promoted policy."""
        with tempfile.TemporaryDirectory() as tmpdir:
            store = SentinelSqliteStore(Path(tmpdir) / "policy.sqlite3")
            try:
                svc = AbPolicyService(store)
                draft = svc.register_draft(_spec("pol-cas", 10_000, 20_000))
                receipt = svc.activate(draft.policy_id, expected_lock_version=1)
                self.assertEqual(receipt.activated_policy.lock_version, 2)
                with self.assertRaises(StalePolicyCommitError) as ctx:
                    svc.activate(draft.policy_id, expected_lock_version=1)
                self.assertEqual(ctx.exception.expected_lock, 1)
                self.assertEqual(ctx.exception.current_lock, 2)
            finally:
                store.close()

    def test_activating_new_policy_supersedes_previous_active(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            store = SentinelSqliteStore(Path(tmpdir) / "policy.sqlite3")
            try:
                svc = AbPolicyService(store)
                svc.register_draft(_spec("pol-1", 10_000, 20_000))
                svc.activate("pol-1", expected_lock_version=1)
                svc.register_draft(_spec("pol-2", 20_000, 30_000))
                svc.activate("pol-2", expected_lock_version=1)
                active = svc.get_active("audiobook_main_feed")
                self.assertIsNotNone(active)
                assert active is not None
                self.assertEqual(active.policy_id, "pol-2")
                by_id = {p.policy_id: p for p in svc.list_all()}
                self.assertEqual(by_id["pol-1"].state, "SUPERSEDED")
                self.assertEqual(by_id["pol-2"].state, "ACTIVE")
            finally:
                store.close()

    def test_wal_propagation_entries_logged_on_activation(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            store = SentinelSqliteStore(Path(tmpdir) / "policy.sqlite3")
            try:
                svc = AbPolicyService(store)
                svc.register_draft(_spec("pol-wal", 10_000, 20_000))
                rec = svc.activate("pol-wal", expected_lock_version=1)
                self.assertEqual(store.journal_mode().lower(), "wal")
                self.assertIn("exclusive_slot_pool", rec.propagated_modules)
                self.assertIn("skip_drop_guardrail", rec.propagated_modules)
                logs = store.list_transitions("pol-wal")
                self.assertGreaterEqual(len(logs), 3)
            finally:
                store.close()

    def test_invalid_window_and_zero_weight_rejected(self) -> None:
        with self.assertRaises(ValueError):
            EffectiveWindow(5_000, 5_000)
        with self.assertRaises(ValueError):
            AllocationQuota("bad", -0.1)


if __name__ == "__main__":
    unittest.main()
