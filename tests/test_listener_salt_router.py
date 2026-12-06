"""Unit tests for listener_salt_router deterministic bucketing and SRM auditing."""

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
from audio_ab_sentinel.exclusive_slot_pool import ExclusiveSlotService
from audio_ab_sentinel.listener_salt_router import (
    ListenerRouterService,
    ListenerRoutingRequest,
)
from audio_ab_sentinel.listener_salt_router.contracts import RoutingDecision
from audio_ab_sentinel.listener_salt_router.salt_hasher import audit_sample_ratio_mismatch


def _setup(tmpdir: str, salt: str = "audiobook-salt-v1"):
    store = SentinelSqliteStore(Path(tmpdir) / "router.sqlite3")
    pol_svc = AbPolicyService(store)
    slot_svc = ExclusiveSlotService(store)
    spec = LayerPolicySpec(
        policy_id="pol-router",
        channel_domain="audiobook_main_feed",
        schema_tag="audio-ab-v1.8",
        domain_salt=salt,
        total_slots=10_000,
        effective_window=EffectiveWindow(1_000_000, 2_000_000),
        allocations=(
            AllocationQuota("exp_ctrl", 0.5, is_control=True),
            AllocationQuota("exp_v1", 0.25),
            AllocationQuota("exp_v2", 0.25),
        ),
        guardrail_thresholds={"srm_alpha": 0.001},
    )
    draft = pol_svc.register_draft(spec)
    pol = pol_svc.activate(draft.policy_id, expected_lock_version=1).activated_policy
    snap = slot_svc.allocate_snapshot(pol)
    return store, pol, snap


class TestListenerSaltRouter(unittest.TestCase):
    """Tests for M3 listener_salt_router."""

    def test_routing_is_deterministic_for_same_listener(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            store, pol, snap = _setup(tmpdir)
            try:
                router = ListenerRouterService()
                req = ListenerRoutingRequest("listener-8812", "audiobook_main_feed", 1_100_000)
                d1 = router.assign(req, policy=pol, snapshot=snap)
                d2 = router.assign(req, policy=pol, snapshot=snap)
                self.assertEqual(d1.slot_id, d2.slot_id)
                self.assertEqual(d1.experiment_id, d2.experiment_id)
            finally:
                store.close()

    def test_different_salts_decorrelate_listener_slots(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            store1, p1, s1 = _setup(tmpdir, salt="salt-alpha")
            try:
                pass
            finally:
                store1.close()
        with tempfile.TemporaryDirectory() as tmpdir2:
            store2, p2, s2 = _setup(tmpdir2, salt="salt-beta")
            try:
                router = ListenerRouterService()
                slots_1 = [
                    router.assign(ListenerRoutingRequest(f"U-{i}", "audiobook_main_feed", 1_100_000), policy=p1, snapshot=s1).slot_id
                    for i in range(20)
                ]
                slots_2 = [
                    router.assign(ListenerRoutingRequest(f"U-{i}", "audiobook_main_feed", 1_100_000), policy=p2, snapshot=s2).slot_id
                    for i in range(20)
                ]
                self.assertNotEqual(slots_1, slots_2)
            finally:
                store2.close()

    def test_large_batch_routing_passes_srm_balance(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            store, pol, snap = _setup(tmpdir)
            try:
                router = ListenerRouterService()
                reqs = [
                    ListenerRoutingRequest(f"listener-{i}", "audiobook_main_feed", 1_100_000)
                    for i in range(600)
                ]
                decs, srm = router.assign_batch(reqs, policy=pol, snapshot=snap)
                self.assertEqual(len(decs), 600)
                self.assertFalse(srm.srm_alert)
                self.assertEqual(srm.status_code, "TRAFFIC_BALANCED")
                self.assertGreaterEqual(srm.g_test_stat, 0.0)
                summary = router.distribution_summary(decs, snap)
                self.assertEqual(summary["total_routed"], 600)
                self.assertAlmostEqual(summary["experiments"]["exp_ctrl"]["target_share"], 0.5)
            finally:
                store.close()

    def test_skewed_traffic_triggers_srm_alert(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            store, pol, snap = _setup(tmpdir)
            try:
                skewed = [
                    RoutingDecision(
                        listener_id=f"L-{i}",
                        slot_id=0,
                        experiment_id="exp_ctrl",
                        is_control=True,
                        policy_id=pol.policy_id,
                        policy_digest=pol.policy_digest,
                    )
                    for i in range(200)
                ]
                srm = audit_sample_ratio_mismatch(skewed, snap, srm_alpha=0.001)
                self.assertTrue(srm.srm_alert)
                self.assertEqual(srm.status_code, "SRM_SKEW_DETECTED")
            finally:
                store.close()

    def test_empty_request_batch_returns_empty_traffic_segment(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            store, pol, snap = _setup(tmpdir)
            try:
                router = ListenerRouterService()
                decs, srm = router.assign_batch([], policy=pol, snapshot=snap)
                self.assertEqual(decs, [])
                self.assertEqual(srm.status_code, "EMPTY_TRAFFIC_SEGMENT")
                self.assertFalse(srm.srm_alert)
            finally:
                store.close()

    def test_exclusive_assignment_maps_each_listener_to_single_experiment(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            store, pol, snap = _setup(tmpdir)
            try:
                router = ListenerRouterService()
                decs, _ = router.assign_batch(
                    [ListenerRoutingRequest(f"L-{i}", "audiobook_main_feed", 1_100_000) for i in range(50)],
                    policy=pol,
                    snapshot=snap,
                )
                valid_exps = {r.experiment_id for r in snap.ranges}
                self.assertTrue(all(d.experiment_id in valid_exps for d in decs))
                self.assertTrue(all(0 <= d.slot_id < 10_000 for d in decs))
            finally:
                store.close()


if __name__ == "__main__":
    unittest.main()
