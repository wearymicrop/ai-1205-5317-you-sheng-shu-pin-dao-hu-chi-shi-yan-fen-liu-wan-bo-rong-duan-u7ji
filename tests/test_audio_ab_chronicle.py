"""Unit tests for audio_ab_chronicle lifecycle persistence and conservation audits."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from audio_ab_sentinel.ab_policy_versioner import AbPolicyService
from audio_ab_sentinel.audio_ab_chronicle import AudioChronicleService
from audio_ab_sentinel.core import SentinelSqliteStore, read_sentinel_config
from audio_ab_sentinel.listener_salt_router import ListenerRoutingRequest


def _project_root() -> Path:
    return Path(__file__).resolve().parents[1]


class TestAudioAbChronicle(unittest.TestCase):
    """Tests for M7 audio_ab_chronicle."""

    def _load_sample(self, name: str) -> dict:
        with (_project_root() / "sample_data" / name).open("r", encoding="utf-8") as fh:
            return json.load(fh)

    def test_healthy_cycle_persists_armed_chronicle_with_zero_overlap(self) -> None:
        cfg = read_sentinel_config(_project_root() / "configs/sentinel_ab_policy.json")
        sample = self._load_sample("healthy_experiments.json")
        with tempfile.TemporaryDirectory() as tmpdir:
            store = SentinelSqliteStore(Path(tmpdir) / "chronicle.sqlite3")
            try:
                pol = AbPolicyService(store).ensure_default_policy(cfg, now_ms=sample["now_ms"])
                svc = AudioChronicleService(store)
                reqs = [
                    ListenerRoutingRequest(lid, pol.channel_domain, sample["now_ms"])
                    for lid in sample["listener_ids"]
                ]
                receipt = svc.run_cycle(
                    chronicle_id=sample["chronicle_id"],
                    policy=pol,
                    listener_requests=reqs,
                    metric_samples=sample["metric_samples"],
                    bucket_counts=sample["bucket_counts"],
                    now_ms=sample["now_ms"],
                )
                self.assertFalse(receipt.overlap_detected)
                self.assertEqual(receipt.allocated_slots, 10_000)
                self.assertEqual(receipt.breaker_state, "ARMED")
                self.assertEqual(receipt.tripped_experiments, ())
            finally:
                store.close()

    def test_degraded_cycle_trips_breaker_and_blocks_leaked_cuped(self) -> None:
        cfg = read_sentinel_config(_project_root() / "configs/sentinel_ab_policy.json")
        sample = self._load_sample("degraded_experiments.json")
        with tempfile.TemporaryDirectory() as tmpdir:
            store = SentinelSqliteStore(Path(tmpdir) / "chronicle.sqlite3")
            try:
                pol = AbPolicyService(store).ensure_default_policy(cfg, now_ms=sample["now_ms"])
                svc = AudioChronicleService(store)
                reqs = [
                    ListenerRoutingRequest(lid, pol.channel_domain, sample["now_ms"])
                    for lid in sample["listener_ids"]
                ]
                receipt = svc.run_cycle(
                    chronicle_id=sample["chronicle_id"],
                    policy=pol,
                    listener_requests=reqs,
                    metric_samples=sample["metric_samples"],
                    bucket_counts=sample["bucket_counts"],
                    now_ms=sample["now_ms"],
                )
                self.assertEqual(receipt.cuped_leaked_rejected, 1)
                self.assertEqual(receipt.breaker_state, "TRIPPED")
                self.assertEqual(receipt.tripped_experiments, ("exp_cliffhanger_rerank",))
                self.assertFalse(receipt.overlap_detected)
                self.assertEqual(receipt.allocated_slots, 10_000)
            finally:
                store.close()

    def test_conservation_audit_verifies_disjoint_slots_and_wal_transitions(self) -> None:
        cfg = read_sentinel_config(_project_root() / "configs/sentinel_ab_policy.json")
        sample = self._load_sample("degraded_experiments.json")
        with tempfile.TemporaryDirectory() as tmpdir:
            store = SentinelSqliteStore(Path(tmpdir) / "chronicle.sqlite3")
            try:
                pol_svc = AbPolicyService(store)
                pol = pol_svc.ensure_default_policy(cfg, now_ms=sample["now_ms"])
                svc = AudioChronicleService(store)
                reqs = [
                    ListenerRoutingRequest(lid, pol.channel_domain, sample["now_ms"])
                    for lid in sample["listener_ids"]
                ]
                svc.run_cycle(
                    chronicle_id=sample["chronicle_id"],
                    policy=pol,
                    listener_requests=reqs,
                    metric_samples=sample["metric_samples"],
                    bucket_counts=sample["bucket_counts"],
                    now_ms=sample["now_ms"],
                )
                updated_pol = pol_svc.get_active(pol.channel_domain)
                assert updated_pol is not None
                audit = svc.audit_conservation(sample["chronicle_id"], updated_pol)
                self.assertTrue(audit.disjoint_verified)
                self.assertEqual(audit.allocated_slots, 10_000)
                self.assertGreaterEqual(audit.transition_count, 4)
                self.assertEqual(audit.trip_record_count, 1)
            finally:
                store.close()

    def test_summary_aggregates_chronicles_and_trips(self) -> None:
        cfg = read_sentinel_config(_project_root() / "configs/sentinel_ab_policy.json")
        healthy = self._load_sample("healthy_experiments.json")
        degraded = self._load_sample("degraded_experiments.json")
        with tempfile.TemporaryDirectory() as tmpdir:
            store = SentinelSqliteStore(Path(tmpdir) / "chronicle.sqlite3")
            try:
                pol_svc = AbPolicyService(store)
                pol = pol_svc.ensure_default_policy(cfg, now_ms=healthy["now_ms"])
                svc = AudioChronicleService(store)
                svc.run_cycle(
                    chronicle_id="c1", policy=pol, listener_requests=[],
                    metric_samples=healthy["metric_samples"], bucket_counts=healthy["bucket_counts"],
                    now_ms=healthy["now_ms"],
                )
                svc.run_cycle(
                    chronicle_id="c2", policy=pol, listener_requests=[],
                    metric_samples=degraded["metric_samples"], bucket_counts=degraded["bucket_counts"],
                    now_ms=degraded["now_ms"],
                )
                rep = svc.summary()
                self.assertEqual(rep.wal_mode.lower(), "wal")
                self.assertEqual(rep.chronicle_count, 2)
                self.assertEqual(rep.total_trips, 1)
            finally:
                store.close()

    def test_unknown_chronicle_audit_raises_key_error(self) -> None:
        cfg = read_sentinel_config(_project_root() / "configs/sentinel_ab_policy.json")
        with tempfile.TemporaryDirectory() as tmpdir:
            store = SentinelSqliteStore(Path(tmpdir) / "chronicle.sqlite3")
            try:
                pol = AbPolicyService(store).ensure_default_policy(cfg)
                svc = AudioChronicleService(store)
                with self.assertRaises(KeyError):
                    svc.audit_conservation("missing-chronicle", pol)
            finally:
                store.close()

    def test_second_cycle_on_same_policy_reuses_slot_snapshot_cache(self) -> None:
        cfg = read_sentinel_config(_project_root() / "configs/sentinel_ab_policy.json")
        healthy = self._load_sample("healthy_experiments.json")
        with tempfile.TemporaryDirectory() as tmpdir:
            store = SentinelSqliteStore(Path(tmpdir) / "chronicle.sqlite3")
            try:
                pol = AbPolicyService(store).ensure_default_policy(cfg, now_ms=healthy["now_ms"])
                svc = AudioChronicleService(store)
                svc.run_cycle(
                    chronicle_id="c1", policy=pol, listener_requests=[],
                    metric_samples=healthy["metric_samples"], bucket_counts=healthy["bucket_counts"],
                )
                self.assertEqual(store.count_slot_snapshots(), 1)
                svc.run_cycle(
                    chronicle_id="c2", policy=pol, listener_requests=[],
                    metric_samples=healthy["metric_samples"], bucket_counts=healthy["bucket_counts"],
                )
                self.assertEqual(store.count_slot_snapshots(), 1)
            finally:
                store.close()


if __name__ == "__main__":
    unittest.main()
