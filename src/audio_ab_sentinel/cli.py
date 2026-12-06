"""Command-line interface for audio_ab_sentinel exclusive routing and stop-loss governance."""

from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
from dataclasses import asdict
from pathlib import Path
from typing import Any

from audio_ab_sentinel.ab_policy_versioner import (
    AbPolicyService,
    AllocationQuota,
    EffectiveWindow,
    LayerPolicySpec,
    WindowOverlapError,
)
from audio_ab_sentinel.audio_ab_chronicle import AudioChronicleService
from audio_ab_sentinel.core import OptimisticLockError, SentinelSqliteStore, read_sentinel_config
from audio_ab_sentinel.cuped_variance_est import CupedService
from audio_ab_sentinel.exclusive_slot_pool import ExclusiveSlotService
from audio_ab_sentinel.listener_salt_router import ListenerRoutingRequest
from audio_ab_sentinel.skip_drop_guardrail import GuardrailService


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[2]


def _load_json(path: Path) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as fh:
        return json.load(fh)


def _to_requests(listener_ids: list[str], channel_domain: str, ts_ms: int) -> list[ListenerRoutingRequest]:
    return [
        ListenerRoutingRequest(listener_id=lid, channel_domain=channel_domain, request_ts_ms=ts_ms)
        for lid in listener_ids
    ]


def _run_demo(args: argparse.Namespace) -> dict[str, Any]:
    root = _repo_root()
    cfg = read_sentinel_config(Path(args.config or root / "configs/sentinel_ab_policy.json"))
    sample = _load_json(Path(args.input or root / "sample_data/healthy_experiments.json"))

    with tempfile.TemporaryDirectory() as tmpdir:
        db_path = args.db or str(Path(tmpdir) / "sentinel_demo.sqlite3")
        store = SentinelSqliteStore(db_path)
        try:
            policy_svc = AbPolicyService(store)
            chronicle_svc = AudioChronicleService(store)
            policy = policy_svc.ensure_default_policy(cfg, now_ms=int(sample["now_ms"]))
            reqs = _to_requests(sample["listener_ids"], policy.channel_domain, int(sample["now_ms"]))
            receipt = chronicle_svc.run_cycle(
                chronicle_id=sample["chronicle_id"],
                policy=policy,
                listener_requests=reqs,
                metric_samples=sample["metric_samples"],
                bucket_counts=sample["bucket_counts"],
                now_ms=int(sample["now_ms"]),
            )
            audit = chronicle_svc.audit_conservation(sample["chronicle_id"], policy)
            return {
                "command": "demo",
                "wal_mode": store.journal_mode(),
                "receipt": {
                    "chronicle_id": receipt.chronicle_id,
                    "policy_id": receipt.policy_id,
                    "lock_version": receipt.lock_version,
                    "overlap_detected": receipt.overlap_detected,
                    "allocated_slots": receipt.allocated_slots,
                    "total_slots": receipt.total_slots,
                    "srm_alert": receipt.srm_alert,
                    "breaker_state": receipt.breaker_state,
                    "tripped_experiments": list(receipt.tripped_experiments),
                },
                "conservation_audit": asdict(audit),
            }
        finally:
            store.close()


def _run_degraded(args: argparse.Namespace) -> dict[str, Any]:
    root = _repo_root()
    cfg = read_sentinel_config(Path(args.config or root / "configs/sentinel_ab_policy.json"))
    sample = _load_json(Path(args.input or root / "sample_data/degraded_experiments.json"))

    with tempfile.TemporaryDirectory() as tmpdir:
        db_path = args.db or str(Path(tmpdir) / "sentinel_degraded.sqlite3")
        store = SentinelSqliteStore(db_path)
        try:
            policy_svc = AbPolicyService(store)
            chronicle_svc = AudioChronicleService(store)
            policy = policy_svc.ensure_default_policy(cfg, now_ms=int(sample["now_ms"]))

            overlap_blocked = False
            try:
                overlapping_spec = LayerPolicySpec(
                    policy_id="overlap-candidate",
                    channel_domain=policy.channel_domain,
                    schema_tag=policy.spec.schema_tag,
                    domain_salt=policy.spec.domain_salt,
                    total_slots=policy.spec.total_slots,
                    effective_window=EffectiveWindow(
                        effective_from_ms=policy.spec.effective_window.effective_from_ms + 1_000,
                        effective_to_ms=policy.spec.effective_window.effective_to_ms + 1_000,
                    ),
                    allocations=policy.spec.allocations,
                    guardrail_thresholds=policy.spec.guardrail_thresholds,
                )
                policy_svc.register_draft(overlapping_spec)
            except WindowOverlapError:
                overlap_blocked = True

            stale_lock_blocked = False
            try:
                policy_svc.activate(policy.policy_id, expected_lock_version=1)
            except OptimisticLockError:
                stale_lock_blocked = True

            reqs = _to_requests(sample["listener_ids"], policy.channel_domain, int(sample["now_ms"]))
            receipt = chronicle_svc.run_cycle(
                chronicle_id=sample["chronicle_id"],
                policy=policy,
                listener_requests=reqs,
                metric_samples=sample["metric_samples"],
                bucket_counts=sample["bucket_counts"],
                now_ms=int(sample["now_ms"]),
            )
            return {
                "command": "degraded",
                "overlap_window_blocked": overlap_blocked,
                "stale_lock_blocked": stale_lock_blocked,
                "cuped_leaked_rejected": receipt.cuped_leaked_rejected,
                "breaker_state": receipt.breaker_state,
                "tripped_experiments": list(receipt.tripped_experiments),
                "allocated_slots": receipt.allocated_slots,
                "total_slots": receipt.total_slots,
                "overlap_detected": receipt.overlap_detected,
                "final_ranges": receipt.snapshot_payload["final_ranges"],
            }
        finally:
            store.close()


def _run_allocate_slots(args: argparse.Namespace) -> dict[str, Any]:
    root = _repo_root()
    cfg = read_sentinel_config(Path(args.config or root / "configs/sentinel_ab_policy.json"))
    spec_data = _load_json(Path(args.spec)) if args.spec else {}
    raw_allocs = spec_data.get("allocations", cfg["default_allocations"])
    total_slots = int(args.total_slots or spec_data.get("total_slots", cfg["total_slots"]))

    with tempfile.TemporaryDirectory() as tmpdir:
        store = SentinelSqliteStore(Path(tmpdir) / "slots.sqlite3")
        try:
            policy_svc = AbPolicyService(store)
            slot_svc = ExclusiveSlotService(store)
            allocs = tuple(
                AllocationQuota(
                    experiment_id=str(item["experiment_id"]),
                    weight=float(item["weight"]),
                    is_control=bool(item.get("is_control", False)),
                )
                for item in raw_allocs
            )
            spec = LayerPolicySpec(
                policy_id=spec_data.get("policy_id", "adhoc-slot-policy"),
                channel_domain=cfg["channel_domain"],
                schema_tag=cfg["schema_tag"],
                domain_salt=cfg["domain_salt"],
                total_slots=total_slots,
                effective_window=EffectiveWindow(1_000_000, 86_400_000),
                allocations=allocs,
                guardrail_thresholds=cfg["guardrail_thresholds"],
            )
            draft = policy_svc.register_draft(spec)
            active = policy_svc.activate(draft.policy_id, expected_lock_version=1).activated_policy
            snap = slot_svc.allocate_snapshot(active)
            disjoint, allocated = slot_svc.verify_snapshot_disjoint(snap)
            return {
                "command": "allocate-slots",
                "total_slots": snap.total_slots,
                "allocated_slots": allocated,
                "disjoint": disjoint,
                "ranges": [asdict(r) for r in snap.ranges],
            }
        finally:
            store.close()


def _run_evaluate_guardrail(args: argparse.Namespace) -> dict[str, Any]:
    root = _repo_root()
    cfg = read_sentinel_config(Path(args.config or root / "configs/sentinel_ab_policy.json"))
    sample = _load_json(Path(args.input))
    store = SentinelSqliteStore(args.db)
    try:
        policy_svc = AbPolicyService(store)
        chronicle_svc = AudioChronicleService(store)
        policy = policy_svc.ensure_default_policy(cfg, now_ms=int(sample["now_ms"]))
        reqs = _to_requests(sample.get("listener_ids", []), policy.channel_domain, int(sample["now_ms"]))
        receipt = chronicle_svc.run_cycle(
            chronicle_id=args.chronicle_id or sample.get("chronicle_id", f"chr-{sample['now_ms']}"),
            policy=policy,
            listener_requests=reqs,
            metric_samples=sample["metric_samples"],
            bucket_counts=sample["bucket_counts"],
            now_ms=int(sample["now_ms"]),
        )
        return {
            "command": "evaluate-guardrail",
            "chronicle_id": receipt.chronicle_id,
            "breaker_state": receipt.breaker_state,
            "tripped_experiments": list(receipt.tripped_experiments),
            "guardrail_batch": receipt.snapshot_payload["guardrail_batch"],
        }
    finally:
        store.close()


def _run_audit_chronicle(args: argparse.Namespace) -> dict[str, Any]:
    store = SentinelSqliteStore(args.db)
    try:
        policy_svc = AbPolicyService(store)
        chronicle_svc = AudioChronicleService(store)
        policy = policy_svc.get_active()
        if policy is None:
            raise KeyError("No active policy in store")
        audit = chronicle_svc.audit_conservation(args.chronicle_id, policy)
        return {"command": "audit-chronicle", "audit": asdict(audit)}
    finally:
        store.close()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="audio-sentinel",
        description="Audiobook channel exclusive A/B slot routing and stop-loss sentinel CLI",
    )
    sub = parser.add_subparsers(dest="subcommand", required=True)

    p_demo = sub.add_parser("demo", help="Run healthy audiobook A/B lifecycle demo")
    p_demo.add_argument("--input", help="Path to experiment telemetry JSON")
    p_demo.add_argument("--config", help="Path to sentinel policy JSON")
    p_demo.add_argument("--db", help="Optional SQLite WAL path")

    p_deg = sub.add_parser("degraded", help="Run degraded scenario (overlap, stale lock, CUPED leak, breaker trip)")
    p_deg.add_argument("--input", help="Path to degraded telemetry JSON")
    p_deg.add_argument("--config", help="Path to sentinel policy JSON")
    p_deg.add_argument("--db", help="Optional SQLite WAL path")

    p_alloc = sub.add_parser("allocate-slots", help="Allocate Hamilton exclusive slots")
    p_alloc.add_argument("--spec", help="Optional allocation spec JSON")
    p_alloc.add_argument("--config", help="Policy config JSON")
    p_alloc.add_argument("--total-slots", type=int, help="Total exclusive slot pool size")

    p_eval = sub.add_parser("evaluate-guardrail", help="Run CUPED + SPRT guardrail evaluation and breaker")
    p_eval.add_argument("--input", required=True, help="Telemetry JSON path")
    p_eval.add_argument("--db", default=os.environ.get("SENTINEL_DB_PATH", "/tmp/audio_ab_sentinel.sqlite3"))
    p_eval.add_argument("--config", help="Policy config JSON")
    p_eval.add_argument("--chronicle-id", help="Chronicle snapshot ID")

    p_aud = sub.add_parser("audit-chronicle", help="Audit slot conservation for a logged chronicle")
    p_aud.add_argument("--chronicle-id", required=True, help="Logged chronicle ID")
    p_aud.add_argument("--db", default=os.environ.get("SENTINEL_DB_PATH", "/tmp/audio_ab_sentinel.sqlite3"))
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    handlers = {
        "demo": _run_demo,
        "degraded": _run_degraded,
        "allocate-slots": _run_allocate_slots,
        "evaluate-guardrail": _run_evaluate_guardrail,
        "audit-chronicle": _run_audit_chronicle,
    }
    try:
        payload = handlers[args.subcommand](args)
        print(json.dumps(payload, ensure_ascii=False, indent=2))
        return 0
    except (OptimisticLockError, WindowOverlapError, KeyError, ValueError) as exc:
        print(json.dumps({"error": type(exc).__name__, "detail": str(exc)}, ensure_ascii=False), file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
