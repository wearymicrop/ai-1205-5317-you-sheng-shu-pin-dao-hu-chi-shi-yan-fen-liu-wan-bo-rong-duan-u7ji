"""Exclusive slot bitmap/ranges, Hamilton quota rounding, and DAG/cache."""

from __future__ import annotations

import json
from decimal import Decimal, ROUND_FLOOR

from audio_ab_sentinel.ab_policy_versioner.contracts import AllocationQuota, LayerPolicyVersion
from audio_ab_sentinel.core import SentinelSqliteStore, compute_digest

from .contracts import (
    SlotAllocationError,
    SlotPoolSnapshot,
    SlotRange,
    SlotRuleCycleError,
)


def validate_policy_dag(dag_dependencies: dict[str, tuple[str, ...]]) -> list[str]:
    """Detect cycles in guardrail/experiment dependency graph before building slot pools."""
    marks: dict[str, int] = {}
    trail: list[str] = []
    order: list[str] = []

    def visit(node: str) -> None:
        marks[node] = 1
        trail.append(node)
        for dep in sorted(dag_dependencies.get(node, ())):
            st = marks.get(dep, 0)
            if st == 1:
                idx = trail.index(dep)
                raise SlotRuleCycleError("Cycle in policy dependency DAG: " + " -> ".join(trail[idx:] + [dep]))
            if st == 0:
                visit(dep)
        trail.pop()
        marks[node] = 2
        order.append(node)

    for node in sorted(dag_dependencies):
        if marks.get(node, 0) == 0:
            visit(node)
    return order


def hamilton_allocate_counts(allocations: tuple[AllocationQuota, ...], total_slots: int) -> dict[str, int]:
    """Largest-Remainder Hamilton method conserving exact integer sum == total_slots."""
    if total_slots <= 0:
        raise SlotAllocationError(f"total_slots must be positive, got {total_slots}")
    ordered = sorted(allocations, key=lambda a: a.experiment_id)
    weight_sum = sum(Decimal(str(a.weight)) for a in ordered)
    if weight_sum <= Decimal("0"):
        raise SlotAllocationError("Total allocation weight must be positive")

    floors: dict[str, int] = {}
    remainders: list[tuple[Decimal, str]] = []
    total_dec = Decimal(total_slots)

    for alloc in ordered:
        exact = (Decimal(str(alloc.weight)) / weight_sum) * total_dec
        floored = int(exact.to_integral_value(rounding=ROUND_FLOOR))
        rem = exact - Decimal(floored)
        floors[alloc.experiment_id] = floored
        remainders.append((rem, alloc.experiment_id))

    deficit = total_slots - sum(floors.values())
    # Sort descending by remainder, tie-breaking deterministically by experiment_id ascending
    remainders.sort(key=lambda item: (-item[0], item[1]))
    for idx in range(deficit):
        _, exp_id = remainders[idx]
        floors[exp_id] += 1

    if sum(floors.values()) != total_slots:
        raise SlotAllocationError("Hamilton slot conservation invariant violated")
    return floors


def verify_disjoint_bitmap(ranges: tuple[SlotRange, ...], total_slots: int) -> tuple[bool, int]:
    """Verify zero slot overlap and full range coverage using an explicit slot occupancy bitmask."""
    seen = bytearray(total_slots)
    assigned = 0
    for rng in ranges:
        if rng.start_slot < 0 or rng.end_slot > total_slots or rng.end_slot < rng.start_slot:
            raise SlotAllocationError(f"Out-of-bounds slot range [{rng.start_slot}, {rng.end_slot}) for {rng.experiment_id}")
        for s in range(rng.start_slot, rng.end_slot):
            if seen[s]:
                raise SlotAllocationError(f"Overlapping slot {s} detected on {rng.experiment_id}")
            seen[s] = 1
            assigned += 1
    return assigned == total_slots, assigned


def build_snapshot_key(policy: LayerPolicyVersion) -> str:
    return compute_digest(
        {
            "schema_tag": policy.spec.schema_tag,
            "policy_id": policy.policy_id,
            "lock_version": policy.lock_version,
            "policy_digest": policy.policy_digest,
            "total_slots": policy.spec.total_slots,
        }
    )


class ExclusiveSlotAllocator:
    """Builds, verifies, and caches zero-overlap exclusive slot pools."""

    def __init__(self, store: SentinelSqliteStore | None = None) -> None:
        self._store = store
        self._mem_cache: dict[str, SlotPoolSnapshot] = {}

    def allocate_for_policy(self, policy: LayerPolicyVersion, *, now_ms: int | None = None) -> SlotPoolSnapshot:
        """ + DAG check, digest-bound cache lookup, and disjoint Hamilton allocation."""
        validate_policy_dag(policy.spec.dag_dependencies)
        snap_key = build_snapshot_key(policy)

        cached = self._mem_cache.get(snap_key)
        if cached is not None:
            return SlotPoolSnapshot(
                snapshot_key=cached.snapshot_key,
                policy_id=cached.policy_id,
                lock_version=cached.lock_version,
                policy_digest=cached.policy_digest,
                total_slots=cached.total_slots,
                ranges=cached.ranges,
                cache_hit=True,
            )

        if self._store is not None:
            row = self._store.load_slot_snapshot(snap_key)
            if row is not None and str(row["policy_digest"]) == policy.policy_digest:
                raw_ranges = json.loads(row["ranges_json"])
                ranges = tuple(
                    SlotRange(
                        experiment_id=str(r["experiment_id"]),
                        start_slot=int(r["start_slot"]),
                        end_slot=int(r["end_slot"]),
                        is_control=bool(r["is_control"]),
                    )
                    for r in raw_ranges
                )
                snap = SlotPoolSnapshot(
                    snapshot_key=snap_key,
                    policy_id=str(row["policy_id"]),
                    lock_version=int(row["lock_version"]),
                    policy_digest=str(row["policy_digest"]),
                    total_slots=int(row["total_slots"]),
                    ranges=ranges,
                    cache_hit=True,
                )
                self._mem_cache[snap_key] = snap
                return snap

        # Invalidate any stale in-memory snapshots belonging to superseded policy versions
        stale_keys = [
            k for k, v in self._mem_cache.items()
            if v.policy_id == policy.policy_id and v.policy_digest != policy.policy_digest
        ]
        for k in stale_keys:
            self._mem_cache.pop(k, None)

        counts = hamilton_allocate_counts(policy.spec.allocations, policy.spec.total_slots)
        alloc_map = {a.experiment_id: a for a in policy.spec.allocations}
        cursor = 0
        built: list[SlotRange] = []
        for exp_id in sorted(counts):
            cnt = counts[exp_id]
            rng = SlotRange(
                experiment_id=exp_id,
                start_slot=cursor,
                end_slot=cursor + cnt,
                is_control=alloc_map[exp_id].is_control,
            )
            built.append(rng)
            cursor += cnt

        ranges_tuple = tuple(built)
        verify_disjoint_bitmap(ranges_tuple, policy.spec.total_slots)

        snap = SlotPoolSnapshot(
            snapshot_key=snap_key,
            policy_id=policy.policy_id,
            lock_version=policy.lock_version,
            policy_digest=policy.policy_digest,
            total_slots=policy.spec.total_slots,
            ranges=ranges_tuple,
            cache_hit=False,
        )
        self._mem_cache[snap_key] = snap
        if self._store is not None:
            serialized = [
                {
                    "experiment_id": r.experiment_id,
                    "start_slot": r.start_slot,
                    "end_slot": r.end_slot,
                    "is_control": r.is_control,
                }
                for r in ranges_tuple
            ]
            self._store.save_slot_snapshot(
                snapshot_key=snap_key,
                policy_id=policy.policy_id,
                lock_version=policy.lock_version,
                policy_digest=policy.policy_digest,
                total_slots=policy.spec.total_slots,
                ranges_json=json.dumps(serialized, sort_keys=True),
                now_ms=now_ms,
            )
        return snap
