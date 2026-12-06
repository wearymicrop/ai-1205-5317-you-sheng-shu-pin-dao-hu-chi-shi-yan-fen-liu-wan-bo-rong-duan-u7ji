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
    SlotReclaimAudit,
    SlotReclaimRequest,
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


def _merge_adjacent_owner_ranges(ranges: tuple[SlotRange, ...]) -> tuple[SlotRange, ...]:
    """Coalesce contiguous ranges owned by the same experiment to minimize range fragmentation."""
    ordered = sorted(ranges, key=lambda r: (r.start_slot, r.end_slot))
    merged: list[SlotRange] = []
    for rng in ordered:
        if rng.slot_count == 0:
            merged.append(rng)
            continue
        if merged and merged[-1].experiment_id == rng.experiment_id and merged[-1].end_slot == rng.start_slot:
            prev = merged[-1]
            merged[-1] = SlotRange(
                experiment_id=prev.experiment_id,
                start_slot=prev.start_slot,
                end_slot=rng.end_slot,
                is_control=prev.is_control,
            )
        else:
            merged.append(rng)
    return tuple(merged)


def reclaim_slots_in_place(
    previous_snapshot: SlotPoolSnapshot,
    updated_policy: LayerPolicyVersion,
    request: SlotReclaimRequest,
) -> tuple[SlotPoolSnapshot, SlotReclaimAudit]:
    """Reclaim tripped experiment segments in place without relocating any healthy experiment.

    The tripped experiments' exact pre-trip intervals are handed to the control bucket while
    every healthy (non-tripped) experiment keeps its identical [start, end) interval. Because
    listener slot ids are deterministic and healthy intervals never move, healthy listeners
    cannot be silently re-bucketed. Adjacent segments owned by the same experiment are coalesced
    to keep the refreshed pool as compact as possible (fewer fragments) without moving slots.
    """
    if request.policy_id != previous_snapshot.policy_id:
        raise SlotAllocationError(
            f"Reclaim request policy {request.policy_id} does not match snapshot {previous_snapshot.policy_id}"
        )
    tripped = set(request.tripped_experiment_ids)
    control_id = request.control_experiment_id
    alloc_map = {a.experiment_id: a for a in updated_policy.spec.allocations}
    if control_id not in alloc_map:
        raise SlotAllocationError(f"Control experiment {control_id} missing from updated policy allocations")
    for exp_id in tripped:
        if exp_id not in alloc_map:
            raise SlotAllocationError(f"Tripped experiment {exp_id} missing from updated policy allocations")
        if alloc_map[exp_id].is_control:
            raise SlotAllocationError(f"Control experiment {exp_id} cannot be reclaimed as tripped")

    # An experiment may already own several disjoint segments (e.g. control holding a reclaimed
    # segment plus its original one), so accumulate counts per owner rather than overwrite.
    before_counts: dict[str, int] = {}
    for rng in previous_snapshot.ranges:
        before_counts[rng.experiment_id] = before_counts.get(rng.experiment_id, 0) + rng.slot_count
    rebuilt: list[SlotRange] = []
    reclaimed_segments: list[SlotRange] = []
    healthy_pinned: list[str] = []
    reclaimed_total = 0

    for rng in previous_snapshot.ranges:
        if rng.experiment_id in tripped:
            if rng.slot_count > 0:
                # The exact segment is reassigned to control in place; no slot id changes owner set.
                seized = SlotRange(
                    experiment_id=control_id,
                    start_slot=rng.start_slot,
                    end_slot=rng.end_slot,
                    is_control=True,
                )
                rebuilt.append(seized)
                reclaimed_segments.append(seized)
                reclaimed_total += rng.slot_count
            else:
                # Preserve zero-width tripped ranges so each experiment still maps to one range entry.
                rebuilt.append(
                    SlotRange(
                        experiment_id=rng.experiment_id,
                        start_slot=rng.start_slot,
                        end_slot=rng.end_slot,
                        is_control=False,
                    )
                )
        else:
            rebuilt.append(
                SlotRange(
                    experiment_id=rng.experiment_id,
                    start_slot=rng.start_slot,
                    end_slot=rng.end_slot,
                    is_control=alloc_map[rng.experiment_id].is_control,
                )
            )
            if rng.experiment_id != control_id:
                healthy_pinned.append(rng.experiment_id)

    merged_ranges = _merge_adjacent_owner_ranges(tuple(rebuilt))

    # Guarantee every allocation in the refreshed policy has exactly one corresponding range entry.
    present = {r.experiment_id for r in merged_ranges}
    for alloc in updated_policy.spec.allocations:
        if alloc.experiment_id not in present:
            anchor = previous_snapshot.total_slots
            merged_ranges = merged_ranges + (
                SlotRange(alloc.experiment_id, anchor, anchor, is_control=alloc.is_control),
            )
    merged_ranges = tuple(sorted(merged_ranges, key=lambda r: (r.start_slot, r.end_slot, r.experiment_id)))

    fully_covered, allocated = verify_disjoint_bitmap(merged_ranges, previous_snapshot.total_slots)
    if allocated != previous_snapshot.total_slots:
        raise SlotAllocationError(
            f"Reclamation changed pool size: {allocated} != {previous_snapshot.total_slots}"
        )

    after_counts: dict[str, int] = {}
    for rng in merged_ranges:
        after_counts[rng.experiment_id] = after_counts.get(rng.experiment_id, 0) + rng.slot_count

    # Conservation relative to the snapshot entering THIS reclaim: control grows by exactly the
    # reclaimed total, every tripped experiment ends at zero, and all other counts stay fixed.
    expected_after = dict(before_counts)
    for exp_id in tripped:
        expected_after[exp_id] = 0
    expected_after[control_id] = before_counts.get(control_id, 0) + reclaimed_total
    if after_counts != expected_after:
        raise SlotAllocationError(
            "Reclamation quota reconciliation failed: "
            f"after={after_counts} expected={expected_after}"
        )

    new_snapshot_key = build_snapshot_key(updated_policy)
    new_snapshot = SlotPoolSnapshot(
        snapshot_key=new_snapshot_key,
        policy_id=updated_policy.policy_id,
        lock_version=updated_policy.lock_version,
        policy_digest=updated_policy.policy_digest,
        total_slots=previous_snapshot.total_slots,
        ranges=merged_ranges,
        cache_hit=False,
    )
    audit = SlotReclaimAudit(
        policy_id=updated_policy.policy_id,
        control_experiment_id=control_id,
        tripped_experiment_ids=tuple(sorted(tripped)),
        reclaimed_slot_total=reclaimed_total,
        before_slot_counts=dict(sorted(before_counts.items())),
        after_slot_counts=dict(sorted(after_counts.items())),
        reclaimed_segments=tuple(sorted(reclaimed_segments, key=lambda r: r.start_slot)),
        healthy_experiments_pinned=tuple(sorted(healthy_pinned)),
        no_new_slots_created=True,
        disjoint_verified=True,
        fully_covered=bool(fully_covered),
    )
    return new_snapshot, audit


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

    def reclaim_for_policy(
        self,
        previous_snapshot: SlotPoolSnapshot,
        updated_policy: LayerPolicyVersion,
        request: SlotReclaimRequest,
        *,
        now_ms: int | None = None,
    ) -> tuple[SlotPoolSnapshot, SlotReclaimAudit]:
        """Build, verify, and persist an in-place reclaimed snapshot bound to the new digest."""
        validate_policy_dag(updated_policy.spec.dag_dependencies)
        snapshot, audit = reclaim_slots_in_place(previous_snapshot, updated_policy, request)
        self._mem_cache[snapshot.snapshot_key] = snapshot
        # Drop any superseded in-memory snapshots for this policy after the breaker refresh.
        stale_keys = [
            key for key, value in self._mem_cache.items()
            if value.policy_id == updated_policy.policy_id and value.policy_digest != updated_policy.policy_digest
        ]
        for key in stale_keys:
            self._mem_cache.pop(key, None)
        if self._store is not None:
            serialized = [
                {
                    "experiment_id": r.experiment_id,
                    "start_slot": r.start_slot,
                    "end_slot": r.end_slot,
                    "is_control": r.is_control,
                }
                for r in snapshot.ranges
            ]
            self._store.save_slot_snapshot(
                snapshot_key=snapshot.snapshot_key,
                policy_id=updated_policy.policy_id,
                lock_version=updated_policy.lock_version,
                policy_digest=updated_policy.policy_digest,
                total_slots=updated_policy.spec.total_slots,
                ranges_json=json.dumps(serialized, sort_keys=True),
                now_ms=now_ms,
            )
        return snapshot, audit
