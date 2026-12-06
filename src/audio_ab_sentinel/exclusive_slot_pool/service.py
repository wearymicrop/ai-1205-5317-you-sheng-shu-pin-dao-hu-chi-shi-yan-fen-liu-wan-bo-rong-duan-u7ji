"""Public service facade for exclusive slot pool allocation and bitmap auditing."""

from __future__ import annotations

from audio_ab_sentinel.ab_policy_versioner.contracts import LayerPolicyVersion
from audio_ab_sentinel.core import SentinelSqliteStore

from .contracts import SlotPoolSnapshot, SlotRange
from .slot_allocator import (
    ExclusiveSlotAllocator,
    hamilton_allocate_counts,
    validate_policy_dag,
    verify_disjoint_bitmap,
)


class ExclusiveSlotService:
    """Provides disjoint slot pool allocation, DAG verification, and bitmap audits."""

    def __init__(self, store: SentinelSqliteStore | None = None) -> None:
        self._allocator = ExclusiveSlotAllocator(store)

    def allocate_snapshot(self, policy: LayerPolicyVersion, *, now_ms: int | None = None) -> SlotPoolSnapshot:
        return self._allocator.allocate_for_policy(policy, now_ms=now_ms)

    def verify_snapshot_disjoint(self, snapshot: SlotPoolSnapshot) -> tuple[bool, int]:
        return verify_disjoint_bitmap(snapshot.ranges, snapshot.total_slots)

    @staticmethod
    def check_dag(policy: LayerPolicyVersion) -> list[str]:
        return validate_policy_dag(policy.spec.dag_dependencies)

    @staticmethod
    def compute_hamilton_counts(policy: LayerPolicyVersion) -> dict[str, int]:
        return hamilton_allocate_counts(policy.spec.allocations, policy.spec.total_slots)

    @staticmethod
    def verify_custom_ranges(ranges: tuple[SlotRange, ...], total_slots: int) -> tuple[bool, int]:
        return verify_disjoint_bitmap(ranges, total_slots)
