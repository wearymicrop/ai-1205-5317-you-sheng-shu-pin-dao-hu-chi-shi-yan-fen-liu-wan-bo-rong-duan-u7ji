"""Data contracts for exclusive disjoint slot allocation and snapshot caching."""

from __future__ import annotations

from dataclasses import dataclass


class SlotAllocationError(ValueError):
    """Raised when exclusive slot ranges overlap or fail total slot conservation."""


class SlotRuleCycleError(ValueError):
    """Raised when experiment policy dependency DAG contains a cycle."""


@dataclass(frozen=True)
class SlotRange:
    """Half-open exclusive traffic slot range [start_slot, end_slot) for an experiment."""

    experiment_id: str
    start_slot: int
    end_slot: int
    is_control: bool = False

    @property
    def slot_count(self) -> int:
        return max(0, self.end_slot - self.start_slot)

    def contains(self, slot_id: int) -> bool:
        return self.start_slot <= slot_id < self.end_slot


@dataclass(frozen=True)
class SlotPoolSnapshot:
    """Zero-overlap exclusive slot allocation snapshot bound to an exact policy digest."""

    snapshot_key: str
    policy_id: str
    lock_version: int
    policy_digest: str
    total_slots: int
    ranges: tuple[SlotRange, ...]
    cache_hit: bool = False

    def lookup_experiment(self, slot_id: int) -> SlotRange | None:
        for rng in self.ranges:
            if rng.contains(slot_id):
                return rng
        return None
