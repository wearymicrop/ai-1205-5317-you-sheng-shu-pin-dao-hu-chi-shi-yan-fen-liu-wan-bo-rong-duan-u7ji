"""Data contracts for exclusive disjoint slot allocation and snapshot caching."""

from __future__ import annotations

from dataclasses import dataclass, field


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
class SlotReclaimRequest:
    """In-place reclamation order moving tripped experiment segments to the control bucket."""

    policy_id: str
    tripped_experiment_ids: tuple[str, ...]
    control_experiment_id: str


@dataclass(frozen=True)
class SlotReclaimAudit:
    """Verifiable accounting of an in-place slot reclamation, before vs. after a breaker trip."""

    policy_id: str
    control_experiment_id: str
    tripped_experiment_ids: tuple[str, ...]
    reclaimed_slot_total: int
    before_slot_counts: dict[str, int]
    after_slot_counts: dict[str, int]
    # Every reclaimed segment is recorded with its exact interval and new owner (control).
    reclaimed_segments: tuple[SlotRange, ...] = field(default_factory=tuple)
    # Healthy (non-tripped, non-control) experiments keep their exact pre-trip intervals.
    healthy_experiments_pinned: tuple[str, ...] = field(default_factory=tuple)
    no_new_slots_created: bool = True
    disjoint_verified: bool = False
    fully_covered: bool = False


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
