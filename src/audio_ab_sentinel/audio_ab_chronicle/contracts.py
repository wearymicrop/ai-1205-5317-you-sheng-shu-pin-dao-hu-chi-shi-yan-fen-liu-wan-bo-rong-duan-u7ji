"""Data contracts for audiobook A/B governance chronicles and conservation audits."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class ChronicleReceipt:
    """Persisted governance snapshot combining slot allocation, CUPED, guardrails, and breaker state."""

    chronicle_id: str
    policy_id: str
    lock_version: int
    policy_digest: str
    overlap_detected: bool
    allocated_slots: int
    total_slots: int
    srm_alert: bool
    cuped_leaked_rejected: int
    tripped_experiments: tuple[str, ...]
    breaker_state: str
    snapshot_payload: dict[str, Any] = field(default_factory=dict)
    cross_bucket_streams_detected: int = 0
    healthy_listeners_rebucketed: bool = False
    reclaimed_slot_total: int = 0


@dataclass(frozen=True)
class SlotConservationAudit:
    """Verification of zero-overlap slot pool conservation and replay parity."""

    chronicle_id: str
    policy_id: str
    disjoint_verified: bool
    allocated_slots: int
    total_slots: int
    transition_count: int
    trip_record_count: int


@dataclass(frozen=True)
class ChronicleAuditReport:
    """High-level governance summary across stored WAL chronicle receipts."""

    wal_mode: str
    chronicle_count: int
    total_trips: int
    latest_chronicle_ids: tuple[str, ...]
