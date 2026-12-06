"""Data contracts for audiobook A/B stop-loss circuit breaker."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum


class BreakerState(str, Enum):
    """Finite state machine states for stop-loss circuit breaker."""

    ARMED = "ARMED"
    TRIPPED = "TRIPPED"
    COOLDOWN = "COOLDOWN"


@dataclass(frozen=True)
class CrossBucketStream:
    """An anomalous pre/post-trip listener stream between two healthy experiment buckets."""

    listener_id: str
    from_experiment_id: str
    to_experiment_id: str
    slot_id: int
    status_code: str = "HEALTHY_CROSS_BUCKET_STREAM"


@dataclass(frozen=True)
class TrafficReconciliationReport:
    """Pre/post-trip traffic split reconciliation proving healthy listeners are not silently re-bucketed."""

    policy_id: str
    previous_policy_digest: str
    new_policy_digest: str
    control_experiment_id: str
    tripped_experiment_ids: tuple[str, ...]
    listeners_evaluated: int
    # Listeners whose pre-trip healthy experiment bucket changed after the refresh.
    cross_bucket_streams: tuple[CrossBucketStream, ...] = field(default_factory=tuple)
    # Listeners moved from a tripped bucket into control: the intended reclaim path.
    reclaimed_to_control: int = 0
    # Listeners whose experiment assignment is unchanged across the refresh.
    unchanged_assignments: int = 0
    healthy_listeners_rebucketed: bool = False
    status_code: str = "RECONCILED_CLEAN"

    @property
    def anomalous_stream_detected(self) -> bool:
        return self.healthy_listeners_rebucketed


@dataclass(frozen=True)
class BreakerTripCredential:
    """Signed stop-loss breaker trip credential persisted to SQLite WAL."""

    trip_id: str
    policy_id: str
    experiment_id: str
    breaker_state: str
    trigger_reasons: tuple[str, ...]
    sprt_log_odds: float
    reclaimed_slots: int
    control_experiment_id: str
    credential_digest: str


@dataclass(frozen=True)
class BreakerDecisionReport:
    """Result of evaluating guardrail breaches and executing atomic slot rollback."""

    policy_id: str
    previous_lock_version: int
    new_lock_version: int
    new_policy_digest: str
    breaker_state: BreakerState
    tripped_credentials: tuple[BreakerTripCredential, ...] = field(default_factory=tuple)
    purged_slot_snapshots: int = 0
    reconciliation: TrafficReconciliationReport | None = None
    reclaimed_slot_total: int = 0
