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
