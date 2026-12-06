"""Data contracts for A/B slot policy versioning and UTC effective windows."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from audio_ab_sentinel.core import OptimisticLockError


class WindowOverlapError(ValueError):
    """Raised when two active/staged policies have overlapping half-open UTC effective windows."""

    def __init__(self, message: str, conflicting_policy_ids: tuple[str, ...]) -> None:
        super().__init__(message)
        self.conflicting_policy_ids = conflicting_policy_ids


class StalePolicyCommitError(OptimisticLockError):
    """Raised when optimistic lock_version check fails on policy mutation."""


@dataclass(frozen=True)
class EffectiveWindow:
    """Half-open UTC effective interval [effective_from_ms, effective_to_ms)."""

    effective_from_ms: int
    effective_to_ms: int

    def __post_init__(self) -> None:
        if self.effective_to_ms <= self.effective_from_ms:
            raise ValueError(
                f"Invalid effective window [{self.effective_from_ms}, {self.effective_to_ms})"
            )

    def overlaps(self, other: EffectiveWindow) -> bool:
        """Half-open intervals [a, b) and [c, d) overlap iff a < d and c < b."""
        return self.effective_from_ms < other.effective_to_ms and other.effective_from_ms < self.effective_to_ms

    def contains(self, ts_ms: int) -> bool:
        return self.effective_from_ms <= ts_ms < self.effective_to_ms


@dataclass(frozen=True)
class AllocationQuota:
    """Experiment traffic quota declaration within an exclusive slot pool."""

    experiment_id: str
    weight: float
    is_control: bool = False

    def __post_init__(self) -> None:
        if self.weight < 0.0:
            raise ValueError(f"weight must be non-negative for {self.experiment_id}: {self.weight}")


@dataclass(frozen=True)
class LayerPolicySpec:
    """Full versioned policy specification for audiobook exclusive A/B traffic."""

    policy_id: str
    channel_domain: str
    schema_tag: str
    domain_salt: str
    total_slots: int
    effective_window: EffectiveWindow
    allocations: tuple[AllocationQuota, ...]
    guardrail_thresholds: dict[str, float]
    dag_dependencies: dict[str, tuple[str, ...]] = field(default_factory=dict)

    def to_canonical_dict(self) -> dict[str, Any]:
        return {
            "policy_id": self.policy_id,
            "channel_domain": self.channel_domain,
            "schema_tag": self.schema_tag,
            "domain_salt": self.domain_salt,
            "total_slots": int(self.total_slots),
            "effective_from_ms": int(self.effective_window.effective_from_ms),
            "effective_to_ms": int(self.effective_window.effective_to_ms),
            "allocations": [
                {
                    "experiment_id": a.experiment_id,
                    "weight": round(float(a.weight), 10),
                    "is_control": bool(a.is_control),
                }
                for a in sorted(self.allocations, key=lambda x: x.experiment_id)
            ],
            "guardrail_thresholds": {
                k: round(float(v), 8) for k, v in sorted(self.guardrail_thresholds.items())
            },
            "dag_dependencies": {
                k: list(v) for k, v in sorted(self.dag_dependencies.items())
            },
        }


@dataclass(frozen=True)
class LayerPolicyVersion:
    """Persisted policy version stored in SQLite WAL."""

    policy_id: str
    channel_domain: str
    state: str
    lock_version: int
    policy_digest: str
    spec: LayerPolicySpec


@dataclass(frozen=True)
class PolicyActivationReceipt:
    """Outcome of CAS activation and WAL propagation."""

    activated_policy: LayerPolicyVersion
    purged_slot_snapshots: int
    propagated_modules: tuple[str, ...]
