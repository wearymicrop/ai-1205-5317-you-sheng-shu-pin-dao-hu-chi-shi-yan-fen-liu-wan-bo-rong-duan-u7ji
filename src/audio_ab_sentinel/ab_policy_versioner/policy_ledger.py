"""SQLite WAL policy ledger enforcing UTC window disjointness and CAS."""

from __future__ import annotations

import json
from typing import Any

from audio_ab_sentinel.core import OptimisticLockError, SentinelSqliteStore, compute_digest

from .contracts import (
    AllocationQuota,
    EffectiveWindow,
    LayerPolicySpec,
    LayerPolicyVersion,
    PolicyActivationReceipt,
    StalePolicyCommitError,
    WindowOverlapError,
)


def _decode_policy_row(row: dict[str, Any]) -> LayerPolicyVersion:
    raw = json.loads(row["payload_json"])
    win = EffectiveWindow(
        effective_from_ms=int(row["effective_from_ms"]),
        effective_to_ms=int(row["effective_to_ms"]),
    )
    allocs = tuple(
        AllocationQuota(
            experiment_id=str(item["experiment_id"]),
            weight=float(item["weight"]),
            is_control=bool(item.get("is_control", False)),
        )
        for item in raw["allocations"]
    )
    edges = {k: tuple(v) for k, v in raw.get("dag_dependencies", {}).items()}
    spec = LayerPolicySpec(
        policy_id=str(row["policy_id"]),
        channel_domain=str(row["channel_domain"]),
        schema_tag=str(raw["schema_tag"]),
        domain_salt=str(raw["domain_salt"]),
        total_slots=int(row["total_slots"]),
        effective_window=win,
        allocations=allocs,
        guardrail_thresholds={k: float(v) for k, v in raw["guardrail_thresholds"].items()},
        dag_dependencies=edges,
    )
    return LayerPolicyVersion(
        policy_id=str(row["policy_id"]),
        channel_domain=str(row["channel_domain"]),
        state=str(row["state"]),
        lock_version=int(row["lock_version"]),
        policy_digest=str(row["policy_digest"]),
        spec=spec,
    )


class PolicyLedger:
    """Manages A/B slot policy registration, window conflict checks, and CAS activation."""

    def __init__(self, store: SentinelSqliteStore) -> None:
        self._store = store

    def check_window_overlaps(
        self,
        channel_domain: str,
        candidate_window: EffectiveWindow,
        *,
        exclude_policy_id: str | None = None,
    ) -> list[str]:
        """Detect overlapping half-open UTC effective windows in the same domain."""
        conflicts: list[str] = []
        for row in self._store.list_policies(channel_domain=channel_domain):
            pid = str(row["policy_id"])
            if pid == exclude_policy_id or str(row["state"]) == "SUPERSEDED":
                continue
            existing_win = EffectiveWindow(
                effective_from_ms=int(row["effective_from_ms"]),
                effective_to_ms=int(row["effective_to_ms"]),
            )
            if candidate_window.overlaps(existing_win):
                conflicts.append(pid)
        return conflicts

    def register_draft(
        self,
        spec: LayerPolicySpec,
        *,
        allow_overlap: bool = False,
        now_ms: int | None = None,
    ) -> LayerPolicyVersion:
        if spec.total_slots <= 0:
            raise ValueError(f"total_slots must be positive, got {spec.total_slots}")
        if not spec.allocations:
            raise ValueError("allocations must contain at least one experiment")
        total_weight = sum(a.weight for a in spec.allocations)
        if total_weight <= 0.0:
            raise ValueError("sum of allocation weights must be positive")
        if not allow_overlap:
            conflicts = self.check_window_overlaps(
                spec.channel_domain,
                spec.effective_window,
                exclude_policy_id=spec.policy_id,
            )
            if conflicts:
                raise WindowOverlapError(
                    f"Effective window for {spec.policy_id} overlaps with {', '.join(conflicts)}",
                    conflicting_policy_ids=tuple(conflicts),
                )

        canonical = spec.to_canonical_dict()
        digest = compute_digest(canonical)
        try:
            row = self._store.insert_policy_draft(
                policy_id=spec.policy_id,
                channel_domain=spec.channel_domain,
                effective_from_ms=spec.effective_window.effective_from_ms,
                effective_to_ms=spec.effective_window.effective_to_ms,
                total_slots=spec.total_slots,
                policy_digest=digest,
                payload_json=json.dumps(canonical, sort_keys=True),
                now_ms=now_ms,
            )
        except OptimisticLockError as exc:
            raise StalePolicyCommitError(str(exc), exc.expected_lock, exc.current_lock) from exc
        return _decode_policy_row(row)

    def activate(
        self,
        policy_id: str,
        *,
        expected_lock_version: int,
        now_ms: int | None = None,
    ) -> PolicyActivationReceipt:
        """Optimistically promote policy and propagate snapshot invalidation."""
        try:
            row, purged = self._store.activate_policy_cas(
                policy_id=policy_id,
                expected_lock_version=expected_lock_version,
                now_ms=now_ms,
            )
        except OptimisticLockError as exc:
            raise StalePolicyCommitError(str(exc), exc.expected_lock, exc.current_lock) from exc
        activated = _decode_policy_row(row)
        targets = ("exclusive_slot_pool", "skip_drop_guardrail")
        for target in targets:
            self._store.append_transition(
                policy_id=activated.policy_id,
                stage_from="ab_policy_versioner",
                stage_to=target,
                verb="PROPAGATE_POLICY_VERSION",
                detail={
                    "lock_version": activated.lock_version,
                    "policy_digest": activated.policy_digest,
                    "total_slots": activated.spec.total_slots,
                },
                now_ms=now_ms,
            )
        return PolicyActivationReceipt(
            activated_policy=activated,
            purged_slot_snapshots=purged,
            propagated_modules=targets,
        )

    def update_allocations_cas(
        self,
        policy_id: str,
        *,
        expected_lock_version: int,
        new_allocations: tuple[AllocationQuota, ...],
        now_ms: int | None = None,
    ) -> tuple[LayerPolicyVersion, int]:
        current = self.get_policy(policy_id)
        updated_spec = LayerPolicySpec(
            policy_id=current.spec.policy_id,
            channel_domain=current.spec.channel_domain,
            schema_tag=current.spec.schema_tag,
            domain_salt=current.spec.domain_salt,
            total_slots=current.spec.total_slots,
            effective_window=current.spec.effective_window,
            allocations=new_allocations,
            guardrail_thresholds=current.spec.guardrail_thresholds,
            dag_dependencies=current.spec.dag_dependencies,
        )
        canonical = updated_spec.to_canonical_dict()
        new_digest = compute_digest(canonical)
        try:
            row, purged = self._store.update_policy_payload_cas(
                policy_id=policy_id,
                expected_lock_version=expected_lock_version,
                new_digest=new_digest,
                new_payload_json=json.dumps(canonical, sort_keys=True),
                now_ms=now_ms,
            )
        except OptimisticLockError as exc:
            raise StalePolicyCommitError(str(exc), exc.expected_lock, exc.current_lock) from exc
        return _decode_policy_row(row), purged

    def get_policy(self, policy_id: str) -> LayerPolicyVersion:
        return _decode_policy_row(self._store.fetch_policy(policy_id))

    def get_active(self, channel_domain: str = "audiobook_main_feed") -> LayerPolicyVersion | None:
        row = self._store.fetch_active_policy(channel_domain=channel_domain)
        return _decode_policy_row(row) if row is not None else None

    def list_all(self, channel_domain: str | None = None) -> list[LayerPolicyVersion]:
        return [_decode_policy_row(r) for r in self._store.list_policies(channel_domain=channel_domain)]
