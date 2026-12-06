"""Public service facade for audiobook A/B policy versioning."""

from __future__ import annotations

from typing import Any

from audio_ab_sentinel.core import SentinelSqliteStore

from .contracts import (
    AllocationQuota,
    EffectiveWindow,
    LayerPolicySpec,
    LayerPolicyVersion,
    PolicyActivationReceipt,
)
from .policy_ledger import PolicyLedger


class AbPolicyService:
    """Service interface for creating, checking overlaps, and CAS-activating slot policies."""

    def __init__(self, store: SentinelSqliteStore) -> None:
        self._ledger = PolicyLedger(store)

    def ensure_default_policy(
        self,
        config: dict[str, Any],
        *,
        policy_id: str = "audio-ab-policy-v1",
        now_ms: int = 1_796_470_000_000,
    ) -> LayerPolicyVersion:
        domain = str(config.get("channel_domain", "audiobook_main_feed"))
        active = self._ledger.get_active(channel_domain=domain)
        if active is not None:
            return active
        allocs = tuple(
            AllocationQuota(
                experiment_id=str(item["experiment_id"]),
                weight=float(item["weight"]),
                is_control=bool(item.get("is_control", False)),
            )
            for item in config["default_allocations"]
        )
        spec = LayerPolicySpec(
            policy_id=policy_id,
            channel_domain=domain,
            schema_tag=str(config.get("schema_tag", "audio-ab-v1.8")),
            domain_salt=str(config.get("domain_salt", "audiobook-exclusive-2026q4")),
            total_slots=int(config.get("total_slots", 10_000)),
            effective_window=EffectiveWindow(
                effective_from_ms=now_ms,
                effective_to_ms=now_ms + 86_400_000,
            ),
            allocations=allocs,
            guardrail_thresholds={
                k: float(v) for k, v in config.get("guardrail_thresholds", {}).items()
            },
            dag_dependencies={
                "skip_drop_guardrail": ("cuped_variance_est", "exclusive_slot_pool"),
                "stop_loss_breaker": ("skip_drop_guardrail", "ab_policy_versioner"),
            },
        )
        draft = self._ledger.register_draft(spec, now_ms=now_ms)
        return self._ledger.activate(
            draft.policy_id,
            expected_lock_version=draft.lock_version,
            now_ms=now_ms,
        ).activated_policy

    def register_draft(
        self,
        spec: LayerPolicySpec,
        *,
        allow_overlap: bool = False,
        now_ms: int | None = None,
    ) -> LayerPolicyVersion:
        return self._ledger.register_draft(spec, allow_overlap=allow_overlap, now_ms=now_ms)

    def activate(
        self,
        policy_id: str,
        *,
        expected_lock_version: int,
        now_ms: int | None = None,
    ) -> PolicyActivationReceipt:
        return self._ledger.activate(
            policy_id,
            expected_lock_version=expected_lock_version,
            now_ms=now_ms,
        )

    def apply_rollback_allocations(
        self,
        policy_id: str,
        *,
        expected_lock_version: int,
        new_allocations: tuple[AllocationQuota, ...],
        now_ms: int | None = None,
    ) -> tuple[LayerPolicyVersion, int]:
        return self._ledger.update_allocations_cas(
            policy_id,
            expected_lock_version=expected_lock_version,
            new_allocations=new_allocations,
            now_ms=now_ms,
        )

    def detect_overlaps(self, channel_domain: str, candidate: EffectiveWindow) -> list[str]:
        return self._ledger.check_window_overlaps(channel_domain, candidate)

    def get_active(self, channel_domain: str = "audiobook_main_feed") -> LayerPolicyVersion | None:
        return self._ledger.get_active(channel_domain=channel_domain)

    def list_all(self, channel_domain: str | None = None) -> list[LayerPolicyVersion]:
        return self._ledger.list_all(channel_domain=channel_domain)
