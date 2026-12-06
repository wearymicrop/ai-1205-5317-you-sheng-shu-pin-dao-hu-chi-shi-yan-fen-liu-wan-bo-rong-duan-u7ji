"""Public service facade for deterministic salted listener routing."""

from __future__ import annotations

from audio_ab_sentinel.ab_policy_versioner.contracts import LayerPolicyVersion
from audio_ab_sentinel.exclusive_slot_pool.contracts import SlotPoolSnapshot

from .contracts import (
    ListenerRoutingRequest,
    RoutingDecision,
    TrafficBalanceAudit,
)
from .salt_hasher import audit_sample_ratio_mismatch, route_listener, summarize_slot_distribution


class ListenerRouterService:
    """Routes audiobook listeners into exclusive slots and monitors SRM balance."""

    def assign(
        self,
        req: ListenerRoutingRequest,
        *,
        policy: LayerPolicyVersion,
        snapshot: SlotPoolSnapshot,
    ) -> RoutingDecision:
        return route_listener(req, policy, snapshot)

    def assign_batch(
        self,
        requests: list[ListenerRoutingRequest],
        *,
        policy: LayerPolicyVersion,
        snapshot: SlotPoolSnapshot,
    ) -> tuple[list[RoutingDecision], TrafficBalanceAudit]:
        decisions = [route_listener(req, policy, snapshot) for req in requests]
        srm = audit_sample_ratio_mismatch(
            decisions,
            snapshot,
            srm_alpha=float(policy.spec.guardrail_thresholds.get("srm_alpha", 0.001)),
        )
        return decisions, srm

    @staticmethod
    def distribution_summary(
        decisions: list[RoutingDecision],
        snapshot: SlotPoolSnapshot,
    ) -> dict:
        return summarize_slot_distribution(decisions, snapshot)
