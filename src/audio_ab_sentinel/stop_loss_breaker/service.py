"""Public service facade for audiobook A/B stop-loss circuit breaker."""

from __future__ import annotations

from audio_ab_sentinel.ab_policy_versioner.contracts import LayerPolicyVersion
from audio_ab_sentinel.core import SentinelSqliteStore
from audio_ab_sentinel.exclusive_slot_pool.contracts import SlotPoolSnapshot
from audio_ab_sentinel.listener_salt_router.contracts import ListenerRoutingRequest
from audio_ab_sentinel.skip_drop_guardrail.contracts import GuardrailAuditBatch

from .circuit_breaker import StopLossCircuitBreaker
from .contracts import BreakerDecisionReport


class StopLossBreakerService:
    """Executes stop-loss circuit tripping and slot reclamation to control."""

    def __init__(self, store: SentinelSqliteStore) -> None:
        self._breaker = StopLossCircuitBreaker(store)

    def evaluate_and_trip(
        self,
        *,
        policy: LayerPolicyVersion,
        snapshot: SlotPoolSnapshot,
        guardrail_batch: GuardrailAuditBatch,
        listener_requests: list[ListenerRoutingRequest] | tuple[ListenerRoutingRequest, ...] | None = None,
        now_ms: int | None = None,
    ) -> tuple[BreakerDecisionReport, LayerPolicyVersion, SlotPoolSnapshot]:
        return self._breaker.evaluate_and_trip(
            policy=policy,
            snapshot=snapshot,
            guardrail_batch=guardrail_batch,
            listener_requests=listener_requests,
            now_ms=now_ms,
        )
