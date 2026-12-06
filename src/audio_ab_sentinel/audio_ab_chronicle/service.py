"""Public service facade for audiobook A/B governance chronicles."""

from __future__ import annotations

from typing import Any

from audio_ab_sentinel.ab_policy_versioner.contracts import LayerPolicyVersion
from audio_ab_sentinel.core import SentinelSqliteStore
from audio_ab_sentinel.listener_salt_router.contracts import ListenerRoutingRequest

from .chronicle_ledger import ChronicleLedger
from .contracts import (
    ChronicleAuditReport,
    ChronicleReceipt,
    SlotConservationAudit,
)


class AudioChronicleService:
    """Commits governance cycles and audits slot conservation in SQLite WAL."""

    def __init__(self, store: SentinelSqliteStore) -> None:
        self._ledger = ChronicleLedger(store)

    def run_cycle(
        self,
        *,
        chronicle_id: str,
        policy: LayerPolicyVersion,
        listener_requests: list[ListenerRoutingRequest],
        metric_samples: list[dict[str, Any]],
        bucket_counts: list[dict[str, Any]],
        now_ms: int | None = None,
    ) -> ChronicleReceipt:
        return self._ledger.execute_governance_cycle(
            chronicle_id=chronicle_id,
            policy=policy,
            listener_requests=listener_requests,
            metric_samples=metric_samples,
            bucket_counts=bucket_counts,
            now_ms=now_ms,
        )

    def audit_conservation(self, chronicle_id: str, policy: LayerPolicyVersion) -> SlotConservationAudit:
        return self._ledger.audit_chronicle(chronicle_id, policy)

    def summary(self) -> ChronicleAuditReport:
        return self._ledger.summary()
