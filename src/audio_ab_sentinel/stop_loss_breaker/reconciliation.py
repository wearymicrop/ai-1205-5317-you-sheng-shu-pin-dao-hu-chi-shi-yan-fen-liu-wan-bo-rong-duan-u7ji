"""Pre/post-trip traffic split reconciliation and cross-bucket stream detection."""

from __future__ import annotations

from audio_ab_sentinel.ab_policy_versioner.contracts import LayerPolicyVersion
from audio_ab_sentinel.exclusive_slot_pool.contracts import SlotPoolSnapshot
from audio_ab_sentinel.listener_salt_router.contracts import ListenerRoutingRequest, RoutingDecision
from audio_ab_sentinel.listener_salt_router.salt_hasher import route_listener

from .contracts import CrossBucketStream, TrafficReconciliationReport


def reconcile_traffic_split(
    *,
    policy_id: str,
    previous_policy: LayerPolicyVersion,
    previous_snapshot: SlotPoolSnapshot,
    updated_policy: LayerPolicyVersion,
    updated_snapshot: SlotPoolSnapshot,
    control_experiment_id: str,
    tripped_experiment_ids: tuple[str, ...],
    listener_requests: tuple[ListenerRoutingRequest, ...] | list[ListenerRoutingRequest],
) -> TrafficReconciliationReport:
    """Re-route the same listener cohort before and after the breaker refresh and reconcile buckets.

    A healthy experiment listener (pre-trip bucket is neither tripped nor control) must keep the
    exact same bucket afterwards. Any healthy -> different bucket transition is an anomalous
    cross-bucket stream that must never be silently swallowed. Moves out of a tripped bucket into
    the control bucket are the intended reclaim path and are counted separately.
    """
    tripped = set(tripped_experiment_ids)
    streams: list[CrossBucketStream] = []
    reclaimed_to_control = 0
    unchanged = 0

    for req in listener_requests:
        before: RoutingDecision = route_listener(req, previous_policy, previous_snapshot)
        after: RoutingDecision = route_listener(req, updated_policy, updated_snapshot)
        before_exp = before.experiment_id
        after_exp = after.experiment_id

        if before_exp == after_exp:
            unchanged += 1
            continue
        if before_exp in tripped and after_exp == control_experiment_id:
            reclaimed_to_control += 1
            continue
        # Anything else at this point is a healthy (or otherwise unexpected) bucket migration.
        streams.append(
            CrossBucketStream(
                listener_id=req.listener_id,
                from_experiment_id=before_exp,
                to_experiment_id=after_exp,
                slot_id=after.slot_id,
            )
        )

    healthy_rebucketed = bool(streams)
    return TrafficReconciliationReport(
        policy_id=policy_id,
        previous_policy_digest=previous_policy.policy_digest,
        new_policy_digest=updated_policy.policy_digest,
        control_experiment_id=control_experiment_id,
        tripped_experiment_ids=tuple(sorted(tripped)),
        listeners_evaluated=len(listener_requests),
        cross_bucket_streams=tuple(
            sorted(streams, key=lambda s: (s.from_experiment_id, s.to_experiment_id, s.listener_id))
        ),
        reclaimed_to_control=reclaimed_to_control,
        unchanged_assignments=unchanged,
        healthy_listeners_rebucketed=healthy_rebucketed,
        status_code="HEALTHY_CROSS_BUCKET_STREAM_DETECTED" if healthy_rebucketed else "RECONCILED_CLEAN",
    )
