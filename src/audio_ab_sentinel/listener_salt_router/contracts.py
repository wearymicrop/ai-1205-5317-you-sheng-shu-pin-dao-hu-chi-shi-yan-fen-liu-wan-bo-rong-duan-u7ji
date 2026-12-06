"""Data contracts for salted listener routing and sample ratio mismatch auditing."""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True)
class ListenerRoutingRequest:
    """Incoming audiobook channel request for exclusive A/B slot assignment."""

    listener_id: str
    channel_domain: str
    request_ts_ms: int
    device_tier: str = "mobile"


@dataclass(frozen=True)
class RoutingDecision:
    """Deterministic routing assignment into an exclusive slot range."""

    listener_id: str
    slot_id: int
    experiment_id: str
    is_control: bool
    policy_id: str
    policy_digest: str


@dataclass(frozen=True)
class TrafficBalanceAudit:
    """Sample Ratio Mismatch (SRM) diagnostic summary across experiments."""

    total_routed: int
    chi_square_stat: float
    g_test_stat: float
    srm_alert: bool
    status_code: str
    observed_counts: dict[str, int] = field(default_factory=dict)
    expected_counts: dict[str, float] = field(default_factory=dict)
    max_relative_deviation: float = 0.0
