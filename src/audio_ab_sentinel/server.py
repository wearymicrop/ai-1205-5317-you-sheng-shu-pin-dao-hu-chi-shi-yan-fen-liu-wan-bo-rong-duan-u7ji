"""Standard library ThreadingHTTPServer API for audio_ab_sentinel."""

from __future__ import annotations

import argparse
import json
import os
from dataclasses import asdict
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from audio_ab_sentinel.ab_policy_versioner import (
    AbPolicyService,
    AllocationQuota,
    EffectiveWindow,
    LayerPolicySpec,
    StalePolicyCommitError,
    WindowOverlapError,
)
from audio_ab_sentinel.audio_ab_chronicle import AudioChronicleService
from audio_ab_sentinel.core import OptimisticLockError, SentinelSqliteStore, read_sentinel_config
from audio_ab_sentinel.cuped_variance_est import CupedService
from audio_ab_sentinel.exclusive_slot_pool import (
    ExclusiveSlotService,
    SlotAllocationError,
    SlotRuleCycleError,
)
from audio_ab_sentinel.listener_salt_router import ListenerRouterService, ListenerRoutingRequest
from audio_ab_sentinel.skip_drop_guardrail import GuardrailService
from audio_ab_sentinel.stop_loss_breaker import StopLossBreakerService

SENTINEL_ROUTES = [
    {"method": "GET", "path": "/healthz", "summary": "Liveness and SQLite WAL status"},
    {"method": "GET", "path": "/routes", "summary": "List registered sentinel JSON routes"},
    {"method": "GET", "path": "/api/policies", "summary": "List versioned A/B slot policies"},
    {"method": "POST", "path": "/api/policies/activate", "summary": "Register or CAS-activate policy version"},
    {"method": "POST", "path": "/api/slots/allocate", "summary": "Allocate zero-overlap Hamilton slot snapshot"},
    {"method": "POST", "path": "/api/router/assign", "summary": "Route listener batch and check SRM"},
    {"method": "POST", "path": "/api/cuped/estimate", "summary": "Run pre-period fenced CUPED estimator"},
    {"method": "POST", "path": "/api/guardrails/evaluate", "summary": "Evaluate sequential skip & complaint guardrails"},
    {"method": "POST", "path": "/api/breaker/evaluate-trip", "summary": "Run full cycle and execute stop-loss trip"},
    {"method": "GET", "path": "/api/chronicle/snapshots", "summary": "Summarize WAL governance chronicles"},
]


class SentinelApiRuntime:
    """Thread-safe service registry bound to the HTTP server."""

    def __init__(self, db_path: str | Path, config_path: str | Path) -> None:
        self.store = SentinelSqliteStore(db_path)
        self.config = read_sentinel_config(config_path)
        self.policy_svc = AbPolicyService(self.store)
        self.slot_svc = ExclusiveSlotService(self.store)
        self.router_svc = ListenerRouterService()
        self.cuped_svc = CupedService()
        self.guardrail_svc = GuardrailService()
        self.breaker_svc = StopLossBreakerService(self.store)
        self.chronicle_svc = AudioChronicleService(self.store)
        self.policy_svc.ensure_default_policy(self.config)

    def close(self) -> None:
        self.store.close()


def make_sentinel_handler(rt: SentinelApiRuntime) -> type[BaseHTTPRequestHandler]:
    """Build HTTP request handler class bound to SentinelApiRuntime."""

    class SentinelRequestHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

        def _write_json(self, code: int, payload: Any) -> None:
            body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _read_json(self) -> dict[str, Any]:
            length = int(self.headers.get("Content-Length", "0"))
            if length <= 0:
                return {}
            return json.loads(self.rfile.read(length).decode("utf-8"))

        def do_GET(self) -> None:  # noqa: N802
            path = urlparse(self.path).path
            if path == "/healthz":
                active = rt.policy_svc.get_active()
                self._write_json(
                    HTTPStatus.OK,
                    {
                        "status": "ok",
                        "service": "audio_ab_sentinel",
                        "wal_mode": rt.store.journal_mode(),
                        "active_policy": active.policy_id if active else None,
                    },
                )
                return
            if path == "/routes":
                self._write_json(HTTPStatus.OK, {"routes": SENTINEL_ROUTES})
                return
            if path == "/api/policies":
                items = [
                    {
                        "policy_id": p.policy_id,
                        "channel_domain": p.channel_domain,
                        "state": p.state,
                        "lock_version": p.lock_version,
                        "total_slots": p.spec.total_slots,
                        "policy_digest": p.policy_digest,
                    }
                    for p in rt.policy_svc.list_all()
                ]
                self._write_json(HTTPStatus.OK, {"policies": items})
                return
            if path == "/api/chronicle/snapshots":
                self._write_json(HTTPStatus.OK, asdict(rt.chronicle_svc.summary()))
                return
            self._write_json(HTTPStatus.NOT_FOUND, {"error": "NOT_FOUND", "path": path})

        def do_POST(self) -> None:  # noqa: N802
            path = urlparse(self.path).path
            try:
                body = self._read_json()
            except Exception as exc:
                self._write_json(HTTPStatus.BAD_REQUEST, {"error": "INVALID_JSON", "detail": str(exc)})
                return

            try:
                if path == "/api/policies/activate":
                    if "spec" in body:
                        raw = body["spec"]
                        allocs = tuple(
                            AllocationQuota(
                                experiment_id=str(a["experiment_id"]),
                                weight=float(a["weight"]),
                                is_control=bool(a.get("is_control", False)),
                            )
                            for a in raw["allocations"]
                        )
                        spec = LayerPolicySpec(
                            policy_id=str(raw["policy_id"]),
                            channel_domain=str(raw.get("channel_domain", rt.config["channel_domain"])),
                            schema_tag=str(raw.get("schema_tag", rt.config["schema_tag"])),
                            domain_salt=str(raw.get("domain_salt", rt.config["domain_salt"])),
                            total_slots=int(raw.get("total_slots", rt.config["total_slots"])),
                            effective_window=EffectiveWindow(
                                effective_from_ms=int(raw["effective_from_ms"]),
                                effective_to_ms=int(raw["effective_to_ms"]),
                            ),
                            allocations=allocs,
                            guardrail_thresholds={
                                k: float(v)
                                for k, v in raw.get("guardrail_thresholds", rt.config["guardrail_thresholds"]).items()
                            },
                            dag_dependencies={
                                k: tuple(v) for k, v in raw.get("dag_dependencies", {}).items()
                            },
                        )
                        draft = rt.policy_svc.register_draft(spec, allow_overlap=bool(body.get("allow_overlap", False)))
                        pid = draft.policy_id
                        expected_ver = int(body.get("expected_lock_version", draft.lock_version))
                    else:
                        pid = str(body["policy_id"])
                        expected_ver = int(body["expected_lock_version"])
                    receipt = rt.policy_svc.activate(pid, expected_lock_version=expected_ver)
                    self._write_json(
                        HTTPStatus.OK,
                        {
                            "policy_id": receipt.activated_policy.policy_id,
                            "lock_version": receipt.activated_policy.lock_version,
                            "policy_digest": receipt.activated_policy.policy_digest,
                            "purged_slot_snapshots": receipt.purged_slot_snapshots,
                            "propagated_modules": list(receipt.propagated_modules),
                        },
                    )
                    return

                active = rt.policy_svc.get_active()
                if active is None:
                    raise KeyError("No active policy available")

                if path == "/api/slots/allocate":
                    snap = rt.slot_svc.allocate_snapshot(active)
                    disjoint, allocated = rt.slot_svc.verify_snapshot_disjoint(snap)
                    self._write_json(
                        HTTPStatus.OK,
                        {
                            "snapshot": asdict(snap),
                            "disjoint_verified": disjoint,
                            "allocated_slots": allocated,
                        },
                    )
                    return

                if path == "/api/router/assign":
                    snap = rt.slot_svc.allocate_snapshot(active)
                    ts_ms = int(body.get("now_ms", 1_796_470_000_000))
                    reqs = [
                        ListenerRoutingRequest(
                            listener_id=str(lid),
                            channel_domain=active.channel_domain,
                            request_ts_ms=ts_ms,
                        )
                        for lid in body.get("listener_ids", [])
                    ]
                    decs, srm = rt.router_svc.assign_batch(reqs, policy=active, snapshot=snap)
                    self._write_json(
                        HTTPStatus.OK,
                        {
                            "assignments": [asdict(d) for d in decs],
                            "srm_audit": asdict(srm),
                        },
                    )
                    return

                if path == "/api/cuped/estimate":
                    ctrl = str(body.get("control_experiment_id", "exp_control_baseline"))
                    report = rt.cuped_svc.estimate_from_samples(
                        body.get("metric_samples", []),
                        control_experiment_id=ctrl,
                    )
                    self._write_json(HTTPStatus.OK, asdict(report))
                    return

                if path == "/api/guardrails/evaluate":
                    ctrl = str(body.get("control_experiment_id", "exp_control_baseline"))
                    cuped = rt.cuped_svc.estimate_from_samples(
                        body.get("metric_samples", []),
                        control_experiment_id=ctrl,
                    )
                    batch = rt.guardrail_svc.evaluate(
                        policy=active,
                        bucket_counts=body.get("bucket_counts", []),
                        cuped_report=cuped,
                        control_experiment_id=ctrl,
                    )
                    self._write_json(HTTPStatus.OK, asdict(batch))
                    return

                if path == "/api/breaker/evaluate-trip":
                    ts_ms = int(body.get("now_ms", 1_796_470_000_000))
                    reqs = [
                        ListenerRoutingRequest(
                            listener_id=str(lid),
                            channel_domain=active.channel_domain,
                            request_ts_ms=ts_ms,
                        )
                        for lid in body.get("listener_ids", [])
                    ]
                    receipt = rt.chronicle_svc.run_cycle(
                        chronicle_id=str(body.get("chronicle_id", f"api-{ts_ms}")),
                        policy=active,
                        listener_requests=reqs,
                        metric_samples=body.get("metric_samples", []),
                        bucket_counts=body.get("bucket_counts", []),
                        now_ms=ts_ms,
                    )
                    self._write_json(
                        HTTPStatus.OK,
                        {
                            "chronicle_id": receipt.chronicle_id,
                            "breaker_state": receipt.breaker_state,
                            "tripped_experiments": list(receipt.tripped_experiments),
                            "lock_version": receipt.lock_version,
                            "allocated_slots": receipt.allocated_slots,
                            "overlap_detected": receipt.overlap_detected,
                            "cuped_leaked_rejected": receipt.cuped_leaked_rejected,
                        },
                    )
                    return

                self._write_json(HTTPStatus.NOT_FOUND, {"error": "NOT_FOUND", "path": path})
            except (StalePolicyCommitError, OptimisticLockError, WindowOverlapError) as exc:
                self._write_json(HTTPStatus.CONFLICT, {"error": type(exc).__name__, "detail": str(exc)})
            except (SlotAllocationError, SlotRuleCycleError, ValueError, KeyError) as exc:
                self._write_json(HTTPStatus.BAD_REQUEST, {"error": type(exc).__name__, "detail": str(exc)})

    return SentinelRequestHandler


def create_sentinel_server(
    *,
    host: str = "127.0.0.1",
    port: int = 8000,
    db_path: str | Path | None = None,
    config_path: str | Path | None = None,
) -> tuple[ThreadingHTTPServer, SentinelApiRuntime]:
    root = Path(__file__).resolve().parents[2]
    resolved_db = db_path or os.environ.get("SENTINEL_DB_PATH", "/tmp/audio_ab_sentinel.sqlite3")
    resolved_cfg = config_path or os.environ.get("SENTINEL_POLICY_PATH", str(root / "configs/sentinel_ab_policy.json"))
    rt = SentinelApiRuntime(resolved_db, resolved_cfg)
    httpd = ThreadingHTTPServer((host, port), make_sentinel_handler(rt))
    return httpd, rt


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="HTTP JSON server for audio_ab_sentinel")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=int(os.environ.get("SENTINEL_PORT", "8000")))
    parser.add_argument("--db", default=None)
    parser.add_argument("--config", default=None)
    args = parser.parse_args(argv)
    httpd, rt = create_sentinel_server(host=args.host, port=args.port, db_path=args.db, config_path=args.config)
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        httpd.shutdown()
        httpd.server_close()
        rt.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
