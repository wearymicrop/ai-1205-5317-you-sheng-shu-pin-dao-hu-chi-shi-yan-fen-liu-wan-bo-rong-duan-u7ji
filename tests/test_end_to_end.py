"""End-to-end CLI and ThreadingHTTPServer integration tests for audio_ab_sentinel."""

from __future__ import annotations

import io
import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from contextlib import redirect_stdout
from pathlib import Path

from audio_ab_sentinel.cli import main as cli_main
from audio_ab_sentinel.server import create_sentinel_server


def _project_root() -> Path:
    return Path(__file__).resolve().parents[1]


def _http_call(url: str, method: str = "GET", payload: dict | None = None) -> tuple[int, dict]:
    raw = None if payload is None else json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=raw,
        method=method,
        headers={"Content-Type": "application/json"} if raw is not None else {},
    )
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read().decode("utf-8"))


class TestEndToEndAudioSentinel(unittest.TestCase):
    """End-to-end integration tests across CLI and ThreadingHTTPServer."""

    def test_cli_demo_succeeds_with_zero_overlap(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cli_main(["demo"])
        self.assertEqual(rc, 0)
        out = json.loads(buf.getvalue())
        self.assertEqual(out["command"], "demo")
        self.assertEqual(out["wal_mode"].lower(), "wal")
        self.assertFalse(out["receipt"]["overlap_detected"])
        self.assertEqual(out["receipt"]["allocated_slots"], 10_000)
        self.assertTrue(out["conservation_audit"]["disjoint_verified"])

    def test_cli_degraded_triggers_overlap_lock_cuped_and_breaker(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cli_main(["degraded"])
        self.assertEqual(rc, 0)
        out = json.loads(buf.getvalue())
        self.assertEqual(out["command"], "degraded")
        self.assertTrue(out["overlap_window_blocked"])
        self.assertTrue(out["stale_lock_blocked"])
        self.assertEqual(out["cuped_leaked_rejected"], 1)
        self.assertEqual(out["breaker_state"], "TRIPPED")
        self.assertEqual(out["tripped_experiments"], ["exp_cliffhanger_rerank"])
        self.assertEqual(out["allocated_slots"], 10_000)

    def test_cli_allocate_slots_hamilton_rollout(self) -> None:
        spec_path = _project_root() / "sample_data/hamilton_rollout.json"
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cli_main(["allocate-slots", "--spec", str(spec_path)])
        self.assertEqual(rc, 0)
        out = json.loads(buf.getvalue())
        self.assertTrue(out["disjoint"])
        self.assertEqual(out["allocated_slots"], 10_000)
        total = sum(r["end_slot"] - r["start_slot"] for r in out["ranges"])
        self.assertEqual(total, 10_000)

    def test_cli_evaluate_and_audit_chronicle(self) -> None:
        deg_path = _project_root() / "sample_data/degraded_experiments.json"
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = str(Path(tmpdir) / "e2e_cli.sqlite3")
            b1 = io.StringIO()
            with redirect_stdout(b1):
                rc1 = cli_main(["evaluate-guardrail", "--input", str(deg_path), "--db", db_path, "--chronicle-id", "chr-1"])
            self.assertEqual(rc1, 0)
            res1 = json.loads(b1.getvalue())
            self.assertEqual(res1["breaker_state"], "TRIPPED")

            b2 = io.StringIO()
            with redirect_stdout(b2):
                rc2 = cli_main(["audit-chronicle", "--chronicle-id", "chr-1", "--db", db_path])
            self.assertEqual(rc2, 0)
            res2 = json.loads(b2.getvalue())
            self.assertTrue(res2["audit"]["disjoint_verified"])

    def test_http_healthz_routes_slots_router_and_breaker_trip(self) -> None:
        with (_project_root() / "sample_data/degraded_experiments.json").open("r", encoding="utf-8") as fh:
            deg_payload = json.load(fh)

        with tempfile.TemporaryDirectory() as tmpdir:
            httpd, rt = create_sentinel_server(
                host="127.0.0.1",
                port=0,
                db_path=Path(tmpdir) / "http_sentinel.sqlite3",
                config_path=_project_root() / "configs/sentinel_ab_policy.json",
            )
            th = threading.Thread(target=httpd.serve_forever, daemon=True)
            th.start()
            try:
                base = f"http://127.0.0.1:{httpd.server_address[1]}"
                st_h, health = _http_call(f"{base}/healthz")
                self.assertEqual(st_h, 200)
                self.assertEqual(health["wal_mode"].lower(), "wal")

                st_r, routes = _http_call(f"{base}/routes")
                self.assertEqual(st_r, 200)
                self.assertGreaterEqual(len(routes["routes"]), 8)

                st_s, slots = _http_call(f"{base}/api/slots/allocate", method="POST", payload={})
                self.assertEqual(st_s, 200)
                self.assertTrue(slots["disjoint_verified"])

                st_rt, assign = _http_call(
                    f"{base}/api/router/assign",
                    method="POST",
                    payload={"listener_ids": deg_payload["listener_ids"], "now_ms": deg_payload["now_ms"]},
                )
                self.assertEqual(st_rt, 200)
                self.assertEqual(len(assign["assignments"]), len(deg_payload["listener_ids"]))

                st_b, brk = _http_call(
                    f"{base}/api/breaker/evaluate-trip",
                    method="POST",
                    payload=deg_payload,
                )
                self.assertEqual(st_b, 200)
                self.assertEqual(brk["breaker_state"], "TRIPPED")
                self.assertEqual(brk["cuped_leaked_rejected"], 1)
            finally:
                httpd.shutdown()
                httpd.server_close()
                rt.close()

    def test_http_policy_overlap_and_stale_lock_return_409(self) -> None:
        with (_project_root() / "sample_data/hamilton_rollout.json").open("r", encoding="utf-8") as fh:
            rollout = json.load(fh)

        with tempfile.TemporaryDirectory() as tmpdir:
            httpd, rt = create_sentinel_server(
                host="127.0.0.1",
                port=0,
                db_path=Path(tmpdir) / "http_409.sqlite3",
                config_path=_project_root() / "configs/sentinel_ab_policy.json",
            )
            th = threading.Thread(target=httpd.serve_forever, daemon=True)
            th.start()
            try:
                base = f"http://127.0.0.1:{httpd.server_address[1]}"
                st1, ok_act = _http_call(
                    f"{base}/api/policies/activate",
                    method="POST",
                    payload={"spec": rollout, "expected_lock_version": 1},
                )
                self.assertEqual(st1, 200)
                self.assertEqual(ok_act["lock_version"], 2)

                st_stale, _ = _http_call(
                    f"{base}/api/policies/activate",
                    method="POST",
                    payload={"policy_id": rollout["policy_id"], "expected_lock_version": 1},
                )
                self.assertEqual(st_stale, 409)

                overlapping = dict(rollout)
                overlapping["policy_id"] = "audio-ab-overlap"
                st_ov, ov_err = _http_call(
                    f"{base}/api/policies/activate",
                    method="POST",
                    payload={"spec": overlapping, "expected_lock_version": 1},
                )
                self.assertEqual(st_ov, 409)
                self.assertEqual(ov_err["error"], "WindowOverlapError")
            finally:
                httpd.shutdown()
                httpd.server_close()
                rt.close()


if __name__ == "__main__":
    unittest.main()
