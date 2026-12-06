"""SQLite WAL storage backend for exclusive A/B slot policies, breakers, and chronicles."""

from __future__ import annotations

import hashlib
import json
import sqlite3
import threading
import time
from pathlib import Path
from typing import Any


class OptimisticLockError(RuntimeError):
    """Raised when a stale lock_version attempts to mutate an A/B policy or breaker state."""

    def __init__(self, detail: str, expected_lock: int, current_lock: int) -> None:
        super().__init__(detail)
        self.expected_lock = expected_lock
        self.current_lock = current_lock


def compute_digest(obj: Any) -> str:
    """Return canonical SHA-256 hex digest of an arbitrary JSON-compatible object."""
    serialized = json.dumps(obj, sort_keys=True, ensure_ascii=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(serialized).hexdigest()


def read_sentinel_config(path: str | Path) -> dict[str, Any]:
    """Load sentinel configuration JSON file."""
    with Path(path).open("r", encoding="utf-8") as handle:
        return json.load(handle)


class SentinelSqliteStore:
    """Thread-safe SQLite WAL persistence engine for audiobook A/B traffic governance."""

    def __init__(self, db_path: str | Path) -> None:
        self._path = Path(db_path)
        if str(self._path) != ":memory:":
            self._path.parent.mkdir(parents=True, exist_ok=True)
        self._mutex = threading.RLock()
        self._conn = sqlite3.connect(str(self._path), check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._init_pragmas()
        self._init_tables()

    def _init_pragmas(self) -> None:
        with self._mutex:
            self._conn.execute("PRAGMA journal_mode=WAL;")
            self._conn.execute("PRAGMA synchronous=NORMAL;")
            self._conn.execute("PRAGMA foreign_keys=ON;")
            self._conn.commit()

    def _init_tables(self) -> None:
        with self._mutex:
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS ab_policy_versions (
                    policy_id TEXT PRIMARY KEY,
                    channel_domain TEXT NOT NULL,
                    state TEXT NOT NULL,
                    lock_version INTEGER NOT NULL,
                    effective_from_ms INTEGER NOT NULL,
                    effective_to_ms INTEGER NOT NULL,
                    total_slots INTEGER NOT NULL,
                    policy_digest TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    updated_ts_ms INTEGER NOT NULL
                );

                CREATE TABLE IF NOT EXISTS slot_pool_snapshots (
                    snapshot_key TEXT PRIMARY KEY,
                    policy_id TEXT NOT NULL,
                    lock_version INTEGER NOT NULL,
                    policy_digest TEXT NOT NULL,
                    total_slots INTEGER NOT NULL,
                    ranges_json TEXT NOT NULL,
                    created_ts_ms INTEGER NOT NULL
                );

                CREATE TABLE IF NOT EXISTS breaker_trip_events (
                    trip_id TEXT PRIMARY KEY,
                    policy_id TEXT NOT NULL,
                    experiment_id TEXT NOT NULL,
                    breaker_state TEXT NOT NULL,
                    trigger_reason TEXT NOT NULL,
                    sprt_log_odds REAL NOT NULL,
                    reclaimed_slots INTEGER NOT NULL,
                    credential_json TEXT NOT NULL,
                    tripped_ts_ms INTEGER NOT NULL
                );

                CREATE TABLE IF NOT EXISTS wal_transition_log (
                    seq_no INTEGER PRIMARY KEY AUTOINCREMENT,
                    policy_id TEXT NOT NULL,
                    stage_from TEXT NOT NULL,
                    stage_to TEXT NOT NULL,
                    verb TEXT NOT NULL,
                    detail_json TEXT NOT NULL,
                    logged_ts_ms INTEGER NOT NULL
                );

                CREATE TABLE IF NOT EXISTS chronicle_receipts (
                    chronicle_id TEXT PRIMARY KEY,
                    policy_id TEXT NOT NULL,
                    lock_version INTEGER NOT NULL,
                    policy_digest TEXT NOT NULL,
                    overlap_detected INTEGER NOT NULL,
                    allocated_slots INTEGER NOT NULL,
                    tripped_experiments INTEGER NOT NULL,
                    snapshot_json TEXT NOT NULL,
                    recorded_ts_ms INTEGER NOT NULL
                );
                """
            )
            self._conn.commit()

    def close(self) -> None:
        with self._mutex:
            self._conn.close()

    def journal_mode(self) -> str:
        with self._mutex:
            row = self._conn.execute("PRAGMA journal_mode;").fetchone()
            return str(row[0]) if row else "unknown"

    def insert_policy_draft(
        self,
        *,
        policy_id: str,
        channel_domain: str,
        effective_from_ms: int,
        effective_to_ms: int,
        total_slots: int,
        policy_digest: str,
        payload_json: str,
        now_ms: int | None = None,
    ) -> dict[str, Any]:
        ts = now_ms if now_ms is not None else int(time.time() * 1000)
        with self._mutex:
            existing = self._conn.execute(
                "SELECT lock_version FROM ab_policy_versions WHERE policy_id = ?",
                (policy_id,),
            ).fetchone()
            if existing is not None:
                raise OptimisticLockError(
                    f"policy {policy_id} already exists",
                    expected_lock=0,
                    current_lock=int(existing["lock_version"]),
                )
            self._conn.execute(
                """
                INSERT INTO ab_policy_versions (
                    policy_id, channel_domain, state, lock_version,
                    effective_from_ms, effective_to_ms, total_slots,
                    policy_digest, payload_json, updated_ts_ms
                ) VALUES (?, ?, 'DRAFT', 1, ?, ?, ?, ?, ?, ?)
                """,
                (
                    policy_id,
                    channel_domain,
                    effective_from_ms,
                    effective_to_ms,
                    total_slots,
                    policy_digest,
                    payload_json,
                    ts,
                ),
            )
            self._conn.commit()
            return self.fetch_policy(policy_id)

    def fetch_policy(self, policy_id: str) -> dict[str, Any]:
        with self._mutex:
            row = self._conn.execute(
                "SELECT * FROM ab_policy_versions WHERE policy_id = ?",
                (policy_id,),
            ).fetchone()
            if row is None:
                raise KeyError(f"Unknown policy_id: {policy_id}")
            return dict(row)

    def list_policies(self, channel_domain: str | None = None) -> list[dict[str, Any]]:
        with self._mutex:
            if channel_domain is not None:
                rows = self._conn.execute(
                    "SELECT * FROM ab_policy_versions WHERE channel_domain = ? ORDER BY effective_from_ms ASC, policy_id ASC",
                    (channel_domain,),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM ab_policy_versions ORDER BY effective_from_ms ASC, policy_id ASC"
                ).fetchall()
            return [dict(r) for r in rows]

    def fetch_active_policy(self, channel_domain: str = "audiobook_main_feed") -> dict[str, Any] | None:
        with self._mutex:
            row = self._conn.execute(
                """
                SELECT * FROM ab_policy_versions
                WHERE channel_domain = ? AND state = 'ACTIVE'
                ORDER BY lock_version DESC, updated_ts_ms DESC
                LIMIT 1
                """,
                (channel_domain,),
            ).fetchone()
            return dict(row) if row is not None else None

    def activate_policy_cas(
        self,
        *,
        policy_id: str,
        expected_lock_version: int,
        now_ms: int | None = None,
    ) -> tuple[dict[str, Any], int]:
        """Atomically activate policy with CAS check and purge stale slot snapshots."""
        ts = now_ms if now_ms is not None else int(time.time() * 1000)
        with self._mutex:
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                cur = self._conn.execute(
                    "SELECT * FROM ab_policy_versions WHERE policy_id = ?",
                    (policy_id,),
                ).fetchone()
                if cur is None:
                    raise KeyError(f"Unknown policy_id: {policy_id}")
                cur_ver = int(cur["lock_version"])
                if cur_ver != expected_lock_version:
                    raise OptimisticLockError(
                        f"Stale lock_version={expected_lock_version} for {policy_id}; current={cur_ver}",
                        expected_lock=expected_lock_version,
                        current_lock=cur_ver,
                    )
                domain = str(cur["channel_domain"])
                self._conn.execute(
                    """
                    UPDATE ab_policy_versions
                    SET state = 'SUPERSEDED', updated_ts_ms = ?
                    WHERE channel_domain = ? AND state = 'ACTIVE' AND policy_id != ?
                    """,
                    (ts, domain, policy_id),
                )
                next_ver = cur_ver + 1
                changed = self._conn.execute(
                    """
                    UPDATE ab_policy_versions
                    SET state = 'ACTIVE', lock_version = ?, updated_ts_ms = ?
                    WHERE policy_id = ? AND lock_version = ?
                    """,
                    (next_ver, ts, policy_id, expected_lock_version),
                ).rowcount
                if changed != 1:
                    raise OptimisticLockError(
                        f"Concurrent lock update on {policy_id}",
                        expected_lock=expected_lock_version,
                        current_lock=cur_ver,
                    )
                purged = self._conn.execute(
                    "DELETE FROM slot_pool_snapshots WHERE policy_id != ? OR lock_version < ?",
                    (policy_id, next_ver),
                ).rowcount
                self._conn.execute(
                    """
                    INSERT INTO wal_transition_log (
                        policy_id, stage_from, stage_to, verb, detail_json, logged_ts_ms
                    ) VALUES (?, 'ab_policy_versioner', 'exclusive_slot_pool', 'ACTIVATE_POLICY', ?, ?)
                    """,
                    (policy_id, json.dumps({"lock_version": next_ver, "purged": purged}), ts),
                )
                self._conn.commit()
            except Exception:
                self._conn.rollback()
                raise
            return self.fetch_policy(policy_id), int(purged)

    def update_policy_payload_cas(
        self,
        *,
        policy_id: str,
        expected_lock_version: int,
        new_digest: str,
        new_payload_json: str,
        now_ms: int | None = None,
    ) -> tuple[dict[str, Any], int]:
        """Update policy allocation payload (e.g. after stop-loss rollback) using CAS."""
        ts = now_ms if now_ms is not None else int(time.time() * 1000)
        with self._mutex:
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                cur = self._conn.execute(
                    "SELECT lock_version FROM ab_policy_versions WHERE policy_id = ?",
                    (policy_id,),
                ).fetchone()
                if cur is None:
                    raise KeyError(f"Unknown policy_id: {policy_id}")
                cur_ver = int(cur["lock_version"])
                if cur_ver != expected_lock_version:
                    raise OptimisticLockError(
                        f"Stale lock_version={expected_lock_version} for {policy_id}; current={cur_ver}",
                        expected_lock=expected_lock_version,
                        current_lock=cur_ver,
                    )
                next_ver = cur_ver + 1
                self._conn.execute(
                    """
                    UPDATE ab_policy_versions
                    SET lock_version = ?, policy_digest = ?, payload_json = ?, updated_ts_ms = ?
                    WHERE policy_id = ? AND lock_version = ?
                    """,
                    (next_ver, new_digest, new_payload_json, ts, policy_id, expected_lock_version),
                )
                purged = self._conn.execute(
                    "DELETE FROM slot_pool_snapshots WHERE policy_digest != ?",
                    (new_digest,),
                ).rowcount
                self._conn.commit()
            except Exception:
                self._conn.rollback()
                raise
            return self.fetch_policy(policy_id), int(purged)

    def save_slot_snapshot(
        self,
        *,
        snapshot_key: str,
        policy_id: str,
        lock_version: int,
        policy_digest: str,
        total_slots: int,
        ranges_json: str,
        now_ms: int | None = None,
    ) -> None:
        ts = now_ms if now_ms is not None else int(time.time() * 1000)
        with self._mutex:
            self._conn.execute(
                """
                INSERT INTO slot_pool_snapshots (
                    snapshot_key, policy_id, lock_version, policy_digest, total_slots, ranges_json, created_ts_ms
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(snapshot_key) DO UPDATE SET
                    ranges_json=excluded.ranges_json,
                    created_ts_ms=excluded.created_ts_ms
                """,
                (snapshot_key, policy_id, lock_version, policy_digest, total_slots, ranges_json, ts),
            )
            self._conn.commit()

    def load_slot_snapshot(self, snapshot_key: str) -> dict[str, Any] | None:
        with self._mutex:
            row = self._conn.execute(
                "SELECT * FROM slot_pool_snapshots WHERE snapshot_key = ?",
                (snapshot_key,),
            ).fetchone()
            return dict(row) if row is not None else None

    def count_slot_snapshots(self) -> int:
        with self._mutex:
            row = self._conn.execute("SELECT COUNT(*) FROM slot_pool_snapshots").fetchone()
            return int(row[0]) if row else 0

    def record_breaker_trip(
        self,
        *,
        trip_id: str,
        policy_id: str,
        experiment_id: str,
        breaker_state: str,
        trigger_reason: str,
        sprt_log_odds: float,
        reclaimed_slots: int,
        credential_json: str,
        now_ms: int | None = None,
    ) -> None:
        ts = now_ms if now_ms is not None else int(time.time() * 1000)
        with self._mutex:
            self._conn.execute(
                """
                INSERT OR REPLACE INTO breaker_trip_events (
                    trip_id, policy_id, experiment_id, breaker_state, trigger_reason,
                    sprt_log_odds, reclaimed_slots, credential_json, tripped_ts_ms
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    trip_id,
                    policy_id,
                    experiment_id,
                    breaker_state,
                    trigger_reason,
                    sprt_log_odds,
                    reclaimed_slots,
                    credential_json,
                    ts,
                ),
            )
            self._conn.commit()

    def list_breaker_trips(self) -> list[dict[str, Any]]:
        with self._mutex:
            rows = self._conn.execute(
                "SELECT * FROM breaker_trip_events ORDER BY tripped_ts_ms DESC, trip_id DESC"
            ).fetchall()
            return [dict(r) for r in rows]

    def append_transition(
        self,
        *,
        policy_id: str,
        stage_from: str,
        stage_to: str,
        verb: str,
        detail: dict[str, Any],
        now_ms: int | None = None,
    ) -> None:
        ts = now_ms if now_ms is not None else int(time.time() * 1000)
        with self._mutex:
            self._conn.execute(
                """
                INSERT INTO wal_transition_log (
                    policy_id, stage_from, stage_to, verb, detail_json, logged_ts_ms
                ) VALUES (?, ?, ?, ?, ?, ?)
                """,
                (policy_id, stage_from, stage_to, verb, json.dumps(detail, sort_keys=True), ts),
            )
            self._conn.commit()

    def list_transitions(self, policy_id: str | None = None) -> list[dict[str, Any]]:
        with self._mutex:
            if policy_id is not None:
                rows = self._conn.execute(
                    "SELECT * FROM wal_transition_log WHERE policy_id = ? ORDER BY seq_no ASC",
                    (policy_id,),
                ).fetchall()
            else:
                rows = self._conn.execute("SELECT * FROM wal_transition_log ORDER BY seq_no ASC").fetchall()
            return [dict(r) for r in rows]

    def save_chronicle(
        self,
        *,
        chronicle_id: str,
        policy_id: str,
        lock_version: int,
        policy_digest: str,
        overlap_detected: bool,
        allocated_slots: int,
        tripped_experiments: int,
        snapshot_json: str,
        now_ms: int | None = None,
    ) -> None:
        ts = now_ms if now_ms is not None else int(time.time() * 1000)
        with self._mutex:
            self._conn.execute(
                """
                INSERT OR REPLACE INTO chronicle_receipts (
                    chronicle_id, policy_id, lock_version, policy_digest,
                    overlap_detected, allocated_slots, tripped_experiments,
                    snapshot_json, recorded_ts_ms
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    chronicle_id,
                    policy_id,
                    lock_version,
                    policy_digest,
                    1 if overlap_detected else 0,
                    allocated_slots,
                    tripped_experiments,
                    snapshot_json,
                    ts,
                ),
            )
            self._conn.commit()

    def fetch_chronicle(self, chronicle_id: str) -> dict[str, Any] | None:
        with self._mutex:
            row = self._conn.execute(
                "SELECT * FROM chronicle_receipts WHERE chronicle_id = ?",
                (chronicle_id,),
            ).fetchone()
            return dict(row) if row is not None else None

    def list_chronicles(self, limit: int = 50) -> list[dict[str, Any]]:
        with self._mutex:
            rows = self._conn.execute(
                "SELECT * FROM chronicle_receipts ORDER BY recorded_ts_ms DESC, chronicle_id DESC LIMIT ?",
                (limit,),
            ).fetchall()
            return [dict(r) for r in rows]
