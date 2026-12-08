"""SQLite WAL contract ledger, downstream hash tracking, and atomic snapshot persistence."""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any


class ContractEpochConflict(RuntimeError):
    """Raised when a contract upgrade presents a stale expected_version."""

    def __init__(self, expected_epoch: int, actual_epoch: int) -> None:
        self.code = "STALE_CONTRACT_VERSION"
        self.expected_epoch = expected_epoch
        self.actual_epoch = actual_epoch
        super().__init__(
            f"STALE_CONTRACT_VERSION: expected {expected_epoch}, active {actual_epoch}"
        )


@dataclass(frozen=True)
class ContractLedgerRow:
    epoch_id: int
    schema_tag: str
    config_hash: str
    spec_json: str
    recorded_ts: int
    note: str


def digest_contract_spec(spec: dict[str, Any]) -> str:
    serialized = json.dumps(spec, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(serialized.encode("utf-8")).hexdigest()[:20]


class KilnLedgerStore:
    """Manages SQLite WAL storage with regular-file blocker fallback to in-memory SQLite."""

    def __init__(self, db_location: str | Path | None = None) -> None:
        self.db_location = str(db_location) if db_location is not None else ":memory:"
        self.in_memory_fallback = False
        self.fallback_diagnostic = ""
        self._resident_conn: sqlite3.Connection | None = None

        if self.db_location == ":memory:":
            self._resident_conn = self._create_sqlite(":memory:")
            self._bootstrap_tables(self._resident_conn)
        else:
            try:
                p = Path(self.db_location)
                if p.parent.exists() and not p.parent.is_dir():
                    raise NotADirectoryError(f"cannot create sqlite under file: {p.parent}")
                p.parent.mkdir(parents=True, exist_ok=True)
                conn = self._create_sqlite(str(p))
                self._bootstrap_tables(conn)
                conn.close()
            except OSError as exc:
                self.in_memory_fallback = True
                self.fallback_diagnostic = f"LEDGER_MEMORY_FALLBACK: {exc}"
                self._resident_conn = self._create_sqlite(":memory:")
                self._bootstrap_tables(self._resident_conn)

    @staticmethod
    def _create_sqlite(dsn: str) -> sqlite3.Connection:
        conn = sqlite3.connect(dsn, check_same_thread=False, timeout=12.0)
        conn.row_factory = sqlite3.Row
        if dsn != ":memory:":
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("PRAGMA busy_timeout=5000;")
        return conn

    def _acquire(self) -> tuple[sqlite3.Connection, bool]:
        if self._resident_conn is not None:
            return self._resident_conn, False
        try:
            return self._create_sqlite(self.db_location), True
        except OSError as exc:
            self.in_memory_fallback = True
            self.fallback_diagnostic = f"LEDGER_MEMORY_FALLBACK: {exc}"
            self._resident_conn = self._create_sqlite(":memory:")
            self._bootstrap_tables(self._resident_conn)
            return self._resident_conn, False

    @staticmethod
    def _bootstrap_tables(conn: sqlite3.Connection) -> None:
        with conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS kiln_contract_epochs (
                    epoch_id INTEGER PRIMARY KEY,
                    schema_tag TEXT NOT NULL,
                    config_hash TEXT NOT NULL,
                    spec_json TEXT NOT NULL,
                    recorded_ts INTEGER NOT NULL,
                    note TEXT NOT NULL,
                    is_live INTEGER NOT NULL DEFAULT 0
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS downstream_hash_watch (
                    subsystem TEXT PRIMARY KEY,
                    observed_hash TEXT NOT NULL,
                    observed_epoch INTEGER NOT NULL,
                    sync_state TEXT NOT NULL,
                    updated_ts INTEGER NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS emitted_frame_audit (
                    frame_uid TEXT PRIMARY KEY,
                    batch_id TEXT NOT NULL,
                    epoch_id INTEGER NOT NULL,
                    config_hash TEXT NOT NULL,
                    outage_tier TEXT NOT NULL,
                    leak_blocked_count INTEGER NOT NULL,
                    frame_payload_json TEXT NOT NULL,
                    emitted_ts INTEGER NOT NULL
                )
                """
            )

    def ensure_genesis_contract(self, schema_tag: str, spec: dict[str, Any], ts: int) -> ContractLedgerRow:
        conn, close_after = self._acquire()
        try:
            live = conn.execute("SELECT * FROM kiln_contract_epochs WHERE is_live = 1 LIMIT 1").fetchone()
            if live is not None:
                return ContractLedgerRow(
                    epoch_id=int(live["epoch_id"]),
                    schema_tag=str(live["schema_tag"]),
                    config_hash=str(live["config_hash"]),
                    spec_json=str(live["spec_json"]),
                    recorded_ts=int(live["recorded_ts"]),
                    note=str(live["note"]),
                )
            h = digest_contract_spec({"schema_tag": schema_tag, **spec})
            encoded = json.dumps(spec, sort_keys=True, ensure_ascii=False)
            with conn:
                conn.execute(
                    "INSERT INTO kiln_contract_epochs (epoch_id, schema_tag, config_hash, spec_json, recorded_ts, note, is_live) VALUES (?, ?, ?, ?, ?, ?, 1)",
                    (1, schema_tag, h, encoded, ts, "GENESIS_CONTRACT"),
                )
            return ContractLedgerRow(1, schema_tag, h, encoded, ts, "GENESIS_CONTRACT")
        finally:
            if close_after:
                conn.close()

    def read_live_contract(self) -> ContractLedgerRow | None:
        conn, close_after = self._acquire()
        try:
            row = conn.execute("SELECT * FROM kiln_contract_epochs WHERE is_live = 1 LIMIT 1").fetchone()
            if row is None:
                return None
            return ContractLedgerRow(
                epoch_id=int(row["epoch_id"]),
                schema_tag=str(row["schema_tag"]),
                config_hash=str(row["config_hash"]),
                spec_json=str(row["spec_json"]),
                recorded_ts=int(row["recorded_ts"]),
                note=str(row["note"]),
            )
        finally:
            if close_after:
                conn.close()

    def advance_contract_epoch(
        self,
        expected_epoch: int,
        schema_tag: str,
        spec: dict[str, Any],
        ts: int,
        note: str,
        invalidated_subsystems: tuple[str, ...],
    ) -> ContractLedgerRow:
        conn, close_after = self._acquire()
        try:
            conn.execute("BEGIN IMMEDIATE")
            live = conn.execute("SELECT epoch_id FROM kiln_contract_epochs WHERE is_live = 1 LIMIT 1").fetchone()
            top = conn.execute("SELECT MAX(epoch_id) AS top_id FROM kiln_contract_epochs").fetchone()
            top_epoch = int(top["top_id"]) if top and top["top_id"] is not None else 0
            live_epoch = int(live["epoch_id"]) if live is not None else top_epoch
            if expected_epoch != live_epoch:
                conn.rollback()
                raise ContractEpochConflict(expected_epoch, live_epoch)
            new_epoch = top_epoch + 1
            h = digest_contract_spec({"schema_tag": schema_tag, **spec})
            encoded = json.dumps(spec, sort_keys=True, ensure_ascii=False)
            conn.execute("UPDATE kiln_contract_epochs SET is_live = 0 WHERE is_live = 1")
            conn.execute(
                "INSERT INTO kiln_contract_epochs (epoch_id, schema_tag, config_hash, spec_json, recorded_ts, note, is_live) VALUES (?, ?, ?, ?, ?, ?, 1)",
                (new_epoch, schema_tag, h, encoded, ts, note),
            )
            for sub in invalidated_subsystems:
                conn.execute(
                    """
                    INSERT INTO downstream_hash_watch (subsystem, observed_hash, observed_epoch, sync_state, updated_ts)
                    VALUES (?, ?, ?, 'STALE_REBUILD_REQUIRED', ?)
                    ON CONFLICT(subsystem) DO UPDATE SET
                        observed_hash = excluded.observed_hash,
                        observed_epoch = excluded.observed_epoch,
                        sync_state = 'STALE_REBUILD_REQUIRED',
                        updated_ts = excluded.updated_ts
                    """,
                    (sub, h, new_epoch, ts),
                )
            conn.commit()
            return ContractLedgerRow(new_epoch, schema_tag, h, encoded, ts, note)
        finally:
            if close_after:
                conn.close()

    def mark_subsystem_synced(self, subsystem: str, config_hash: str, epoch_id: int, ts: int) -> None:
        conn, close_after = self._acquire()
        try:
            with conn:
                conn.execute(
                    """
                    INSERT INTO downstream_hash_watch (subsystem, observed_hash, observed_epoch, sync_state, updated_ts)
                    VALUES (?, ?, ?, 'SYNCED', ?)
                    ON CONFLICT(subsystem) DO UPDATE SET
                        observed_hash = excluded.observed_hash,
                        observed_epoch = excluded.observed_epoch,
                        sync_state = 'SYNCED',
                        updated_ts = excluded.updated_ts
                    """,
                    (subsystem, config_hash, epoch_id, ts),
                )
        finally:
            if close_after:
                conn.close()

    def query_subsystem_watch(self) -> list[dict[str, Any]]:
        conn, close_after = self._acquire()
        try:
            rows = conn.execute(
                "SELECT subsystem, observed_hash, observed_epoch, sync_state, updated_ts FROM downstream_hash_watch ORDER BY subsystem"
            ).fetchall()
            return [dict(r) for r in rows]
        finally:
            if close_after:
                conn.close()

    def write_frame_audit(
        self,
        frame_uid: str,
        batch_id: str,
        epoch_id: int,
        config_hash: str,
        outage_tier: str,
        leak_blocked_count: int,
        frame_payload: dict[str, Any],
        emitted_ts: int,
    ) -> None:
        conn, close_after = self._acquire()
        try:
            with conn:
                conn.execute(
                    """
                    INSERT OR REPLACE INTO emitted_frame_audit
                    (frame_uid, batch_id, epoch_id, config_hash, outage_tier, leak_blocked_count, frame_payload_json, emitted_ts)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        frame_uid,
                        batch_id,
                        epoch_id,
                        config_hash,
                        outage_tier,
                        leak_blocked_count,
                        json.dumps(frame_payload, ensure_ascii=False),
                        emitted_ts,
                    ),
                )
        finally:
            if close_after:
                conn.close()

    def fetch_frame_audits(self, limit: int = 40) -> list[dict[str, Any]]:
        conn, close_after = self._acquire()
        try:
            rows = conn.execute(
                "SELECT * FROM emitted_frame_audit ORDER BY emitted_ts DESC, frame_uid DESC LIMIT ?",
                (limit,),
            ).fetchall()
            out = []
            for r in rows:
                out.append(
                    {
                        "frame_uid": r["frame_uid"],
                        "batch_id": r["batch_id"],
                        "epoch_id": int(r["epoch_id"]),
                        "config_hash": r["config_hash"],
                        "outage_tier": r["outage_tier"],
                        "leak_blocked_count": int(r["leak_blocked_count"]),
                        "frame_payload": json.loads(r["frame_payload_json"]),
                        "emitted_ts": int(r["emitted_ts"]),
                    }
                )
            return out
        finally:
            if close_after:
                conn.close()

    def dump_atomic_ledger(self, dest_file: str | Path) -> dict[str, Any]:
        live = self.read_live_contract()
        bundle = {
            "in_memory_fallback": self.in_memory_fallback,
            "fallback_diagnostic": self.fallback_diagnostic,
            "live_contract": (
                {
                    "epoch_id": live.epoch_id,
                    "schema_tag": live.schema_tag,
                    "config_hash": live.config_hash,
                    "recorded_ts": live.recorded_ts,
                    "note": live.note,
                }
                if live
                else None
            ),
            "downstream_watch": self.query_subsystem_watch(),
            "recent_frames": self.fetch_frame_audits(limit=20),
        }
        dest = Path(dest_file)
        try:
            if dest.parent.exists() and not dest.parent.is_dir():
                raise NotADirectoryError(f"parent is not a directory: {dest.parent}")
            dest.parent.mkdir(parents=True, exist_ok=True)
            fd, tmp_path = tempfile.mkstemp(prefix=".kiln_ledger_", suffix=".json", dir=str(dest.parent))
            try:
                with os.fdopen(fd, "w", encoding="utf-8") as fp:
                    json.dump(bundle, fp, ensure_ascii=False, indent=2)
                    fp.flush()
                    os.fsync(fp.fileno())
                os.replace(tmp_path, dest)
            except BaseException:
                if os.path.exists(tmp_path):
                    os.unlink(tmp_path)
                raise
            bundle["dump_status"] = "OK_WRITTEN"
            bundle["dest_path"] = str(dest)
        except OSError as exc:
            bundle["dump_status"] = "LEDGER_MEMORY_FALLBACK"
            bundle["dump_error"] = str(exc)
        return bundle
