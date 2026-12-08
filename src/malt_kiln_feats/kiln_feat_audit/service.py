"""Audit ledger recording feature frames, contract hash sync, and atomic dumps."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any

from ..kiln_ledger_store import KilnLedgerStore
from ..malt_contract_vault.contracts import KilnContractSpec
from .contracts import FrameAuditRecord, KilnAuditSummary


class KilnFeatureAudit:
    """Tracks emitted malt kiln feature frames against live contract epochs."""

    def __init__(self, store: KilnLedgerStore) -> None:
        self.store = store
        self._last_verified_hash = ""

    def record_frame(
        self,
        batch_id: str,
        contract: KilnContractSpec,
        outage_tier: str,
        leak_blocked_count: int,
        frame_payload: dict[str, Any],
        emitted_ts: int,
    ) -> FrameAuditRecord:
        payload_hash = str(frame_payload.get("config_hash", contract.config_hash))
        if payload_hash != contract.config_hash:
            raise ValueError(
                f"CONTRACT_HASH_MISMATCH: frame={payload_hash}, live={contract.config_hash}"
            )
        uid_raw = json.dumps(
            {
                "batch_id": batch_id,
                "epoch": contract.epoch_id,
                "hash": contract.config_hash,
                "tier": outage_tier,
                "ts": emitted_ts,
            },
            sort_keys=True,
        )
        frame_uid = "KFRM-" + hashlib.sha256(uid_raw.encode("utf-8")).hexdigest()[:12].upper()

        self.store.write_frame_audit(
            frame_uid=frame_uid,
            batch_id=batch_id,
            epoch_id=contract.epoch_id,
            config_hash=contract.config_hash,
            outage_tier=outage_tier,
            leak_blocked_count=leak_blocked_count,
            frame_payload=frame_payload,
            emitted_ts=emitted_ts,
        )
        self.store.mark_subsystem_synced("moisture_schema_bridge", contract.config_hash, contract.epoch_id, emitted_ts)
        self.store.mark_subsystem_synced("damper_outage_mux", contract.config_hash, contract.epoch_id, emitted_ts)
        self.store.mark_subsystem_synced("kiln_feat_audit", contract.config_hash, contract.epoch_id, emitted_ts)
        self._last_verified_hash = contract.config_hash

        return FrameAuditRecord(
            frame_uid=frame_uid,
            batch_id=batch_id,
            epoch_id=contract.epoch_id,
            config_hash=contract.config_hash,
            outage_tier=outage_tier,
            leak_blocked_count=leak_blocked_count,
            frame_payload=frame_payload,
            emitted_ts=emitted_ts,
            ledger_mode="MEMORY_FALLBACK" if self.store.in_memory_fallback else "SQLITE_WAL",
        )

    def summarize(self, live_contract: KilnContractSpec, limit: int = 40) -> KilnAuditSummary:
        rows = self.store.fetch_frame_audits(limit=limit)
        mode = "MEMORY_FALLBACK" if self.store.in_memory_fallback else "SQLITE_WAL"
        records: list[FrameAuditRecord] = []
        synced = 0
        stale = 0
        for row in rows:
            if row["config_hash"] == live_contract.config_hash:
                synced += 1
            else:
                stale += 1
            records.append(
                FrameAuditRecord(
                    frame_uid=row["frame_uid"],
                    batch_id=row["batch_id"],
                    epoch_id=row["epoch_id"],
                    config_hash=row["config_hash"],
                    outage_tier=row["outage_tier"],
                    leak_blocked_count=row["leak_blocked_count"],
                    frame_payload=row["frame_payload"],
                    emitted_ts=row["emitted_ts"],
                    ledger_mode=mode,
                )
            )
        return KilnAuditSummary(
            live_epoch_id=live_contract.epoch_id,
            live_config_hash=live_contract.config_hash,
            in_memory_fallback=self.store.in_memory_fallback,
            fallback_diagnostic=self.store.fallback_diagnostic,
            total_frames=len(records),
            synced_frames=synced,
            stale_frames=stale,
            subsystem_watch=tuple(self.store.query_subsystem_watch()),
            frames=tuple(records),
        )

    def tier_breakdown(self, live_contract: KilnContractSpec, limit: int = 50) -> dict[str, Any]:
        summary = self.summarize(live_contract, limit=limit)
        tier_counts: dict[str, int] = {}
        leak_total = 0
        for rec in summary.frames:
            tier_counts[rec.outage_tier] = tier_counts.get(rec.outage_tier, 0) + 1
            leak_total += rec.leak_blocked_count
        return {
            "live_epoch": live_contract.epoch_id,
            "live_hash": live_contract.config_hash,
            "total_frames": summary.total_frames,
            "stale_frames": summary.stale_frames,
            "tier_counts": tier_counts,
            "total_leaks_blocked": leak_total,
        }

    def export_ledger(self, dest_path: str | Path) -> dict[str, Any]:
        return self.store.dump_atomic_ledger(dest_path)

    def reconcile_watch_sync(self, live_contract: KilnContractSpec, ts: int) -> dict[str, Any]:
        watch = self.store.query_subsystem_watch()
        rebuilt: list[str] = []
        clean: list[str] = []
        for row in watch:
            name = str(row["subsystem"])
            if row["observed_hash"] != live_contract.config_hash or row["sync_state"] != "SYNCED":
                rebuilt.append(name)
                self.store.mark_subsystem_synced(name, live_contract.config_hash, live_contract.epoch_id, ts)
            else:
                clean.append(name)
        return {
            "epoch_id": live_contract.epoch_id,
            "config_hash": live_contract.config_hash,
            "reconciled_subsystems": rebuilt,
            "already_synced": clean,
        }

    def filter_frames_by_tier(
        self,
        live_contract: KilnContractSpec,
        tier: str,
        limit: int = 40,
    ) -> tuple[FrameAuditRecord, ...]:
        summary = self.summarize(live_contract, limit=limit)
        return tuple(rec for rec in summary.frames if rec.outage_tier == tier)
