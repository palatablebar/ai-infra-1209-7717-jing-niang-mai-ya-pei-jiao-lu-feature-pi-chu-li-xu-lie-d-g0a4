"""End-to-end orchestration for malt kiln feature compatibility and damper outage fallback."""

from __future__ import annotations

import json
from dataclasses import asdict
from pathlib import Path
from typing import Any, Mapping, Sequence

from .damper_outage_mux import DamperOutageMux
from .kiln_feat_audit import KilnFeatureAudit
from .kiln_ledger_store import KilnLedgerStore
from .kilnbed_welford_stat import KilnBedWelfordAnalyzer
from .malt_contract_vault import MaltContractVault
from .malt_drift_probe import MaltDriftProbe
from .malt_stream_guard import MaltStreamGuard
from .moisture_schema_bridge import MoistureSchemaBridge
from .roast_batch_packer import RoastBatchPacker


class MaltKilnFeaturePipeline:
    """Coordinates temporal guarding, schema bridging, outage mux, packing, and audit."""

    def __init__(
        self,
        db_location: str | Path | None = None,
        policy_file: str | Path | None = None,
    ) -> None:
        self.store = KilnLedgerStore(db_location)
        self.vault = MaltContractVault(self.store, policy_file=policy_file)
        live = self.vault.current_contract()
        self.stream_guard = MaltStreamGuard()
        self.bridge = MoistureSchemaBridge()
        self.bed_stat = KilnBedWelfordAnalyzer(eps=live.welford_eps)
        self.mux = DamperOutageMux()
        self.packer = RoastBatchPacker(eps=live.welford_eps)
        self.audit = KilnFeatureAudit(self.store)
        self.drift_probe = MaltDriftProbe()

    def build_feature_frame(
        self,
        live_telemetry: Mapping[str, Any],
        history_records: Sequence[dict[str, Any]] = (),
        as_of_epoch: int | None = None,
        malt_variety: str | None = None,
        strict_cache: bool = False,
    ) -> dict[str, Any]:
        contract = self.vault.current_contract()
        cutoff = int(live_telemetry.get("current_epoch", 1700500000)) if as_of_epoch is None else as_of_epoch
        split = self.stream_guard.guard_stream(history_records, as_of_epoch=cutoff)

        merged_tel = dict(live_telemetry)
        if malt_variety and "malt_variety" not in merged_tel:
            merged_tel["malt_variety"] = malt_variety
        bridged = self.bridge.bridge_record(merged_tel, contract=contract, strict_cache=strict_cache)
        muxed = self.mux.multiplex(merged_tel, contract=contract, strict_cache=strict_cache)
        packed = self.packer.pack_single(merged_tel)

        frame_payload = {
            "batch_id": bridged.batch_id,
            "epoch_id": contract.epoch_id,
            "schema_version": contract.schema_version,
            "config_hash": contract.config_hash,
            "dry_basis_ratio": round(bridged.dry_basis_ratio, 6),
            "plenum_kelvin": round(bridged.plenum_kelvin, 3),
            "airflow_cfm": round(bridged.airflow_cfm, 2),
            "moisture_bin": bridged.moisture_bin,
            "kelvin_bin": bridged.kelvin_bin,
            "outage_tier": muxed.tier_used,
            "fused_kelvin": round(muxed.fused_kelvin, 3),
            "fused_damper_pct": round(muxed.fused_damper_pct, 2),
            "calibrated_confidence": round(muxed.calibrated_confidence, 6),
            "ood_rejected": muxed.ood_rejected,
            "mux_reason": muxed.reason_code,
            "bed_channel_means": [round(x, 6) for x in packed.channel_means],
            "bed_pooled_z": [round(x, 6) for x in packed.pooled_mean_z],
            "admitted_history_count": split.fitted_stats.accepted_count,
            "blocked_future_count": split.fitted_stats.blocked_future_count,
            "blocked_future_reasons": list(split.blocked_reason_codes),
        }

        audit_rec = self.audit.record_frame(
            batch_id=bridged.batch_id,
            contract=contract,
            outage_tier=muxed.tier_used,
            leak_blocked_count=split.fitted_stats.blocked_future_count,
            frame_payload=frame_payload,
            emitted_ts=cutoff,
        )
        frame_payload["frame_uid"] = audit_rec.frame_uid
        frame_payload["ledger_mode"] = audit_rec.ledger_mode
        return frame_payload

    def upgrade_contract(self, payload: Mapping[str, Any], ts: int = 1700500500) -> dict[str, Any]:
        spec = self.vault.upgrade_from_payload(dict(payload), ts=ts)
        return {
            "contract": spec.as_dict(),
            "downstream_watch": self.vault.watch_states(),
        }

    def execute_sample(self, sample_file: str | Path) -> dict[str, Any]:
        data = json.loads(Path(sample_file).read_text(encoding="utf-8"))
        if "live_telemetry" in data:
            return self.build_feature_frame(
                live_telemetry=data["live_telemetry"],
                history_records=data.get("history_records", []),
                as_of_epoch=data.get("as_of_epoch"),
                malt_variety=data.get("malt_variety"),
            )
        if "contract_upgrade" in data:
            up = self.upgrade_contract(data["contract_upgrade"])
            sample_out = self.build_feature_frame(data["damper_outage_sample"])
            return {"upgrade": up, "post_upgrade_frame": sample_out}
        if "cycles" in data:
            graph_check: dict[str, Any]
            try:
                order = self.bridge.validate_derivations(data.get("feature_graph", {}))
                graph_check = {"status": "ACYCLIC", "order": list(order)}
            except Exception as exc:
                graph_check = {"status": "CYCLE_REJECTED", "detail": str(exc)}
            packed = self.packer.pack_batch(data["cycles"])
            frames = [self.build_feature_frame(c) for c in data["cycles"]]
            return {
                "graph_check": graph_check,
                "packed_batch_size": packed.batch_size,
                "max_cycle_len": packed.max_cycle_len,
                "frames": frames,
            }
        raise ValueError(f"UNKNOWN_SAMPLE_FORMAT: {sample_file}")
