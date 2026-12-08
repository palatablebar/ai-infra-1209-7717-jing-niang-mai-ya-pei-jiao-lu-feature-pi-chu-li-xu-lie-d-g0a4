"""Contract upgrade validator, monotonic version lock, and downstream invalidator."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Sequence

from ..kiln_ledger_store import (
    ContractEpochNotFound,
    ContractLedgerRow,
    KilnLedgerStore,
)
from .contracts import (
    CONTRACT_BOUND_SUBSYSTEMS,
    ContractUpgradeRequest,
    KilnContractSpec,
)


def _validate_sorted_edges(edges: Sequence[float], label: str) -> tuple[float, ...]:
    vals = [float(x) for x in edges]
    if len(vals) < 2:
        raise ValueError(f"INVALID_BIN_EDGES:{label} requires >= 2 thresholds")
    for idx in range(1, len(vals)):
        if vals[idx] <= vals[idx - 1]:
            raise ValueError(f"NON_MONOTONIC_BIN_EDGES:{label} at index {idx}")
    return tuple(vals)


def _sanitize_contract_dict(raw: dict[str, Any]) -> tuple[str, dict[str, Any]]:
    schema_tag = str(raw.get("schema_version", "v1_kiln_legacy")).strip()
    if schema_tag not in {"v1_kiln_legacy", "v2_kiln_drybasis"}:
        raise ValueError(f"UNSUPPORTED_SCHEMA_VERSION:{schema_tag}")
    m_edges = _validate_sorted_edges(raw.get("moisture_bin_edges", [0.035, 0.048, 0.065, 0.095]), "moisture")
    k_edges = _validate_sorted_edges(raw.get("kelvin_bin_edges", [323.15, 343.15, 358.15, 378.15]), "kelvin")
    temp = float(raw.get("confidence_temperature", 1.35))
    if temp <= 0.0:
        raise ValueError("INVALID_CONFIDENCE_TEMPERATURE")
    half_life = max(10, int(raw.get("ema_half_life_sec", 300)))
    staleness = max(10, int(raw.get("max_probe_staleness_sec", 900)))
    ood_limit = max(0.5, float(raw.get("ood_residual_limit", 4.2)))
    eps = float(raw.get("welford_eps", 1e-8))
    if eps <= 0.0:
        raise ValueError("INVALID_WELFORD_EPS")

    priors_in = raw.get("variety_priors") or {
        "Pilsner": {"dry_basis_ratio": 0.042, "plenum_kelvin": 351.15, "bed_dp_pa": 680.0},
        "Munich": {"dry_basis_ratio": 0.038, "plenum_kelvin": 371.15, "bed_dp_pa": 720.0},
    }
    priors = {
        str(k): {
            "dry_basis_ratio": float(v["dry_basis_ratio"]),
            "plenum_kelvin": float(v["plenum_kelvin"]),
            "bed_dp_pa": float(v["bed_dp_pa"]),
        }
        for k, v in sorted(priors_in.items())
    }
    spec_dict = {
        "moisture_bin_edges": list(m_edges),
        "kelvin_bin_edges": list(k_edges),
        "ema_half_life_sec": half_life,
        "max_probe_staleness_sec": staleness,
        "confidence_temperature": temp,
        "ood_residual_limit": ood_limit,
        "welford_eps": eps,
        "variety_priors": priors,
    }
    return schema_tag, spec_dict


def _row_to_spec(row: ContractLedgerRow) -> KilnContractSpec:
    data = json.loads(row.spec_json)
    return KilnContractSpec(
        epoch_id=row.epoch_id,
        schema_version=row.schema_tag,
        config_hash=row.config_hash,
        moisture_bin_edges=tuple(float(x) for x in data["moisture_bin_edges"]),
        kelvin_bin_edges=tuple(float(x) for x in data["kelvin_bin_edges"]),
        ema_half_life_sec=int(data["ema_half_life_sec"]),
        max_probe_staleness_sec=int(data["max_probe_staleness_sec"]),
        confidence_temperature=float(data["confidence_temperature"]),
        ood_residual_limit=float(data["ood_residual_limit"]),
        welford_eps=float(data["welford_eps"]),
        variety_priors=data["variety_priors"],
        recorded_ts=row.recorded_ts,
        note=row.note,
    )


class MaltContractVault:
    """SQLite-persisted contract vault enforcing monotonic epochs and hash invalidation."""

    def __init__(self, store: KilnLedgerStore, policy_file: str | Path | None = None) -> None:
        self.store = store
        self.policy_file = Path(policy_file) if policy_file else None
        self._init_contract()

    def _init_contract(self) -> None:
        if self.store.read_live_contract() is not None:
            return
        if self.policy_file and self.policy_file.is_file():
            raw = json.loads(self.policy_file.read_text(encoding="utf-8"))
        else:
            raw = {}
        tag, spec = _sanitize_contract_dict(raw)
        row = self.store.ensure_genesis_contract(tag, spec, ts=1700490000)
        for sub in CONTRACT_BOUND_SUBSYSTEMS:
            self.store.mark_subsystem_synced(sub, row.config_hash, row.epoch_id, row.recorded_ts)

    def current_contract(self) -> KilnContractSpec:
        row = self.store.read_live_contract()
        if row is None:
            self._init_contract()
            row = self.store.read_live_contract()
        assert row is not None
        return _row_to_spec(row)

    def upgrade(self, req: ContractUpgradeRequest) -> KilnContractSpec:
        tag, spec = _sanitize_contract_dict(
            {
                "schema_version": req.schema_version,
                "moisture_bin_edges": list(req.moisture_bin_edges),
                "kelvin_bin_edges": list(req.kelvin_bin_edges),
                "ema_half_life_sec": req.ema_half_life_sec,
                "max_probe_staleness_sec": req.max_probe_staleness_sec,
                "confidence_temperature": req.confidence_temperature,
                "ood_residual_limit": req.ood_residual_limit,
                "welford_eps": req.welford_eps,
                "variety_priors": req.variety_priors,
            }
        )
        row = self.store.advance_contract_epoch(
            expected_epoch=req.expected_version,
            schema_tag=tag,
            spec=spec,
            ts=req.recorded_ts,
            note=req.note,
            invalidated_subsystems=CONTRACT_BOUND_SUBSYSTEMS,
        )
        self.store.record_cutover_event(
            event_type="UPGRADE",
            from_epoch=req.expected_version,
            to_epoch=row.epoch_id,
            config_hash=row.config_hash,
            recorded_ts=req.recorded_ts,
            note=req.note,
        )
        return _row_to_spec(row)

    def contract_at_epoch(self, epoch_id: int) -> KilnContractSpec:
        """Rehydrate the immutable spec snapshot actually used by a cohort pin."""
        row = self.store.read_contract_epoch_row(int(epoch_id))
        if row is None:
            raise ContractEpochNotFound(int(epoch_id))
        return _row_to_spec(row)

    def rollback_to_epoch(
        self,
        target_epoch: int,
        ts: int = 1700500600,
        note: str = "CONTRACT_ROLLBACK",
    ) -> KilnContractSpec:
        """Re-activate a prior epoch as live without touching emitted frames or pins."""
        before = self.store.read_live_contract()
        from_epoch = before.epoch_id if before is not None else None
        row = self.store.rollback_live_contract(
            target_epoch=int(target_epoch),
            ts=ts,
            note=note,
            invalidated_subsystems=CONTRACT_BOUND_SUBSYSTEMS,
        )
        self.store.record_cutover_event(
            event_type="ROLLBACK",
            from_epoch=from_epoch,
            to_epoch=row.epoch_id,
            config_hash=row.config_hash,
            recorded_ts=ts,
            note=note,
        )
        return _row_to_spec(row)

    def upgrade_from_payload(self, payload: dict[str, Any], ts: int = 1700500500) -> KilnContractSpec:
        cur = self.current_contract()
        req = ContractUpgradeRequest(
            expected_version=int(payload.get("expected_version", cur.epoch_id)),
            schema_version=str(payload.get("schema_version", cur.schema_version)),
            moisture_bin_edges=tuple(payload.get("moisture_bin_edges", cur.moisture_bin_edges)),
            kelvin_bin_edges=tuple(payload.get("kelvin_bin_edges", cur.kelvin_bin_edges)),
            ema_half_life_sec=int(payload.get("ema_half_life_sec", cur.ema_half_life_sec)),
            max_probe_staleness_sec=int(payload.get("max_probe_staleness_sec", cur.max_probe_staleness_sec)),
            confidence_temperature=float(payload.get("confidence_temperature", cur.confidence_temperature)),
            ood_residual_limit=float(payload.get("ood_residual_limit", cur.ood_residual_limit)),
            welford_eps=float(payload.get("welford_eps", cur.welford_eps)),
            variety_priors=payload.get("variety_priors", cur.variety_priors),
            note=str(payload.get("note", "SCHEMA_EVOLUTION")),
            recorded_ts=ts,
        )
        return self.upgrade(req)

    def watch_states(self) -> list[dict[str, Any]]:
        return self.store.query_subsystem_watch()
