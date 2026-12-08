"""Contracts for malt kiln feature schema versioning and invalidation broadcast."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

CONTRACT_BOUND_SUBSYSTEMS: tuple[str, ...] = (
    "moisture_schema_bridge",
    "damper_outage_mux",
    "kiln_feat_audit",
)


@dataclass(frozen=True)
class KilnContractSpec:
    epoch_id: int
    schema_version: str
    config_hash: str
    moisture_bin_edges: tuple[float, ...]
    kelvin_bin_edges: tuple[float, ...]
    ema_half_life_sec: int
    max_probe_staleness_sec: int
    confidence_temperature: float
    ood_residual_limit: float
    welford_eps: float
    variety_priors: dict[str, dict[str, float]]
    recorded_ts: int
    note: str

    def as_dict(self) -> dict[str, Any]:
        return {
            "epoch_id": self.epoch_id,
            "schema_version": self.schema_version,
            "config_hash": self.config_hash,
            "moisture_bin_edges": list(self.moisture_bin_edges),
            "kelvin_bin_edges": list(self.kelvin_bin_edges),
            "ema_half_life_sec": self.ema_half_life_sec,
            "max_probe_staleness_sec": self.max_probe_staleness_sec,
            "confidence_temperature": self.confidence_temperature,
            "ood_residual_limit": self.ood_residual_limit,
            "welford_eps": self.welford_eps,
            "variety_priors": {k: dict(v) for k, v in self.variety_priors.items()},
            "recorded_ts": self.recorded_ts,
            "note": self.note,
        }


@dataclass(frozen=True)
class ContractUpgradeRequest:
    expected_version: int
    schema_version: str
    moisture_bin_edges: tuple[float, ...]
    kelvin_bin_edges: tuple[float, ...]
    ema_half_life_sec: int
    max_probe_staleness_sec: int
    confidence_temperature: float
    ood_residual_limit: float
    welford_eps: float
    variety_priors: dict[str, dict[str, float]]
    note: str = "CONTRACT_UPGRADE"
    recorded_ts: int = 1700500500
