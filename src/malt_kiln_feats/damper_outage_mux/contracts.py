"""Contracts for three-tier damper fallback routing and calibrated confidence output."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum


class OutageTier(str, Enum):
    TIER_1_DUAL_PROBE = "TIER_1_DUAL_PROBE"
    TIER_2_EMA_CARRY = "TIER_2_EMA_CARRY"
    TIER_3_VARIETY_PRIOR = "TIER_3_VARIETY_PRIOR"


class StaleMuxContractError(RuntimeError):
    """Raised when damper mux holds an obsolete contract config_hash."""

    def __init__(self, cached_hash: str, live_hash: str) -> None:
        self.code = "CONTRACT_HASH_MISMATCH"
        self.cached_hash = cached_hash
        self.live_hash = live_hash
        super().__init__(
            f"CONTRACT_HASH_MISMATCH: damper_outage_mux={cached_hash}, live={live_hash}"
        )


@dataclass(frozen=True)
class DamperMuxOutput:
    batch_id: str
    malt_variety: str
    config_hash: str
    tier_used: str
    fused_kelvin: float
    fused_damper_pct: float
    raw_confidence: float
    calibrated_confidence: float
    ood_residual: float
    ood_rejected: bool
    reason_code: str
    rebuilt_cache: bool
