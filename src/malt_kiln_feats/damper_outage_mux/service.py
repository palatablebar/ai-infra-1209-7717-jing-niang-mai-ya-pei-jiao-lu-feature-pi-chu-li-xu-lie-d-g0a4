"""Three-tier damper fallback multiplexer with temperature-calibrated confidence and OOD guard."""

from __future__ import annotations

import math
from typing import Any, Mapping, Sequence

from ..malt_contract_vault.contracts import KilnContractSpec
from .contracts import DamperMuxOutput, OutageTier, StaleMuxContractError


def _stable_sigmoid(logit: float) -> float:
    if logit >= 0.0:
        z = math.exp(-logit)
        return 1.0 / (1.0 + z)
    z = math.exp(logit)
    return z / (1.0 + z)


def calibrate_health_probability(raw_logit: float, temperature: float) -> float:
    if temperature <= 0.0:
        raise ValueError("INVALID_TEMPERATURE: must be > 0")
    return _stable_sigmoid(raw_logit / temperature)


class DamperOutageMux:
    """Selects probe fusion, bounded EMA carry, or variety historical prior under outages."""

    def __init__(self, cached_hash: str = "") -> None:
        self._cached_hash = cached_hash
        self._hydrated = False
        self.invalidation_count = 0

    def sync_contract(self, contract: KilnContractSpec, strict: bool = False) -> bool:
        if self._cached_hash and self._cached_hash != contract.config_hash:
            if strict:
                raise StaleMuxContractError(self._cached_hash, contract.config_hash)
            self._cached_hash = contract.config_hash
            self._hydrated = True
            self.invalidation_count += 1
            return True
        if not self._cached_hash or not self._hydrated:
            self._cached_hash = contract.config_hash
            self._hydrated = True
            return False
        return False

    def multiplex(
        self,
        telemetry: Mapping[str, Any],
        contract: KilnContractSpec,
        strict_cache: bool = False,
    ) -> DamperMuxOutput:
        rebuilt = self.sync_contract(contract, strict=strict_cache)
        batch_id = str(telemetry.get("batch_id", "UNKNOWN"))
        variety = str(telemetry.get("malt_variety", "Pilsner"))
        prior = contract.variety_priors.get(
            variety,
            {"dry_basis_ratio": 0.042, "plenum_kelvin": 355.15, "bed_dp_pa": 690.0},
        )
        prior_kelvin = float(prior["plenum_kelvin"])

        probe_a_ok = bool(telemetry.get("probe_a_ok", False))
        probe_b_ok = bool(telemetry.get("probe_b_ok", False))
        probe_a_k = float(telemetry.get("probe_a_kelvin", prior_kelvin))
        probe_b_k = float(telemetry.get("probe_b_kelvin", prior_kelvin))
        damper_pct = float(telemetry.get("damper_open_pct", 55.0))
        last_valid = int(telemetry.get("last_valid_epoch", 0))
        now_epoch = int(telemetry.get("current_epoch", last_valid))
        staleness = max(0, now_epoch - last_valid)

        if probe_a_ok and probe_b_ok:
            tier = OutageTier.TIER_1_DUAL_PROBE.value
            fused_k = 0.55 * probe_a_k + 0.45 * probe_b_k
            fused_damper = damper_pct
            raw_logit = 2.6 - abs(probe_a_k - probe_b_k) * 0.25
        elif (probe_a_ok or probe_b_ok or staleness <= contract.max_probe_staleness_sec):
            tier = OutageTier.TIER_2_EMA_CARRY.value
            decay = math.exp(-math.log(2.0) * staleness / max(1, contract.ema_half_life_sec))
            ema_k = float(telemetry.get("ema_kelvin", prior_kelvin))
            live_k = probe_a_k if probe_a_ok else (probe_b_k if probe_b_ok else ema_k)
            fused_k = decay * live_k + (1.0 - decay) * prior_kelvin
            ema_d = float(telemetry.get("ema_damper_pct", 55.0))
            fused_damper = decay * ema_d + (1.0 - decay) * 55.0
            raw_logit = 1.4 * decay
        else:
            tier = OutageTier.TIER_3_VARIETY_PRIOR.value
            fused_k = prior_kelvin
            fused_damper = 55.0
            raw_logit = 0.35

        # OOD excursion residual normalized against physical kiln sigma (15 K, 20% damper)
        z_k = (fused_k - prior_kelvin) / 15.0
        z_d = (fused_damper - 55.0) / 25.0
        residual = math.sqrt(z_k * z_k + z_d * z_d)
        ood_rejected = residual > contract.ood_residual_limit

        raw_conf = calibrate_health_probability(raw_logit, temperature=0.5)
        cal_conf = calibrate_health_probability(raw_logit, temperature=contract.confidence_temperature)
        if ood_rejected:
            cal_conf = min(cal_conf, 0.15)
            reason = "OOD_SENSOR_EXCURSION"
        else:
            reason = f"FALLBACK_{tier}"

        return DamperMuxOutput(
            batch_id=batch_id,
            malt_variety=variety,
            config_hash=contract.config_hash,
            tier_used=tier,
            fused_kelvin=fused_k,
            fused_damper_pct=fused_damper,
            raw_confidence=raw_conf,
            calibrated_confidence=cal_conf,
            ood_residual=residual,
            ood_rejected=ood_rejected,
            reason_code=reason,
            rebuilt_cache=rebuilt,
        )

    def evaluate_ece_improvement(
        self,
        raw_logits: Sequence[float],
        outcomes: Sequence[int],
        temperature: float,
        n_bins: int = 8,
    ) -> dict[str, float]:
        if len(raw_logits) != len(outcomes) or not raw_logits:
            return {"ece_raw": 0.0, "ece_calibrated": 0.0, "reduction": 0.0}
        raw_probs = [calibrate_health_probability(x, temperature=0.45) for x in raw_logits]
        cal_probs = [calibrate_health_probability(x, temperature=temperature) for x in raw_logits]

        def _ece(probs: Sequence[float]) -> float:
            total = len(probs)
            err = 0.0
            for b in range(n_bins):
                lo = b / n_bins
                hi = (b + 1) / n_bins
                bucket = [
                    i
                    for i, p in enumerate(probs)
                    if (lo <= p < hi) or (b == n_bins - 1 and abs(p - 1.0) <= 1e-12)
                ]
                if not bucket:
                    continue
                conf = sum(probs[i] for i in bucket) / len(bucket)
                acc = sum(1.0 if int(outcomes[i]) > 0 else 0.0 for i in bucket) / len(bucket)
                err += (len(bucket) / total) * abs(acc - conf)
            return err

        e_raw = _ece(raw_probs)
        e_cal = _ece(cal_probs)
        return {"ece_raw": e_raw, "ece_calibrated": e_cal, "reduction": e_raw - e_cal}
