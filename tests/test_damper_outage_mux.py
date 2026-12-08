import unittest

from malt_kiln_feats.damper_outage_mux import (
    DamperOutageMux,
    OutageTier,
    StaleMuxContractError,
)
from malt_kiln_feats.kiln_ledger_store import KilnLedgerStore
from malt_kiln_feats.malt_contract_vault import MaltContractVault


class TestDamperOutageMux(unittest.TestCase):
    def setUp(self) -> None:
        self.store = KilnLedgerStore(":memory:")
        self.vault = MaltContractVault(self.store)
        self.contract = self.vault.current_contract()
        self.mux = DamperOutageMux()

    def test_tier1_dual_probe_fusion(self) -> None:
        out = self.mux.multiplex(
            {
                "batch_id": "M-1",
                "malt_variety": "Pilsner",
                "probe_a_ok": True,
                "probe_b_ok": True,
                "probe_a_kelvin": 351.0,
                "probe_b_kelvin": 352.0,
                "damper_open_pct": 62.0,
            },
            contract=self.contract,
        )
        self.assertEqual(out.tier_used, OutageTier.TIER_1_DUAL_PROBE.value)
        self.assertAlmostEqual(out.fused_kelvin, 0.55 * 351.0 + 0.45 * 352.0, places=4)
        self.assertFalse(out.ood_rejected)

    def test_tier2_ema_carry_within_staleness_horizon(self) -> None:
        out = self.mux.multiplex(
            {
                "batch_id": "M-2",
                "malt_variety": "Pilsner",
                "probe_a_ok": False,
                "probe_b_ok": False,
                "last_valid_epoch": 1000,
                "current_epoch": 1300,
                "ema_kelvin": 354.0,
                "ema_damper_pct": 65.0,
            },
            contract=self.contract,
        )
        self.assertEqual(out.tier_used, OutageTier.TIER_2_EMA_CARRY.value)
        self.assertGreater(out.fused_kelvin, 351.15)

    def test_tier3_variety_prior_when_staleness_exceeded(self) -> None:
        out = self.mux.multiplex(
            {
                "batch_id": "M-3",
                "malt_variety": "Munich",
                "probe_a_ok": False,
                "probe_b_ok": False,
                "last_valid_epoch": 1000,
                "current_epoch": 5000,
            },
            contract=self.contract,
        )
        self.assertEqual(out.tier_used, OutageTier.TIER_3_VARIETY_PRIOR.value)
        self.assertAlmostEqual(out.fused_kelvin, 371.15, places=2)

    def test_ood_excursion_triggers_explicit_rejection(self) -> None:
        out = self.mux.multiplex(
            {
                "batch_id": "M-OOD",
                "malt_variety": "Pilsner",
                "probe_a_ok": True,
                "probe_b_ok": True,
                "probe_a_kelvin": 610.0,
                "probe_b_kelvin": 615.0,
                "damper_open_pct": 98.0,
            },
            contract=self.contract,
        )
        self.assertTrue(out.ood_rejected)
        self.assertEqual(out.reason_code, "OOD_SENSOR_EXCURSION")
        self.assertLessEqual(out.calibrated_confidence, 0.15)

    def test_temperature_scaling_reduces_calibration_ece(self) -> None:
        metrics = self.mux.evaluate_ece_improvement(
            raw_logits=[2.8, 2.4, 2.1, -2.5, 1.9, -2.1],
            outcomes=[1, 0, 1, 0, 0, 1],
            temperature=2.2,
            n_bins=5,
        )
        self.assertGreater(metrics["reduction"], 0.0)
        self.assertLess(metrics["ece_calibrated"], metrics["ece_raw"])

    def test_stale_contract_hash_rejected_under_strict_mode(self) -> None:
        stale_mux = DamperOutageMux(cached_hash="old_hash_000")
        with self.assertRaises(StaleMuxContractError) as ctx:
            stale_mux.multiplex({"batch_id": "M-S", "probe_a_ok": True}, self.contract, strict_cache=True)
        self.assertEqual(ctx.exception.code, "CONTRACT_HASH_MISMATCH")
