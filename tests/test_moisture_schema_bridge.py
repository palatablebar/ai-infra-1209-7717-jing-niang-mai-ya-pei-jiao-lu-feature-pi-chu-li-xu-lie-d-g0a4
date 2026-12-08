import unittest

from malt_kiln_feats.kiln_ledger_store import KilnLedgerStore
from malt_kiln_feats.malt_contract_vault import MaltContractVault
from malt_kiln_feats.moisture_schema_bridge import (
    FeatureGraphCycleError,
    MoistureSchemaBridge,
    StaleSchemaContractError,
    detect_feature_dependency_cycle,
)


class TestMoistureSchemaBridge(unittest.TestCase):
    def setUp(self) -> None:
        self.store = KilnLedgerStore(":memory:")
        self.vault = MaltContractVault(self.store)
        self.contract = self.vault.current_contract()
        self.bridge = MoistureSchemaBridge()

    def test_legacy_v1_converts_to_dry_basis_and_kelvin(self) -> None:
        vec = self.bridge.bridge_record(
            {"batch_id": "B-V1", "schema_tag": "v1_kiln_legacy", "air_moisture_pct": 5.0, "plenum_temp_c": 80.0, "fan_rpm": 800.0},
            contract=self.contract,
        )
        self.assertAlmostEqual(vec.dry_basis_ratio, 0.05 / 0.95, places=6)
        self.assertAlmostEqual(vec.plenum_kelvin, 353.15, places=3)
        self.assertAlmostEqual(vec.airflow_cfm, 800.0 * 2.85, places=2)

    def test_cyclic_feature_graph_rejected_with_path(self) -> None:
        cyclic_graph = {
            "dry_basis_ratio": ["air_moisture_pct"],
            "kiln_load": ["plenum_kelvin", "airflow_cfm"],
            "airflow_cfm": ["kiln_load"],
        }
        cycle = detect_feature_dependency_cycle(cyclic_graph)
        self.assertIsNotNone(cycle)
        assert cycle is not None
        self.assertEqual(cycle[0], cycle[-1])
        with self.assertRaises(FeatureGraphCycleError) as ctx:
            self.bridge.validate_derivations(cyclic_graph)
        self.assertEqual(ctx.exception.code, "FEATURE_GRAPH_CYCLE")
        self.assertIn("airflow_cfm", ctx.exception.cycle_path)

    def test_self_reference_cycle_detected(self) -> None:
        with self.assertRaises(FeatureGraphCycleError):
            self.bridge.validate_derivations({"moisture_norm": ["moisture_norm"]})

    def test_acyclic_graph_returns_valid_topological_order(self) -> None:
        dag = {
            "dry_basis_ratio": ["air_moisture_pct"],
            "thermal_index": ["dry_basis_ratio", "plenum_kelvin"],
        }
        order = self.bridge.validate_derivations(dag)
        self.assertLess(order.index("air_moisture_pct"), order.index("dry_basis_ratio"))
        self.assertLess(order.index("dry_basis_ratio"), order.index("thermal_index"))

    def test_stale_contract_hash_raises_when_strict_enabled(self) -> None:
        stale_bridge = MoistureSchemaBridge(cached_hash="obsolete_hash_1234")
        with self.assertRaises(StaleSchemaContractError) as ctx:
            stale_bridge.bridge_record({"batch_id": "B-STALE", "air_moisture_pct": 4.2}, self.contract, strict_cache=True)
        self.assertEqual(ctx.exception.code, "CONTRACT_HASH_MISMATCH")

    def test_contract_upgrade_rebuilds_bin_boundaries(self) -> None:
        rec = {"batch_id": "B-BIN", "dry_basis_ratio": 0.044, "plenum_kelvin": 351.15}
        v1_out = self.bridge.bridge_record(rec, self.contract)
        v2 = self.vault.upgrade_from_payload(
            {
                "expected_version": 1,
                "schema_version": "v2_kiln_drybasis",
                "moisture_bin_edges": [0.02, 0.03, 0.04, 0.05],
            }
        )
        v2_out = self.bridge.bridge_record(rec, v2)
        self.assertTrue(v2_out.rebuilt_from_invalidation)
        self.assertNotEqual(v1_out.moisture_bin, v2_out.moisture_bin)
        self.assertAlmostEqual(self.bridge.drybasis_to_wet_pct(0.05 / 0.95), 5.0, places=6)
