import tempfile
import unittest
from pathlib import Path

from malt_kiln_feats.kiln_ledger_store import ContractEpochConflict, KilnLedgerStore
from malt_kiln_feats.malt_contract_vault import CONTRACT_BOUND_SUBSYSTEMS, MaltContractVault


class TestMaltContractVault(unittest.TestCase):
    def test_genesis_contract_initializes_epoch_one(self) -> None:
        store = KilnLedgerStore(":memory:")
        vault = MaltContractVault(store)
        spec = vault.current_contract()
        self.assertEqual(spec.epoch_id, 1)
        self.assertEqual(len(spec.config_hash), 20)
        watch = vault.watch_states()
        self.assertEqual({w["subsystem"] for w in watch}, set(CONTRACT_BOUND_SUBSYSTEMS))
        self.assertTrue(all(w["sync_state"] == "SYNCED" for w in watch))

    def test_stale_contract_commit_rejected_and_hash_propagates(self) -> None:
        store = KilnLedgerStore(":memory:")
        vault = MaltContractVault(store)
        v1 = vault.current_contract()
        v2 = vault.upgrade_from_payload(
            {
                "expected_version": 1,
                "schema_version": "v2_kiln_drybasis",
                "confidence_temperature": 1.75,
                "note": "UPGRADE_DRYBASIS",
            }
        )
        self.assertEqual(v2.epoch_id, 2)
        self.assertNotEqual(v1.config_hash, v2.config_hash)
        watch = vault.watch_states()
        self.assertTrue(all(w["observed_hash"] == v2.config_hash for w in watch))
        self.assertTrue(all(w["sync_state"] == "STALE_REBUILD_REQUIRED" for w in watch))

        with self.assertRaises(ContractEpochConflict) as ctx:
            vault.upgrade_from_payload({"expected_version": 1, "confidence_temperature": 1.2})
        self.assertEqual(ctx.exception.code, "STALE_CONTRACT_VERSION")
        self.assertEqual(vault.current_contract().epoch_id, 2)

    def test_non_monotonic_bin_edges_rejected(self) -> None:
        store = KilnLedgerStore(":memory:")
        vault = MaltContractVault(store)
        with self.assertRaises(ValueError):
            vault.upgrade_from_payload({"expected_version": 1, "moisture_bin_edges": [0.05, 0.04, 0.08]})

    def test_unsupported_schema_version_rejected(self) -> None:
        store = KilnLedgerStore(":memory:")
        vault = MaltContractVault(store)
        with self.assertRaises(ValueError):
            vault.upgrade_from_payload({"expected_version": 1, "schema_version": "v99_unknown"})

    def test_invalid_temperature_rejected(self) -> None:
        store = KilnLedgerStore(":memory:")
        vault = MaltContractVault(store)
        with self.assertRaises(ValueError):
            vault.upgrade_from_payload({"expected_version": 1, "confidence_temperature": -1.0})

    def test_wal_persistence_across_reopen(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db = Path(tmpdir) / "kiln_vault.sqlite"
            v1_vault = MaltContractVault(KilnLedgerStore(db))
            v2 = v1_vault.upgrade_from_payload(
                {"expected_version": 1, "schema_version": "v2_kiln_drybasis", "max_probe_staleness_sec": 450}
            )
            reopened = MaltContractVault(KilnLedgerStore(db))
            loaded = reopened.current_contract()
            self.assertEqual(loaded.epoch_id, 2)
            self.assertEqual(loaded.config_hash, v2.config_hash)
            self.assertEqual(loaded.max_probe_staleness_sec, 450)
