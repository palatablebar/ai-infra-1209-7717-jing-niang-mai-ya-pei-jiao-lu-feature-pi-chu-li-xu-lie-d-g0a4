import json
import tempfile
import unittest
from pathlib import Path

from malt_kiln_feats.kiln_feat_audit import KilnFeatureAudit
from malt_kiln_feats.kiln_ledger_store import KilnLedgerStore
from malt_kiln_feats.malt_contract_vault import MaltContractVault


class TestKilnFeatAudit(unittest.TestCase):
    def test_record_frame_and_sync_downstream_watch(self) -> None:
        store = KilnLedgerStore(":memory:")
        vault = MaltContractVault(store)
        audit = KilnFeatureAudit(store)
        spec = vault.current_contract()

        rec = audit.record_frame(
            batch_id="MALT-A1",
            contract=spec,
            outage_tier="TIER_1_DUAL_PROBE",
            leak_blocked_count=1,
            frame_payload={"config_hash": spec.config_hash, "dry_basis_ratio": 0.043},
            emitted_ts=1700500000,
        )
        self.assertTrue(rec.frame_uid.startswith("KFRM-"))
        summary = audit.summarize(spec)
        self.assertEqual(summary.total_frames, 1)
        self.assertEqual(summary.synced_frames, 1)
        self.assertEqual(summary.stale_frames, 0)
        self.assertTrue(all(w["sync_state"] == "SYNCED" for w in summary.subsystem_watch))

    def test_hash_mismatch_rejected_before_recording(self) -> None:
        store = KilnLedgerStore(":memory:")
        vault = MaltContractVault(store)
        audit = KilnFeatureAudit(store)
        spec = vault.current_contract()
        with self.assertRaises(ValueError):
            audit.record_frame(
                batch_id="MALT-BAD",
                contract=spec,
                outage_tier="TIER_1_DUAL_PROBE",
                leak_blocked_count=0,
                frame_payload={"config_hash": "wrong_hash_999"},
                emitted_ts=1700500000,
            )

    def test_upgrade_marks_prior_frames_as_stale(self) -> None:
        store = KilnLedgerStore(":memory:")
        vault = MaltContractVault(store)
        audit = KilnFeatureAudit(store)
        v1 = vault.current_contract()
        audit.record_frame("MALT-OLD", v1, "TIER_1_DUAL_PROBE", 0, {"config_hash": v1.config_hash}, 1700500000)

        v2 = vault.upgrade_from_payload({"expected_version": 1, "schema_version": "v2_kiln_drybasis"})
        summary = audit.summarize(v2)
        self.assertEqual(summary.stale_frames, 1)
        self.assertEqual(summary.synced_frames, 0)

    def test_tier_breakdown_and_filter(self) -> None:
        store = KilnLedgerStore(":memory:")
        vault = MaltContractVault(store)
        audit = KilnFeatureAudit(store)
        spec = vault.current_contract()
        audit.record_frame("B-1", spec, "TIER_1_DUAL_PROBE", 2, {"config_hash": spec.config_hash}, 100)
        audit.record_frame("B-2", spec, "TIER_3_VARIETY_PRIOR", 1, {"config_hash": spec.config_hash}, 200)
        bd = audit.tier_breakdown(spec)
        self.assertEqual(bd["total_leaks_blocked"], 3)
        self.assertEqual(bd["tier_counts"]["TIER_3_VARIETY_PRIOR"], 1)
        filtered = audit.filter_frames_by_tier(spec, "TIER_3_VARIETY_PRIOR")
        self.assertEqual(len(filtered), 1)
        self.assertEqual(filtered[0].batch_id, "B-2")

    def test_reconcile_watch_sync_clears_stale_markers(self) -> None:
        store = KilnLedgerStore(":memory:")
        vault = MaltContractVault(store)
        audit = KilnFeatureAudit(store)
        v2 = vault.upgrade_from_payload({"expected_version": 1, "schema_version": "v2_kiln_drybasis"})
        res = audit.reconcile_watch_sync(v2, ts=1700501000)
        self.assertEqual(len(res["reconciled_subsystems"]), 3)
        self.assertTrue(all(w["sync_state"] == "SYNCED" for w in store.query_subsystem_watch()))

    def test_blocker_file_parent_triggers_memory_fallback_and_safe_dump(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            blocker = Path(tmpdir) / "blocker_file"
            blocker.write_text("file-blocker", encoding="utf-8")
            store = KilnLedgerStore(blocker / "kiln.sqlite")
            vault = MaltContractVault(store)
            audit = KilnFeatureAudit(store)
            spec = vault.current_contract()

            self.assertTrue(store.in_memory_fallback)
            rec = audit.record_frame("B-FB", spec, "TIER_2_EMA_CARRY", 0, {"config_hash": spec.config_hash}, 500)
            self.assertEqual(rec.ledger_mode, "MEMORY_FALLBACK")

            bad_dump = audit.export_ledger(blocker / "ledger.json")
            self.assertEqual(bad_dump["dump_status"], "LEDGER_MEMORY_FALLBACK")

            good_path = Path(tmpdir) / "ledger_ok.json"
            good_dump = audit.export_ledger(good_path)
            self.assertEqual(good_dump["dump_status"], "OK_WRITTEN")
            loaded = json.loads(good_path.read_text(encoding="utf-8"))
            self.assertEqual(loaded["live_contract"]["epoch_id"], 1)
