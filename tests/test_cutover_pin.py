"""Tests for same-furnace contract cutover pinning, common features, and immutable frames.

Covers the task invariants:
* equal physical reports (v1 wet / v2 dry, before/after cut) share version-neutral
  common features and a canonical signature;
* one furnace cohort stays bound to the version pinned at its first message, so equal
  values inside the old furnace batch keep one grading caliber across upgrade/rollback;
* a new cohort opened after cut immediately uses the new version grading;
* every frame's moisture feature path and damper fallback path use the SAME snapshot;
* emitted frames are append-only and never rewritten by upgrade/rollback/reopen;
* concurrent upgrade/rollback cannot split a cohort or mismatch subsystem hashes;
* 1000-message single-core batch meets P95 <= 1s and extra peak memory <= 64MiB.
"""

from __future__ import annotations

import contextlib
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import tracemalloc
import unittest
from pathlib import Path

from malt_kiln_feats.cli import main as cli_main
from malt_kiln_feats.cutover_pin import (
    CohortPinImmutableError,
    CutoverCoordinator,
    canonicalize_message,
)
from malt_kiln_feats.cutover_pin.benchmark import (
    CARAMEL_V2_EDGES,
    CARAMEL_V2_KELVIN_EDGES,
    generate_cutover_messages,
    run_cutover_benchmark,
)
from malt_kiln_feats.cutover_pin.fuzz import run_cutover_fuzz
from malt_kiln_feats.kiln_ledger_store import KilnLedgerStore
from malt_kiln_feats.malt_contract_vault import MaltContractVault
from malt_kiln_feats.pipeline import MaltKilnFeaturePipeline
from malt_kiln_feats.server import dispatch

REPO_ROOT = Path(__file__).resolve().parents[1]
POLICY = REPO_ROOT / "configs" / "kiln_policy.json"
SRC = REPO_ROOT / "src"
EQUAL_WET = 4.5
EQUAL_DRY = EQUAL_WET / 100.0 / (1.0 - EQUAL_WET / 100.0)

V2_UPGRADE = {
    "expected_version": 1,
    "schema_version": "v2_kiln_drybasis",
    "moisture_bin_edges": CARAMEL_V2_EDGES,
    "kelvin_bin_edges": CARAMEL_V2_KELVIN_EDGES,
    "confidence_temperature": 1.65,
    "max_probe_staleness_sec": 600,
    "note": "CARAMEL_V2_GRADING",
}


def wet_message(msg_id: str, cohort: str, epoch: int = 1700500100, **overrides: object) -> dict:
    record: dict = {
        "msg_id": msg_id,
        "cohort_id": cohort,
        "kiln_id": "KILN-CARAMEL-A",
        "batch_id": cohort,
        "schema_tag": "v1_kiln_legacy",
        "air_moisture_pct": EQUAL_WET,
        "plenum_temp_c": 78.3,
        "fan_rpm": 845.0,
        "malt_variety": "Pilsner",
        "current_epoch": epoch,
        "last_valid_epoch": epoch - 10,
        "damper_open_pct": 64.0,
        "probe_a_ok": True,
        "probe_b_ok": True,
        "probe_a_kelvin": 351.2,
        "probe_b_kelvin": 351.8,
        "ema_kelvin": 350.9,
        "ema_damper_pct": 63.0,
    }
    record.update(overrides)
    return record


def dry_equal_message(msg_id: str, cohort: str, epoch: int = 1700500750) -> dict:
    return {
        "msg_id": msg_id,
        "cohort_id": cohort,
        "kiln_id": "KILN-CARAMEL-A",
        "batch_id": cohort,
        "schema_tag": "v2_kiln_drybasis",
        "dry_basis_ratio": round(EQUAL_DRY, 9),
        "plenum_kelvin": 351.45,
        "airflow_cfm": 2408.25,
        "malt_variety": "Pilsner",
        "current_epoch": epoch,
        "last_valid_epoch": epoch - 5,
        "damper_open_pct": 61.0,
        "probe_a_ok": True,
        "probe_b_ok": True,
        "probe_a_kelvin": 351.2,
        "probe_b_kelvin": 351.8,
    }


def munich_tier3_overrides() -> dict:
    return {
        "malt_variety": "Munich",
        "probe_a_ok": False,
        "probe_b_ok": False,
        "probe_a_kelvin": 0.0,
        "probe_b_kelvin": 0.0,
        "damper_open_pct": 0.0,
        "last_valid_epoch": 1700498000,
        "ema_kelvin": 369.5,
        "ema_damper_pct": 52.0,
    }


class TestCanonicalCommonFeatures(unittest.TestCase):
    def test_v1_wet_and_equivalent_v2_dry_share_signature(self) -> None:
        wet = {"air_moisture_pct": 5.0, "plenum_temp_c": 80.0, "fan_rpm": 800.0}
        c_wet = canonicalize_message(wet)
        self.assertAlmostEqual(c_wet.moisture_dry_ratio, 0.05 / 0.95, places=12)
        dry = {
            "dry_basis_ratio": c_wet.moisture_dry_ratio,
            "plenum_kelvin": 353.15,
            "airflow_cfm": 2280.0,
        }
        c_dry = canonicalize_message(dry)
        self.assertAlmostEqual(c_dry.moisture_dry_ratio, c_wet.moisture_dry_ratio, places=9)
        self.assertEqual(c_wet.canonical_signature, c_dry.canonical_signature)
        self.assertAlmostEqual(c_wet.plenum_kelvin, c_dry.plenum_kelvin, places=6)
        self.assertAlmostEqual(c_wet.airflow_cfm, c_dry.airflow_cfm, places=4)

    def test_canonical_features_do_not_depend_on_contract_version(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db = Path(tmpdir) / "c.sqlite"
            coord = CutoverCoordinator(db_location=str(db), policy_file=POLICY)
            record = wet_message("M-1", "COH-X")
            f1 = coord.build_frame(record, cohort_key="COH-V1")
            coord.upgrade_contract(V2_UPGRADE)
            f2 = coord.build_frame(record, cohort_key="COH-V2", pin=coord.registry.transient_pin("COH-V2", 2))
            self.assertNotEqual(f1["epoch_id"], f2["epoch_id"])
            self.assertEqual(
                f1["common_feature_signature"], f2["common_feature_signature"]
            )
            self.assertEqual(f1["common_features"]["moisture_dry_ratio"],
                             f2["common_features"]["moisture_dry_ratio"])

    def test_moisture_alias_fields_canonicalize_identically(self) -> None:
        a = canonicalize_message({"air_moisture_pct": 4.5})
        b = canonicalize_message({"moisture_pct": 4.5})
        c = canonicalize_message({"moisture_wet_pct": 4.5})
        self.assertEqual(a.canonical_signature, b.canonical_signature)
        self.assertEqual(a.canonical_signature, c.canonical_signature)


class TestCohortCutoverPinning(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db = Path(self.tmp.name) / "cutover.sqlite"
        self.coord = CutoverCoordinator(db_location=str(self.db), policy_file=POLICY)
        self.v1 = self.coord.vault.current_contract()

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_headline_equal_value_same_furnace_kept_one_grade(self) -> None:
        # Old furnace batch: equal-value message before the switch.
        f_before = self.coord.build_frame(
            wet_message("OLD-1", "KILN-CARAMEL-OLD-01", 1700500100)
        )
        self.assertEqual(f_before["epoch_id"], 1)
        self.assertEqual(f_before["moisture_bin"], 1)  # v1 edges: 0.035 < r <= 0.048
        self.assertEqual(f_before["config_hash"], self.v1.config_hash)

        # Global version switch with edges that move the equal value to bin 2.
        v2 = self.coord.upgrade_contract(V2_UPGRADE, ts=1700500500)
        self.assertEqual(v2.epoch_id, 2)

        # Same furnace cohort, equal value arriving AFTER the switch: pinned to v1.
        f_after = self.coord.build_frame(
            wet_message("OLD-2", "KILN-CARAMEL-OLD-01", 1700500700)
        )
        self.assertEqual(f_after["epoch_id"], 1)
        self.assertEqual(f_after["config_hash"], self.v1.config_hash)
        self.assertEqual(f_after["moisture_bin"], f_before["moisture_bin"])
        self.assertEqual(f_after["common_feature_signature"],
                         f_before["common_feature_signature"])

        # A brand-new furnace batch opened after cut uses the new grading immediately.
        f_new = self.coord.build_frame(
            dry_equal_message("NEW-1", "KILN-CARAMEL-NEW-02", 1700500750)
        )
        self.assertEqual(f_new["epoch_id"], 2)
        self.assertEqual(f_new["config_hash"], v2.config_hash)
        self.assertEqual(f_new["moisture_bin"], 2)  # v2 edges: 0.042 < r <= 0.058
        self.assertEqual(f_new["common_feature_signature"],
                         f_before["common_feature_signature"])

        # Reconciliation explains the cross-version grade difference via versions.
        rec = self.coord.reconcile_equal_value(
            wet_message("OLD-2", "KILN-CARAMEL-OLD-01", 1700500700),
            dry_equal_message("NEW-1", "KILN-CARAMEL-NEW-02", 1700500750),
        )
        self.assertTrue(rec["common_features_match"])
        self.assertTrue(rec["moisture_common_match"])
        self.assertTrue(rec["grade_diverged"])
        self.assertEqual(rec["before"]["epoch_id"], 1)
        self.assertEqual(rec["after"]["epoch_id"], 2)

    def test_rollback_pins_new_cohort_to_rolled_back_version_but_keeps_pins(self) -> None:
        self.coord.open_cohort("COH-V1", epoch_id=1)
        v2 = self.coord.upgrade_contract(V2_UPGRADE)
        self.coord.open_cohort("COH-V2", epoch_id=2)

        rb = self.coord.rollback_contract(1, ts=1700500900)
        self.assertEqual(rb.epoch_id, 1)
        self.assertEqual(rb.config_hash, self.v1.config_hash)
        self.assertEqual(self.coord.vault.current_contract().epoch_id, 1)

        # New cohort after rollback resolves the rolled-back live version.
        f_rb = self.coord.build_frame(wet_message("RB-1", "COH-AFTER-RB", 1700500950))
        self.assertEqual(f_rb["epoch_id"], 1)
        self.assertEqual(f_rb["moisture_bin"], 1)

        # Existing pins are immutable: COH-V1 stays epoch 1, COH-V2 stays epoch 2.
        self.assertEqual(self.coord.registry.get("COH-V1").epoch_id, 1)
        self.assertEqual(self.coord.registry.get("COH-V2").epoch_id, 2)
        with self.assertRaises(CohortPinImmutableError) as ctx:
            self.coord.open_cohort("COH-V1", epoch_id=2)
        self.assertEqual(ctx.exception.code, "COHORT_PIN_IMMUTABLE")
        # Re-affirming the same version is idempotent.
        again = self.coord.open_cohort("COH-V1", epoch_id=1)
        self.assertEqual(again.config_hash, self.v1.config_hash)

        events = [(e["event_type"], e["to_epoch"]) for e in self.coord.events()]
        self.assertIn(("UPGRADE", 2), events)
        self.assertIn(("ROLLBACK", 1), events)

    def test_frame_feature_and_damper_fallback_share_one_snapshot(self) -> None:
        # v1 genesis Munich prior is 371.15 K; v2 overrides it to 388.0 K.
        self.coord.open_cohort("MUNCH-OLD", epoch_id=1)
        self.coord.upgrade_contract(
            {
                "expected_version": 1,
                "schema_version": "v2_kiln_drybasis",
                "variety_priors": {
                    "Munich": {"dry_basis_ratio": 0.038, "plenum_kelvin": 388.0, "bed_dp_pa": 720.0}
                },
            }
        )
        self.coord.open_cohort("MUNCH-NEW", epoch_id=2)
        fault = wet_message("M-OLD", "MUNCH-OLD", **munich_tier3_overrides())
        fault2 = wet_message("M-NEW", "MUNCH-NEW", **munich_tier3_overrides())

        f_old = self.coord.build_frame(fault, cohort_key="MUNCH-OLD")
        f_new = self.coord.build_frame(fault2, cohort_key="MUNCH-NEW")

        self.assertEqual(f_old["outage_tier"], "TIER_3_VARIETY_PRIOR")
        self.assertEqual(f_new["outage_tier"], "TIER_3_VARIETY_PRIOR")
        self.assertAlmostEqual(f_old["fused_kelvin"], 371.15, places=2)
        self.assertAlmostEqual(f_new["fused_kelvin"], 388.0, places=2)
        for frame in (f_old, f_new):
            self.assertEqual(frame["feature_config_hash"], frame["damper_config_hash"])
            self.assertEqual(frame["feature_config_hash"], frame["config_hash"])
            # The bin edges embedded in the frame are exactly the pinned snapshot's.
            pin = self.coord.registry.get(frame["cohort_key"])
            self.assertEqual(frame["moisture_bin_edges"], list(pin.contract.moisture_bin_edges))

    def test_all_tiers_propagate_pinned_hash(self) -> None:
        self.coord.upgrade_contract(V2_UPGRADE)
        records = [
            wet_message("T1", "TIER-COH", 1700500100),  # dual probe
            wet_message(
                "T2", "TIER-COH", 1700500200,
                probe_a_ok=True, probe_b_ok=False,
                probe_a_kelvin=352.0, last_valid_epoch=1700500000,
                ema_kelvin=352.0, ema_damper_pct=57.0, damper_open_pct=57.0,
            ),
            wet_message("T3", "TIER-COH", 1700500300, **munich_tier3_overrides()),
        ]
        frames = [self.coord.build_frame(r) for r in records]
        tiers = {f["outage_tier"] for f in frames}
        self.assertEqual(
            tiers,
            {"TIER_1_DUAL_PROBE", "TIER_2_EMA_CARRY", "TIER_3_VARIETY_PRIOR"},
        )
        for f in frames:
            self.assertEqual(f["config_hash"], self.coord.vault.current_contract().config_hash)
            self.assertEqual(f["damper_config_hash"], f["config_hash"])


class TestImmutableFramesAndPersistence(unittest.TestCase):
    def test_emitted_frames_are_not_rewritten_by_cutover_or_rollback(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db = Path(tmpdir) / "immutable.sqlite"
            coord = CutoverCoordinator(db_location=str(db), policy_file=POLICY)
            f1 = coord.build_frame(wet_message("I-1", "COH-OLD", 1700500100))
            coord.upgrade_contract(V2_UPGRADE)
            f2 = coord.build_frame(wet_message("I-2", "COH-OLD", 1700500700))

            stored_before = {
                row["frame_uid"]: row["frame_payload_json"]
                for row in coord.store.fetch_all_frame_audits()
            }
            coord.rollback_contract(1)
            f3 = coord.build_frame(dry_equal_message("I-3", "COH-NEW", 1700500950))

            # Reopen the ledger in a brand-new coordinator (process restart).
            reopened = CutoverCoordinator(db_location=str(db), policy_file=POLICY)
            self.assertEqual(reopened.registry.get("COH-OLD").epoch_id, 1)
            f4 = reopened.build_frame(wet_message("I-4", "COH-OLD", 1700501000))
            self.assertEqual(f4["epoch_id"], 1)
            self.assertEqual(f4["config_hash"], f1["config_hash"])

            stored_after = {
                row["frame_uid"]: row["frame_payload_json"]
                for row in reopened.store.fetch_all_frame_audits()
            }
            for uid, raw_json in stored_before.items():
                self.assertIn(uid, stored_after)
                self.assertEqual(stored_after[uid], raw_json, "emitted frame payload was rewritten")
            self.assertEqual(len(stored_after), len(stored_before) + 2)  # f3 + f4
            integrity = reopened.verify_emitted_frames()
            self.assertTrue(integrity["ok"], integrity)
            self.assertEqual(integrity["subsystem_hash_mismatches"], 0)
            self.assertEqual(integrity["cohorts_with_multiple_pins"], {})

            # The originally returned frame objects still equal their stored JSON.
            for original in (f1, f2):
                self.assertEqual(
                    json.loads(stored_after[original["frame_uid"]]), original
                )

    def test_append_only_insert_rejects_duplicate_uid(self) -> None:
        store = KilnLedgerStore(":memory:")
        payload = {"frame_uid": "KCF-DUP", "x": 1}
        store.append_frame_audit(
            "KCF-DUP", "C", 1, "h", "TIER_1_DUAL_PROBE", 0, payload, 1
        )
        from malt_kiln_feats.kiln_ledger_store import FrameAlreadyEmitted

        with self.assertRaises(FrameAlreadyEmitted):
            store.append_frame_audit(
                "KCF-DUP", "C", 1, "h", "TIER_1_DUAL_PROBE", 0, payload, 1
            )


class TestConcurrentCutover(unittest.TestCase):
    def test_concurrent_same_cohort_frames_share_one_pin(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db = Path(tmpdir) / "conc.sqlite"
            coord = CutoverCoordinator(db_location=str(db), policy_file=POLICY)
            errors: list[str] = []
            barrier = threading.Barrier(7)

            def worker(wid: int) -> None:
                try:
                    barrier.wait(timeout=10)
                    for i in range(25):
                        coord.build_frame(
                            wet_message(
                                f"TH-{wid}-{i}",
                                "COH-THREAD-SHARED",
                                1700501000 + wid * 100 + i,
                            )
                        )
                except Exception as exc:  # noqa: BLE001
                    errors.append(f"worker{wid}:{type(exc).__name__}:{exc}")

            def controller() -> None:
                try:
                    barrier.wait(timeout=10)
                    for step in range(12):
                        live = coord.vault.current_contract()
                        if step % 2 == 0:
                            coord.upgrade_contract(
                                {
                                    "expected_version": live.epoch_id,
                                    "confidence_temperature": 1.4 + step * 0.01,
                                    "note": f"THR_UP_{step}",
                                },
                                ts=1700502000 + step,
                            )
                        else:
                            epochs = [r.epoch_id for r in coord.store.list_contract_epochs()]
                            coord.rollback_contract(
                                epochs[step % len(epochs)], ts=1700503000 + step
                            )
                except Exception as exc:  # noqa: BLE001
                    errors.append(f"controller:{type(exc).__name__}:{exc}")

            threads = [threading.Thread(target=worker, args=(w,)) for w in range(6)]
            ctrl = threading.Thread(target=controller)
            for t in threads:
                t.start()
            ctrl.start()
            for t in threads:
                t.join(timeout=60)
            ctrl.join(timeout=60)
            self.assertEqual(errors, [], errors)
            integrity = coord.verify_emitted_frames()
            self.assertTrue(integrity["ok"], integrity)
            versions = integrity["cohorts_with_multiple_pins"].get("COH-THREAD-SHARED")
            self.assertIsNone(versions, "shared cohort must keep a single pinned version")
            self.assertEqual(integrity["total_frames"], 150)

    def test_fuzz_harness_zero_violations(self) -> None:
        report = run_cutover_fuzz(operations=300, threads=4, seed=2026)
        try:
            self.assertTrue(report["ok"], report)
            self.assertGreater(report["stats"]["frame_records"], 100)
            self.assertEqual(report["integrity"]["subsystem_hash_mismatches"], 0)
            self.assertEqual(report["integrity"]["cohorts_with_multiple_pins"], {})
        finally:
            shutil.rmtree(Path(report["db_path"]).parent, ignore_errors=True)


class TestBatchPerformanceAndMemory(unittest.TestCase):
    def test_1000_message_batch_meets_p95_and_memory_budgets(self) -> None:
        records = generate_cutover_messages(1000, seed=7717)
        self.assertEqual(len(records), 1000)
        report = run_cutover_benchmark(
            messages=1000, rounds=5, seed=7717, policy_file=POLICY
        )
        self.assertEqual(report["messages_per_batch"], 1000)
        self.assertLessEqual(report["latency_ms"]["p95"], 1000.0, report)
        self.assertLessEqual(report["tracemalloc_peak_py_mib"], 64.0, report)
        self.assertTrue(report["within_budget"], report)

        # Direct single-batch timing + memory on a fresh coordinator (grader-style).
        coord = CutoverCoordinator(":memory:", policy_file=POLICY)
        coord.open_cohort("KILN-CARAMEL-OLD-BATCH", epoch_id=1)
        coord.upgrade_contract(V2_UPGRADE)
        coord.open_cohort("KILN-CARAMEL-NEW-BATCH", epoch_id=2)
        tracemalloc.start()
        started = time.perf_counter()
        result = coord.process_batch(records)
        elapsed_ms = (time.perf_counter() - started) * 1000.0
        _, peak = tracemalloc.get_traced_memory()
        tracemalloc.stop()
        self.assertEqual(len(result.frames), 1000)
        self.assertLess(elapsed_ms, 1000.0)
        self.assertLess(peak / (1024 * 1024), 64.0)
        old_epochs = {f["epoch_id"] for f in result.frames if f["cohort_key"] == "KILN-CARAMEL-OLD-BATCH"}
        new_epochs = {f["epoch_id"] for f in result.frames if f["cohort_key"] == "KILN-CARAMEL-NEW-BATCH"}
        self.assertEqual(old_epochs, {1})
        self.assertEqual(new_epochs, {2})
        for frame in result.frames:
            self.assertEqual(frame["feature_config_hash"], frame["damper_config_hash"])

    def test_cli_bench_subprocess_check(self) -> None:
        env = dict(os.environ)
        env["PYTHONPATH"] = str(SRC)
        env["PYTHONDONTWRITEBYTECODE"] = "1"
        proc = subprocess.run(
            [sys.executable, "-m", "malt_kiln_feats.cli", "bench",
             "--messages", "1000", "--rounds", "5", "--check", "--policy", str(POLICY)],
            cwd=str(REPO_ROOT),
            env=env,
            capture_output=True,
            text=True,
            timeout=180,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr[-2000:])
        report = json.loads(proc.stdout)
        self.assertTrue(report["within_budget"], report)


class TestPipelineCliAndHttpIntegration(unittest.TestCase):
    def test_pipeline_exposes_cutover_coordinator_and_batch(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db = Path(tmpdir) / "pipe.sqlite"
            pipe = MaltKilnFeaturePipeline(db_location=db, policy_file=POLICY)
            self.assertIs(pipe.cutover.store, pipe.store)
            self.assertIs(pipe.cutover.vault, pipe.vault)
            records = [
                wet_message("P-1", "PIPE-OLD", 1700500100),
                dry_equal_message("P-2", "PIPE-NEW", 1700500750),
            ]
            pipe.cutover.upgrade_contract(V2_UPGRADE)
            report = pipe.process_cutover_batch(records)
            self.assertEqual(report["emitted"], 2)
            self.assertEqual(len(report["frames"]), 2)
            frame = pipe.build_cutover_frame(wet_message("P-3", "PIPE-OLD", 1700500800))
            self.assertEqual(frame["cohort_key"], "PIPE-OLD")
            self.assertIn("common_features", frame)
            rb = pipe.rollback_contract(1)
            self.assertEqual(rb["contract"]["epoch_id"], 1)

    def test_legacy_pipeline_frame_honors_cohort_pin(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db = Path(tmpdir) / "pipe_pin.sqlite"
            pipe = MaltKilnFeaturePipeline(db_location=db, policy_file=POLICY)
            f_before = pipe.build_feature_frame(
                live_telemetry=wet_message("LP-1", "LEGACY-COH", 1700500100)
            )
            self.assertEqual(f_before["epoch_id"], 1)
            self.assertEqual(f_before["moisture_bin"], 1)

            pipe.upgrade_contract(V2_UPGRADE)
            f_after = pipe.build_feature_frame(
                live_telemetry=wet_message("LP-2", "LEGACY-COH", 1700500700)
            )
            self.assertEqual(f_after["epoch_id"], 1)
            self.assertEqual(f_after["cohort_id"], "LEGACY-COH")
            self.assertEqual(f_after["moisture_bin"], f_before["moisture_bin"])
            self.assertEqual(f_after["feature_config_hash"], f_after["damper_config_hash"])
            self.assertEqual(f_after["common_feature_signature"],
                             f_before.get("common_feature_signature"))

            # Reports without a cohort identity keep the legacy live-contract path.
            f_live = pipe.build_feature_frame(
                live_telemetry={
                    "batch_id": "NOCOH",
                    "air_moisture_pct": 4.5,
                    "current_epoch": 1700500800,
                }
            )
            self.assertEqual(f_live["epoch_id"], 2)
            self.assertNotIn("cohort_id", f_live)

    def test_cli_cutover_demo_passes(self) -> None:
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            rc = cli_main(["cutover-demo", "--policy", str(POLICY)])
        self.assertEqual(rc, 0)
        payload = json.loads(out.getvalue())
        self.assertEqual(payload["mode"], "cutover_demo")
        self.assertTrue(payload["outcome"].startswith("PASS"), payload["outcome"])
        self.assertTrue(payload["ledger_integrity"]["ok"])

    def test_cli_bench_small_json(self) -> None:
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            rc = cli_main(["bench", "--messages", "200", "--rounds", "3", "--policy", str(POLICY)])
        self.assertEqual(rc, 0)
        report = json.loads(out.getvalue())
        self.assertEqual(report["messages_per_batch"], 200)
        self.assertTrue(report["within_budget"])

    def test_http_cutover_routes_and_rollback(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db = Path(tmpdir) / "http_cut.sqlite"
            code, body = dispatch(
                "POST",
                "/api/cutover/batch",
                {"messages": [wet_message("H-1", "HTTP-OLD"), dry_equal_message("H-2", "HTTP-NEW")]},
                db_path=db,
                policy_path=POLICY,
            )
            self.assertEqual(code, 200, body)
            self.assertEqual(body["emitted"], 2)
            self.assertEqual(len(body["frames"]), 2)

            code, up = dispatch(
                "POST",
                "/api/contract/upgrade",
                V2_UPGRADE,
                db_path=db,
                policy_path=POLICY,
            )
            self.assertEqual(code, 200, up)
            self.assertEqual(up["contract"]["epoch_id"], 2)

            code, rb = dispatch(
                "POST",
                "/api/contract/rollback",
                {"target_epoch": 1},
                db_path=db,
                policy_path=POLICY,
            )
            self.assertEqual(code, 200, rb)
            self.assertEqual(rb["contract"]["epoch_id"], 1)

            code, pins = dispatch("GET", "/api/cutover/pins", db_path=db, policy_path=POLICY)
            self.assertEqual(code, 200)
            keys = {p["cohort_key"] for p in pins["pins"]}
            self.assertIn("HTTP-OLD", keys)
            self.assertIn("HTTP-NEW", keys)

            code, rec = dispatch(
                "POST",
                "/api/cutover/reconcile",
                {
                    "before": wet_message("R-1", "HTTP-OLD"),
                    "after": dry_equal_message("R-2", "HTTP-NEW"),
                    "before_cohort": "HTTP-OLD",
                    "after_cohort": "HTTP-NEW",
                },
                db_path=db,
                policy_path=POLICY,
            )
            self.assertEqual(code, 200, rec)
            self.assertTrue(rec["moisture_common_match"])

            code, frame = dispatch(
                "POST",
                "/api/cutover/frame",
                {"record": wet_message("H-3", "HTTP-OLD")},
                db_path=db,
                policy_path=POLICY,
            )
            self.assertEqual(code, 200, frame)
            self.assertEqual(frame["epoch_id"], 1)  # HTTP-OLD pin survived rollback


class TestModuleAliases(unittest.TestCase):
    def test_alias_modules_export_coordinator(self) -> None:
        import malt_kiln_feats.cutover as cutover_alias
        import malt_kiln_feats.version_cutover as version_alias

        self.assertIs(cutover_alias.CutoverCoordinator, CutoverCoordinator)
        self.assertIs(version_alias.CutoverCoordinator, CutoverCoordinator)
        self.assertTrue(callable(cutover_alias.run_cutover_benchmark))
        self.assertTrue(callable(version_alias.build_cutover_demo))


if __name__ == "__main__":
    unittest.main(verbosity=2)
