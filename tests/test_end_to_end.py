import contextlib
import io
import json
import tempfile
import unittest
from pathlib import Path

from malt_kiln_feats.cli import main as kiln_cli_main
from malt_kiln_feats.pipeline import MaltKilnFeaturePipeline
from malt_kiln_feats.roast_batch_packer import RoastBatchPacker
from malt_kiln_feats.server import dispatch


REPO_ROOT = Path(__file__).resolve().parents[1]


class TestEndToEndMaltKiln(unittest.TestCase):
    def test_nominal_pilsner_blocks_future_assay_and_bridges_v1(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db = Path(tmpdir) / "kiln.sqlite"
            policy = REPO_ROOT / "configs" / "kiln_policy.json"
            pipe = MaltKilnFeaturePipeline(db_location=db, policy_file=policy)
            frame = pipe.execute_sample(REPO_ROOT / "sample_data" / "pilsner_batch_nominal.json")
            self.assertEqual(frame["schema_version"], "v1_kiln_legacy")
            self.assertEqual(frame["admitted_history_count"], 3)
            self.assertEqual(frame["blocked_future_count"], 1)
            self.assertIn("TEMPORAL_FUTURE_BLOCKED:MALT-04", frame["blocked_future_reasons"])
            self.assertEqual(frame["outage_tier"], "TIER_1_DUAL_PROBE")

    def test_contract_upgrade_propagates_hash_and_activates_tier3_prior(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db = Path(tmpdir) / "kiln.sqlite"
            policy = REPO_ROOT / "configs" / "kiln_policy.json"
            pipe = MaltKilnFeaturePipeline(db_location=db, policy_file=policy)
            v1_frame = pipe.execute_sample(REPO_ROOT / "sample_data" / "pilsner_batch_nominal.json")
            res = pipe.execute_sample(REPO_ROOT / "sample_data" / "contract_v2_damper_fault.json")
            up = res["upgrade"]
            post = res["post_upgrade_frame"]

            self.assertEqual(up["contract"]["epoch_id"], 2)
            self.assertEqual(up["contract"]["schema_version"], "v2_kiln_drybasis")
            self.assertNotEqual(up["contract"]["config_hash"], v1_frame["config_hash"])
            self.assertEqual(post["config_hash"], up["contract"]["config_hash"])
            self.assertEqual(post["outage_tier"], "TIER_3_VARIETY_PRIOR")

    def test_dirty_sample_rejects_cycle_and_flags_ood_spike(self) -> None:
        pipe = MaltKilnFeaturePipeline(db_location=":memory:", policy_file=REPO_ROOT / "configs" / "kiln_policy.json")
        res = pipe.execute_sample(REPO_ROOT / "sample_data" / "future_leak_cycle_dirty.json")
        self.assertEqual(res["graph_check"]["status"], "CYCLE_REJECTED")
        self.assertIn("FEATURE_GRAPH_CYCLE", res["graph_check"]["detail"])
        self.assertTrue(res["frames"][1]["ood_rejected"])
        self.assertEqual(res["frames"][1]["mux_reason"], "OOD_SENSOR_EXCURSION")

    def test_batch_invariance_single_vs_packed_batch(self) -> None:
        raw = json.loads((REPO_ROOT / "sample_data" / "future_leak_cycle_dirty.json").read_text(encoding="utf-8"))
        c_short = raw["cycles"][1]
        c_long = raw["cycles"][0]
        packer = RoastBatchPacker()
        single = packer.pack_single(c_short)
        batched = packer.pack_batch([c_short, c_long])
        self.assertLess(packer.max_packing_deviation(single, batched.cycles[0]), 1e-6)

    def test_http_dispatch_routes_and_errors(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db = Path(tmpdir) / "http_kiln.sqlite"
            policy = REPO_ROOT / "configs" / "kiln_policy.json"

            code, health = dispatch("GET", "/healthz", db_path=db, policy_path=policy)
            self.assertEqual(code, 200)
            self.assertEqual(health["service"], "malt_kiln_feats")

            code, routes = dispatch("GET", "/routes", db_path=db, policy_path=policy)
            self.assertEqual(code, 200)
            self.assertGreaterEqual(len(routes["routes"]), 8)

            code, cyc = dispatch(
                "POST",
                "/api/schema/bridge",
                {"feature_graph": {"a": ["b"], "b": ["a"]}, "record": {"batch_id": "X"}},
                db_path=db,
                policy_path=policy,
            )
            self.assertEqual(code, 422)
            self.assertEqual(cyc["error"], "FEATURE_GRAPH_CYCLE")

            code, conf = dispatch(
                "POST",
                "/api/contract/upgrade",
                {"expected_version": 88, "schema_version": "v2_kiln_drybasis"},
                db_path=db,
                policy_path=policy,
            )
            self.assertEqual(code, 409)
            self.assertEqual(conf["error"], "STALE_CONTRACT_VERSION")

    def test_cli_demo_and_degraded_commands(self) -> None:
        out1, out2 = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out1):
            rc1 = kiln_cli_main(["demo"])
        with contextlib.redirect_stdout(out2):
            rc2 = kiln_cli_main(["degraded"])
        self.assertEqual(rc1, 0)
        self.assertEqual(rc2, 0)
        self.assertEqual(json.loads(out1.getvalue())["mode"], "demo")
        self.assertTrue(json.loads(out2.getvalue())["in_memory_fallback"])
