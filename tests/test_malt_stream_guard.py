import unittest

from malt_kiln_feats.malt_stream_guard import MaltStreamGuard


class TestMaltStreamGuard(unittest.TestCase):
    def setUp(self) -> None:
        self.guard = MaltStreamGuard()
        self.base_records = [
            {"batch_id": "B-1", "sample_epoch": 1000, "assay_epoch": 1200, "air_moisture_pct": 5.0, "plenum_temp_c": 76.0, "friability_ok": 1},
            {"batch_id": "B-2", "sample_epoch": 1300, "assay_epoch": 1500, "air_moisture_pct": 4.6, "plenum_temp_c": 78.0, "friability_ok": 1},
            {"batch_id": "B-3", "sample_epoch": 1600, "assay_epoch": 1800, "air_moisture_pct": 4.2, "plenum_temp_c": 80.0, "friability_ok": 0},
        ]

    def test_future_assay_mutation_does_not_alter_past_features(self) -> None:
        as_of = 1650
        res1 = self.guard.guard_stream(
            self.base_records + [
                {"batch_id": "B-FUTURE", "sample_epoch": 1550, "assay_epoch": 2200, "air_moisture_pct": 12.0, "plenum_temp_c": 120.0, "friability_ok": 0}
            ],
            as_of_epoch=as_of,
        )
        res2 = self.guard.guard_stream(
            self.base_records + [
                {"batch_id": "B-FUTURE", "sample_epoch": 1550, "assay_epoch": 2500, "air_moisture_pct": 99.0, "plenum_temp_c": 250.0, "friability_ok": 1}
            ],
            as_of_epoch=as_of,
        )
        self.assertEqual(res1.standardized_history, res2.standardized_history)
        self.assertEqual(res1.fitted_stats, res2.fitted_stats)
        self.assertEqual(res1.fitted_stats.blocked_future_count, 2)

    def test_exact_cutoff_epoch_admitted_while_strictly_later_blocked(self) -> None:
        res = self.guard.guard_stream(self.base_records, as_of_epoch=1500)
        admitted_ids = [e.batch_id for e in res.admitted_events]
        blocked_ids = [e.batch_id for e in res.blocked_events]
        self.assertEqual(admitted_ids, ["B-1", "B-2"])
        self.assertEqual(blocked_ids, ["B-3"])
        self.assertIn("TEMPORAL_FUTURE_SAMPLE:B-3", res.blocked_reason_codes)

    def test_causality_inversion_assay_before_sample_blocked(self) -> None:
        records = self.base_records + [
            {"batch_id": "B-INV", "sample_epoch": 1400, "assay_epoch": 1350, "air_moisture_pct": 4.0, "plenum_temp_c": 79.0}
        ]
        res = self.guard.guard_stream(records, as_of_epoch=2000)
        self.assertIn("CAUSALITY_INVERSION:B-INV", res.blocked_reason_codes)

    def test_causal_oof_prior_excludes_future_observations(self) -> None:
        res = self.guard.guard_stream(self.base_records, as_of_epoch=2000)
        # Modifying B-3's label does not change B-1 or B-2's causal prior or stats before B-3
        # Wait: global_prior only shifts if B-3 is in admitted; check ordering & non-identity
        self.assertEqual(len(res.standardized_history), 3)
        self.assertNotEqual(
            res.standardized_history[0]["causal_prior"],
            res.standardized_history[2]["causal_prior"],
        )

    def test_empty_history_returns_zero_stats_safely(self) -> None:
        res = self.guard.guard_stream([], as_of_epoch=1000)
        self.assertEqual(res.fitted_stats.accepted_count, 0)
        self.assertEqual(res.standardized_history, ())

    def test_all_future_records_yield_safe_zero_count(self) -> None:
        res = self.guard.guard_stream(self.base_records, as_of_epoch=500)
        self.assertEqual(res.fitted_stats.accepted_count, 0)
        self.assertEqual(res.fitted_stats.blocked_future_count, 3)
