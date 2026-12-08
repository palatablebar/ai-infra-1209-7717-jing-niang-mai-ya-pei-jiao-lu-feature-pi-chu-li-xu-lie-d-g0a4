import unittest

from malt_kiln_feats.malt_drift_probe import (
    MaltDriftProbe,
    compute_calibration_ece,
    compute_population_stability_index,
)


class TestMaltDriftProbe(unittest.TestCase):
    def setUp(self) -> None:
        self.probe = MaltDriftProbe(n_bins=5)
        self.edges = [0.035, 0.048, 0.065, 0.095]

    def test_empty_positive_bucket_returns_explicit_status_without_zero_division(self) -> None:
        res = self.probe.probe(
            baseline_moisture=[0.04, 0.045, 0.05, 0.055],
            current_moisture=[0.041, 0.046, 0.051, 0.056],
            edges=self.edges,
            uncalibrated_probs=[0.9, 0.85, 0.8, 0.75],
            calibrated_probs=[0.55, 0.52, 0.48, 0.45],
            labels=[0, 0, 0, 0],
        )
        self.assertEqual(res.positive_count, 0)
        self.assertEqual(res.pr_auc_proxy, 0.0)
        self.assertEqual(res.status_code, "EMPTY_POSITIVE_BUCKET")

    def test_identical_distribution_has_zero_psi(self) -> None:
        vals = [0.03, 0.04, 0.055, 0.08, 0.11]
        psi, buckets = compute_population_stability_index(vals, vals, self.edges)
        self.assertAlmostEqual(psi, 0.0, places=8)
        self.assertEqual(len(buckets), len(self.edges) + 1)

    def test_shifted_distribution_flags_high_drift(self) -> None:
        base = [0.032, 0.034, 0.040, 0.042, 0.045] * 4
        curr = [0.105, 0.110, 0.115, 0.120, 0.130] * 4
        res = self.probe.probe(
            baseline_moisture=base,
            current_moisture=curr,
            edges=self.edges,
            uncalibrated_probs=[0.85, 0.8, 0.3, 0.2],
            calibrated_probs=[0.75, 0.7, 0.35, 0.25],
            labels=[1, 1, 0, 0],
        )
        self.assertEqual(res.drift_severity, "HIGH_DRIFT")
        self.assertGreater(res.psi_score, 0.25)

    def test_ks_distance_bounded_zero_to_one(self) -> None:
        ks_same = self.probe.compute_ks_distance([1.0, 2.0, 3.0], [1.0, 2.0, 3.0])
        ks_disjoint = self.probe.compute_ks_distance([1.0, 2.0], [10.0, 11.0])
        self.assertEqual(ks_same, 0.0)
        self.assertEqual(ks_disjoint, 1.0)

    def test_ece_perfect_calibration_is_zero(self) -> None:
        ece = compute_calibration_ece([1.0, 1.0, 0.0, 0.0], [1, 1, 0, 0], n_bins=5)
        self.assertAlmostEqual(ece, 0.0, places=10)

    def test_empty_inputs_handled_gracefully(self) -> None:
        res = self.probe.probe([], [], self.edges, [], [], [])
        self.assertEqual(res.status_code, "EMPTY_EVAL_SLICE")
        self.assertEqual(res.psi_score, 0.0)
