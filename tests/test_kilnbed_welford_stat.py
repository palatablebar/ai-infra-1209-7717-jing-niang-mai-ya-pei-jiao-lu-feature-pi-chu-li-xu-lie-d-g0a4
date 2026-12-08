import math
import unittest

from malt_kiln_feats.kilnbed_welford_stat import KilnBedWelfordAnalyzer
from malt_kiln_feats.kilnbed_welford_stat.service import decimal_variance_oracle


class TestKilnbedWelfordStat(unittest.TestCase):
    def setUp(self) -> None:
        self.analyzer = KilnBedWelfordAnalyzer(eps=1e-8)

    def test_high_baseline_pressure_catastrophic_cancellation(self) -> None:
        # Naive E[x^2] - E[x]^2 cancels catastrophically on 1e9 + tiny deltas
        series = [1e9 + 0.002, 1e9 + 0.004, 1e9 + 0.006, 1e9 + 0.008]
        naive_var = (sum(x * x for x in series) / len(series)) - (sum(series) / len(series)) ** 2
        self.assertLessEqual(naive_var, 0.0)

        summary = self.analyzer.summarize_channel(series, sensor_name="bed_dp_pa")
        oracle_var = decimal_variance_oracle(series)
        self.assertGreater(summary.variance, 0.0)
        self.assertLess(abs(summary.variance - oracle_var), 1e-9)

    def test_flat_sensor_trace_prevents_zero_division(self) -> None:
        vec = self.analyzer.analyze_cycle(
            "FLAT-1",
            [[680.0, 20.0, 14.0], [680.0, 20.0, 14.0], [680.0, 20.0, 14.0]],
            [1, 1, 1],
        )
        for s in vec.summaries:
            self.assertTrue(s.flat_reading)
            self.assertGreater(s.std, 0.0)
        self.assertEqual(vec.mean_z_vector, (0.0, 0.0, 0.0))
        self.assertIn("FLAT_SENSOR_CHANNEL:bed_dp_pa", vec.notes)

    def test_parallel_welford_merge_matches_single_pass(self) -> None:
        full = [675.0, 681.5, 689.2, 694.0, 701.8, 706.4]
        left = self.analyzer.summarize_channel(full[:3], "bed_dp_pa")
        right = self.analyzer.summarize_channel(full[3:], "bed_dp_pa")
        merged = self.analyzer.merge_summaries(left, right)
        direct = self.analyzer.summarize_channel(full, "bed_dp_pa")
        self.assertEqual(merged.sample_count, direct.sample_count)
        self.assertAlmostEqual(merged.mean, direct.mean, places=10)
        self.assertAlmostEqual(merged.variance, direct.variance, places=10)

    def test_channel_gradients_are_finite(self) -> None:
        g_flat = self.analyzer.compute_channel_gradients([50.0, 50.0, 50.0])
        self.assertEqual(g_flat, (0.0, 0.0, 0.0))
        g_var = self.analyzer.compute_channel_gradients([670.0, 685.0, 700.0])
        self.assertTrue(all(math.isfinite(g) for g in g_var))

    def test_step_spike_detection_and_mask_exclusion(self) -> None:
        seq = [[680.0, 20.0, 14.0]] * 12 + [[950.0, 20.0, 14.0], [9999.0, 99.0, 99.0]]
        mask = [1] * 13 + [0]
        vec = self.analyzer.analyze_cycle("SPIKE-1", seq, mask)
        self.assertEqual(vec.active_steps, 13)
        spikes = self.analyzer.detect_step_spikes(vec, z_threshold=3.0)
        self.assertEqual(len(spikes), 1)
        self.assertEqual(spikes[0]["step_index"], 12)

    def test_non_finite_sample_raises_value_error(self) -> None:
        with self.assertRaises(ValueError):
            self.analyzer.summarize_channel([680.0, float("inf"), 685.0])
