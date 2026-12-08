import unittest

from malt_kiln_feats.roast_batch_packer import RoastBatchPacker


class TestRoastBatchPacker(unittest.TestCase):
    def setUp(self) -> None:
        self.packer = RoastBatchPacker(eps=1e-8)

    def test_batch_invariance_single_vs_mixed_padded_batch(self) -> None:
        short_cycle = {
            "batch_id": "SHORT-1",
            "bed_sequence": [[680.0, 21.0, 14.0], [684.0, 22.0, 14.5]],
            "valid_mask": [1, 1],
        }
        long_cycle = {
            "batch_id": "LONG-8",
            "bed_sequence": [[700.0 + i * 2.5, 25.0 + i * 0.4, 15.0 + i * 0.2] for i in range(8)],
            "valid_mask": [1] * 8,
        }
        single = self.packer.pack_single(short_cycle)
        batched = self.packer.pack_batch([short_cycle, long_cycle])
        self.assertEqual(batched.max_cycle_len, 8)
        drift = self.packer.max_packing_deviation(single, batched.cycles[0])
        self.assertLess(drift, 1e-12)

    def test_sentinel_padding_isolation_verified(self) -> None:
        cycle = {
            "batch_id": "ISO-1",
            "bed_sequence": [[681.0, 20.5, 13.8], [685.0, 21.5, 14.2]],
            "valid_mask": [1, 1],
        }
        ok, drift = self.packer.verify_padding_isolation(cycle, extra_pad_steps=10)
        self.assertTrue(ok)
        self.assertLess(drift, 1e-12)

    def test_cycle_envelope_ignores_masked_trailing_zeros(self) -> None:
        cycle = self.packer.pack_single(
            {
                "batch_id": "ENV-1",
                "bed_sequence": [[680.0, 20.0, 14.0], [690.0, 22.0, 15.0], [0.0, 0.0, 0.0]],
                "valid_mask": [1, 1, 0],
            }
        )
        env = self.packer.compute_cycle_envelope(cycle)
        self.assertEqual(env["active_steps"], 2)
        self.assertEqual(env["min_dp_pa"], 680.0)
        self.assertEqual(env["max_dp_pa"], 690.0)
        self.assertEqual(env["dp_span_pa"], 10.0)

    def test_empty_batch_returns_explicit_status(self) -> None:
        res = self.packer.pack_batch([])
        self.assertEqual(res.status_code, "EMPTY_ROAST_BATCH")
        self.assertEqual(res.batch_size, 0)

    def test_mask_length_mismatch_raises_value_error(self) -> None:
        with self.assertRaises(ValueError):
            self.packer.pack_single(
                {
                    "batch_id": "BAD-MASK",
                    "bed_sequence": [[680.0, 20.0, 14.0], [682.0, 20.5, 14.1]],
                    "valid_mask": [1],
                }
            )

    def test_all_masked_cycle_envelope_returns_zero_steps(self) -> None:
        cycle = self.packer.pack_single(
            {
                "batch_id": "ALL-ZERO",
                "bed_sequence": [[680.0, 20.0, 14.0]],
                "valid_mask": [0],
            }
        )
        env = self.packer.compute_cycle_envelope(cycle)
        self.assertEqual(env["active_steps"], 0)
        self.assertEqual(env["dp_span_pa"], 0.0)
