"""Packs variable-length kilning traces with strict per-cycle masked statistics."""

from __future__ import annotations

from typing import Any, Mapping, Sequence

from ..kilnbed_welford_stat.service import KilnBedWelfordAnalyzer
from .contracts import PackedKilnCycle, PackedRoastBatch


def _normalize_cycle_inputs(
    raw_cycle: Mapping[str, Any],
) -> tuple[str, tuple[tuple[float, float, float], ...], tuple[int, ...]]:
    bid = str(raw_cycle.get("batch_id", "CYCLE-ANON"))
    seq_in = raw_cycle.get("bed_sequence") or [[680.0, 20.0, 14.0]]
    seq = tuple((float(r[0]), float(r[1]), float(r[2])) for r in seq_in)
    raw_mask = raw_cycle.get("valid_mask")
    if raw_mask is None:
        mask = tuple(1 for _ in seq)
    else:
        if len(raw_mask) != len(seq):
            raise ValueError(f"ROAST_MASK_LEN_MISMATCH:{bid}")
        mask = tuple(1 if int(m) != 0 else 0 for m in raw_mask)
    return bid, seq, mask


def pack_roast_cycles(
    raw_cycles: Sequence[Mapping[str, Any]],
    eps: float = 1e-8,
    pad_len_override: int | None = None,
) -> PackedRoastBatch:
    if not raw_cycles:
        return PackedRoastBatch(batch_size=0, max_cycle_len=0, cycles=(), status_code="EMPTY_ROAST_BATCH")

    parsed = [_normalize_cycle_inputs(item) for item in raw_cycles]
    max_len = max(len(seq) for _, seq, _ in parsed)
    if pad_len_override is not None:
        max_len = max(max_len, int(pad_len_override))

    analyzer = KilnBedWelfordAnalyzer(eps=eps)
    packed_cycles: list[PackedKilnCycle] = []

    for bid, seq, mask in parsed:
        pad_needed = max_len - len(seq)
        padded_seq = seq + ((0.0, 0.0, 0.0),) * pad_needed
        padded_mask = mask + (0,) * pad_needed
        # Crucially analyze strictly per cycle using padded_mask so batch neighbors never interfere
        stat_vec = analyzer.analyze_cycle(bid, padded_seq, padded_mask)
        ch_means = (
            stat_vec.summaries[0].mean,
            stat_vec.summaries[1].mean,
            stat_vec.summaries[2].mean,
        )
        packed_cycles.append(
            PackedKilnCycle(
                batch_id=bid,
                valid_steps=stat_vec.active_steps,
                padded_length=max_len,
                padded_sequence=padded_seq,
                padded_mask=padded_mask,
                masked_z_sequence=stat_vec.standardized_series,
                pooled_mean_z=stat_vec.mean_z_vector,
                channel_means=ch_means,
            )
        )

    return PackedRoastBatch(
        batch_size=len(packed_cycles),
        max_cycle_len=max_len,
        cycles=tuple(packed_cycles),
        status_code="OK",
    )


class RoastBatchPacker:
    """Facade for packing variable-length kiln cycles and verifying batch invariance."""

    def __init__(self, eps: float = 1e-8) -> None:
        self.eps = eps

    def pack_single(self, cycle: Mapping[str, Any], pad_to: int | None = None) -> PackedKilnCycle:
        batch = pack_roast_cycles([cycle], eps=self.eps, pad_len_override=pad_to)
        return batch.cycles[0]

    def pack_batch(self, cycles: Sequence[Mapping[str, Any]]) -> PackedRoastBatch:
        return pack_roast_cycles(cycles, eps=self.eps)

    def max_packing_deviation(self, single_cycle: PackedKilnCycle, batched_cycle: PackedKilnCycle) -> float:
        limit = min(len(single_cycle.masked_z_sequence), len(batched_cycle.masked_z_sequence))
        worst = 0.0
        for idx in range(limit):
            if single_cycle.padded_mask[idx] == 0:
                continue
            for ch in range(3):
                d = abs(single_cycle.masked_z_sequence[idx][ch] - batched_cycle.masked_z_sequence[idx][ch])
                if d > worst:
                    worst = d
        for ch in range(3):
            md = abs(single_cycle.channel_means[ch] - batched_cycle.channel_means[ch])
            if md > worst:
                worst = md
        return worst

    def compute_cycle_envelope(self, cycle: PackedKilnCycle) -> dict[str, Any]:
        active_rows = [
            row for row, flag in zip(cycle.padded_sequence, cycle.padded_mask) if flag == 1
        ]
        if not active_rows:
            return {
                "batch_id": cycle.batch_id,
                "active_steps": 0,
                "min_dp_pa": 0.0,
                "max_dp_pa": 0.0,
                "dp_span_pa": 0.0,
            }
        dps = [r[0] for r in active_rows]
        temps = [r[1] for r in active_rows]
        dews = [r[2] for r in active_rows]
        return {
            "batch_id": cycle.batch_id,
            "active_steps": len(active_rows),
            "min_dp_pa": min(dps),
            "max_dp_pa": max(dps),
            "dp_span_pa": max(dps) - min(dps),
            "mean_temp_c": sum(temps) / len(temps),
            "mean_dew_c": sum(dews) / len(dews),
        }

    def verify_padding_isolation(
        self,
        cycle: Mapping[str, Any],
        extra_pad_steps: int = 8,
    ) -> tuple[bool, float]:
        base = self.pack_single(cycle)
        seq = list(cycle.get("bed_sequence") or [[680.0, 20.0, 14.0]])
        mask = list(cycle.get("valid_mask") or [1] * len(seq))
        sentinel_seq = seq + [[99999.0, -500.0, 888.0]] * extra_pad_steps
        sentinel_mask = mask + [0] * extra_pad_steps
        padded = self.pack_single(
            {
                "batch_id": cycle.get("batch_id", "CYCLE-ANON"),
                "bed_sequence": sentinel_seq,
                "valid_mask": sentinel_mask,
            }
        )
        drift = self.max_packing_deviation(base, padded)
        return drift < 1e-9, drift

    def batch_envelope_summary(self, batch: PackedRoastBatch) -> dict[str, Any]:
        if not batch.cycles:
            return {"batch_size": 0, "max_dp_span_pa": 0.0, "total_valid_steps": 0}
        envelopes = [self.compute_cycle_envelope(c) for c in batch.cycles]
        total_steps = sum(int(e["active_steps"]) for e in envelopes)
        max_span = max(float(e["dp_span_pa"]) for e in envelopes)
        return {
            "batch_size": batch.batch_size,
            "max_cycle_len": batch.max_cycle_len,
            "total_valid_steps": total_steps,
            "max_dp_span_pa": max_span,
            "per_cycle": envelopes,
        }

    def split_and_repack(
        self,
        cycles: Sequence[Mapping[str, Any]],
        chunk_size: int = 2,
    ) -> list[PackedRoastBatch]:
        if chunk_size <= 0:
            raise ValueError("INVALID_CHUNK_SIZE: must be > 0")
        chunks: list[PackedRoastBatch] = []
        for idx in range(0, len(cycles), chunk_size):
            chunks.append(self.pack_batch(cycles[idx : idx + chunk_size]))
        return chunks
