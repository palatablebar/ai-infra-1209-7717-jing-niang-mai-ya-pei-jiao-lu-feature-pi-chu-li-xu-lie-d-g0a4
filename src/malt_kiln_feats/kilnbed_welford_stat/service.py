"""Numerically stable Welford statistics for high-offset pressure and zero-variance traces."""

from __future__ import annotations

import math
from decimal import Decimal, getcontext
from typing import Sequence

from .contracts import BED_SENSOR_NAMES, BedChannelSummary, KilnBedStatVector


def welford_single_channel(
    series: Sequence[float],
    sensor_name: str,
    eps: float = 1e-8,
) -> BedChannelSummary:
    if eps <= 0.0:
        raise ValueError("INVALID_EPS: eps must be > 0")
    cnt = 0
    avg = 0.0
    m2 = 0.0
    for item in series:
        val = float(item)
        if not math.isfinite(val):
            raise ValueError(f"NON_FINITE_SENSOR_SAMPLE: {sensor_name}={item}")
        cnt += 1
        d_prev = val - avg
        avg += d_prev / cnt
        d_curr = val - avg
        m2 += d_prev * d_curr
    if cnt == 0:
        return BedChannelSummary(sensor_name, 0, 0.0, 0.0, math.sqrt(eps), True)
    var = max(0.0, m2 / cnt)
    flat = var <= 1e-18
    std = math.sqrt(var + eps)
    return BedChannelSummary(sensor_name, cnt, avg, var, std, flat)


def decimal_variance_oracle(series: Sequence[float]) -> float:
    """High-precision Decimal variance reference for numerical stability checks."""
    if not series:
        return 0.0
    getcontext().prec = 64
    vals = [Decimal(str(x)) for x in series]
    n = Decimal(len(vals))
    mu = sum(vals) / n
    sq = sum((v - mu) * (v - mu) for v in vals)
    return float(sq / n)


def merge_welford_channels(
    left: BedChannelSummary,
    right: BedChannelSummary,
    eps: float = 1e-8,
) -> BedChannelSummary:
    """Chan's parallel Welford merge combining two independent sensor chunks stably."""
    if left.sample_count == 0:
        return right
    if right.sample_count == 0:
        return left
    n_total = left.sample_count + right.sample_count
    delta = right.mean - left.mean
    merged_mean = left.mean + delta * (right.sample_count / n_total)
    left_m2 = left.variance * left.sample_count
    right_m2 = right.variance * right.sample_count
    merged_m2 = left_m2 + right_m2 + (delta * delta) * (left.sample_count * right.sample_count / n_total)
    merged_var = max(0.0, merged_m2 / n_total)
    flat = merged_var <= 1e-18
    return BedChannelSummary(
        sensor_name=left.sensor_name,
        sample_count=n_total,
        mean=merged_mean,
        variance=merged_var,
        std=math.sqrt(merged_var + eps),
        flat_reading=flat,
    )


class KilnBedWelfordAnalyzer:
    """Computes masked per-cycle Welford statistics for kiln bed telemetry."""

    def __init__(self, eps: float = 1e-8) -> None:
        self.eps = eps

    def summarize_channel(self, values: Sequence[float], sensor_name: str = "bed_dp_pa") -> BedChannelSummary:
        return welford_single_channel(values, sensor_name=sensor_name, eps=self.eps)

    def merge_summaries(self, left: BedChannelSummary, right: BedChannelSummary) -> BedChannelSummary:
        return merge_welford_channels(left, right, eps=self.eps)

    def detect_step_spikes(
        self,
        stat_vec: KilnBedStatVector,
        z_threshold: float = 3.0,
    ) -> list[dict[str, float | int | str]]:
        spikes: list[dict[str, float | int | str]] = []
        for step_idx, z_row in enumerate(stat_vec.standardized_series):
            for ch_idx, z_val in enumerate(z_row):
                if abs(z_val) >= z_threshold:
                    spikes.append(
                        {
                            "step_index": step_idx,
                            "sensor": BED_SENSOR_NAMES[ch_idx],
                            "z_score": z_val,
                        }
                    )
        return spikes

    def compute_channel_gradients(self, values: Sequence[float], sensor_name: str = "bed_dp_pa") -> tuple[float, ...]:
        st = self.summarize_channel(values, sensor_name=sensor_name)
        n = st.sample_count
        if n == 0:
            return ()
        if st.flat_reading:
            return tuple(0.0 for _ in range(n))
        inv_s = 1.0 / st.std
        inv_v = 1.0 / (st.variance + self.eps)
        return tuple(
            inv_s * ((1.0 - 1.0 / n) - ((float(v) - st.mean) ** 2) * inv_v / n)
            for v in values
        )

    def analyze_cycle(
        self,
        batch_id: str,
        bed_sequence: Sequence[Sequence[float]],
        valid_mask: Sequence[int],
    ) -> KilnBedStatVector:
        if len(bed_sequence) != len(valid_mask):
            raise ValueError("BED_MASK_MISMATCH: sequence and valid_mask length differ")
        active_rows = [
            row for row, flag in zip(bed_sequence, valid_mask) if int(flag) == 1
        ]
        notes: list[str] = []
        if not active_rows:
            notes.append("NO_ACTIVE_BED_STEPS")
            empty_sums = tuple(
                welford_single_channel([], name, eps=self.eps) for name in BED_SENSOR_NAMES
            )
            zeros = tuple((0.0, 0.0, 0.0) for _ in bed_sequence)
            return KilnBedStatVector(batch_id, empty_sums, zeros, (0.0, 0.0, 0.0), 0, tuple(notes))

        summaries: list[BedChannelSummary] = []
        for ch_idx, ch_name in enumerate(BED_SENSOR_NAMES):
            col = [float(r[ch_idx]) for r in active_rows]
            summary = welford_single_channel(col, ch_name, eps=self.eps)
            if summary.flat_reading:
                notes.append(f"FLAT_SENSOR_CHANNEL:{ch_name}")
            summaries.append(summary)

        z_series: list[tuple[float, float, float]] = []
        z_acc = [0.0, 0.0, 0.0]
        for row, flag in zip(bed_sequence, valid_mask):
            if int(flag) != 1:
                z_series.append((0.0, 0.0, 0.0))
                continue
            z_vals: list[float] = []
            for ch_idx in range(3):
                s = summaries[ch_idx]
                z = 0.0 if s.flat_reading else (float(row[ch_idx]) - s.mean) / s.std
                z_vals.append(z)
                z_acc[ch_idx] += z
            z_series.append((z_vals[0], z_vals[1], z_vals[2]))

        n_active = len(active_rows)
        mean_z = (z_acc[0] / n_active, z_acc[1] / n_active, z_acc[2] / n_active)
        return KilnBedStatVector(
            batch_id=batch_id,
            summaries=tuple(summaries),
            standardized_series=tuple(z_series),
            mean_z_vector=mean_z,
            active_steps=n_active,
            notes=tuple(notes),
        )
