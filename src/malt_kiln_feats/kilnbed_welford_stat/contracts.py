"""Contracts for kiln bed differential pressure and exhaust Welford statistics."""

from __future__ import annotations

from dataclasses import dataclass

BED_SENSOR_NAMES: tuple[str, ...] = ("bed_dp_pa", "exhaust_dewpoint_c", "burner_delta_t")


@dataclass(frozen=True)
class BedChannelSummary:
    sensor_name: str
    sample_count: int
    mean: float
    variance: float
    std: float
    flat_reading: bool


@dataclass(frozen=True)
class KilnBedStatVector:
    batch_id: str
    summaries: tuple[BedChannelSummary, ...]
    standardized_series: tuple[tuple[float, float, float], ...]
    mean_z_vector: tuple[float, float, float]
    active_steps: int
    notes: tuple[str, ...]
