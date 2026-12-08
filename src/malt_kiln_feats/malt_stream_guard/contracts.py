"""Contracts for point-in-time malt kiln event filtering and leakage-free fitting."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class KilnSampleEvent:
    batch_id: str
    sample_epoch: int
    assay_epoch: int
    air_moisture_pct: float
    plenum_temp_c: float
    fan_rpm: float
    friability_ok: int


@dataclass(frozen=True)
class HistoricalWindowStats:
    as_of_epoch: int
    accepted_count: int
    blocked_future_count: int
    moisture_mean: float
    moisture_std: float
    temp_mean: float
    temp_std: float
    positive_rate: float


@dataclass(frozen=True)
class PointInTimeSplitResult:
    as_of_epoch: int
    admitted_events: tuple[KilnSampleEvent, ...]
    blocked_events: tuple[KilnSampleEvent, ...]
    blocked_reason_codes: tuple[str, ...]
    fitted_stats: HistoricalWindowStats
    standardized_history: tuple[dict[str, float | str | int], ...]
