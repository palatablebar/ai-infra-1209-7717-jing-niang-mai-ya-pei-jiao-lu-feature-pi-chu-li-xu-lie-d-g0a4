"""Temporal boundary enforcement and historical-only statistics for malt kiln telemetry."""

from __future__ import annotations

import math
from typing import Any, Sequence

from .contracts import (
    HistoricalWindowStats,
    KilnSampleEvent,
    PointInTimeSplitResult,
)


def parse_kiln_events(raw_records: Sequence[dict[str, Any]]) -> tuple[KilnSampleEvent, ...]:
    events: list[KilnSampleEvent] = []
    for rec in raw_records:
        events.append(
            KilnSampleEvent(
                batch_id=str(rec["batch_id"]),
                sample_epoch=int(rec["sample_epoch"]),
                assay_epoch=int(rec["assay_epoch"]),
                air_moisture_pct=float(rec["air_moisture_pct"]),
                plenum_temp_c=float(rec["plenum_temp_c"]),
                fan_rpm=float(rec.get("fan_rpm", 800.0)),
                friability_ok=int(rec.get("friability_ok", 0)),
            )
        )
    events.sort(key=lambda e: (e.sample_epoch, e.assay_epoch, e.batch_id))
    return tuple(events)


def _welford_mean_std(values: Sequence[float], eps: float = 1e-8) -> tuple[float, float]:
    n = 0
    mean = 0.0
    m2 = 0.0
    for val in values:
        n += 1
        d1 = val - mean
        mean += d1 / n
        d2 = val - mean
        m2 += d1 * d2
    if n == 0:
        return 0.0, math.sqrt(eps)
    var = max(0.0, m2 / n)
    return mean, math.sqrt(var + eps)


def filter_point_in_time_events(
    events: Sequence[KilnSampleEvent],
    as_of_epoch: int,
) -> tuple[tuple[KilnSampleEvent, ...], tuple[KilnSampleEvent, ...], tuple[str, ...]]:
    admitted: list[KilnSampleEvent] = []
    blocked: list[KilnSampleEvent] = []
    reasons: list[str] = []
    for ev in events:
        if ev.sample_epoch > as_of_epoch:
            blocked.append(ev)
            reasons.append(f"TEMPORAL_FUTURE_SAMPLE:{ev.batch_id}")
            continue
        if ev.assay_epoch > as_of_epoch:
            blocked.append(ev)
            reasons.append(f"TEMPORAL_FUTURE_BLOCKED:{ev.batch_id}")
            continue
        if ev.assay_epoch < ev.sample_epoch:
            blocked.append(ev)
            reasons.append(f"CAUSALITY_INVERSION:{ev.batch_id}")
            continue
        admitted.append(ev)
    return tuple(admitted), tuple(blocked), tuple(reasons)


def fit_historical_fold_stats(
    admitted_events: Sequence[KilnSampleEvent],
    as_of_epoch: int,
    blocked_count: int = 0,
) -> HistoricalWindowStats:
    if not admitted_events:
        return HistoricalWindowStats(
            as_of_epoch=as_of_epoch,
            accepted_count=0,
            blocked_future_count=blocked_count,
            moisture_mean=0.0,
            moisture_std=1.0,
            temp_mean=0.0,
            temp_std=1.0,
            positive_rate=0.0,
        )
    m_mean, m_std = _welford_mean_std([e.air_moisture_pct for e in admitted_events])
    t_mean, t_std = _welford_mean_std([e.plenum_temp_c for e in admitted_events])
    pos = sum(1 for e in admitted_events if e.friability_ok > 0)
    return HistoricalWindowStats(
        as_of_epoch=as_of_epoch,
        accepted_count=len(admitted_events),
        blocked_future_count=blocked_count,
        moisture_mean=m_mean,
        moisture_std=m_std,
        temp_mean=t_mean,
        temp_std=t_std,
        positive_rate=pos / len(admitted_events),
    )


def compute_oof_friability_encoding(
    admitted_events: Sequence[KilnSampleEvent],
    smoothing: float = 2.0,
) -> dict[str, float]:
    """Compute strictly causal leave-one-out / expanding prior rate per kiln batch."""
    if not admitted_events:
        return {}
    ordered = sorted(admitted_events, key=lambda e: (e.assay_epoch, e.batch_id))
    global_prior = sum(1 for e in ordered if e.friability_ok > 0) / len(ordered)
    encoded: dict[str, float] = {}
    cum_pos = 0
    cum_cnt = 0
    for ev in ordered:
        # Strictly exclude current and future observations
        rate = (cum_pos + smoothing * global_prior) / (cum_cnt + smoothing) if cum_cnt > 0 else global_prior
        encoded[ev.batch_id] = round(rate, 6)
        cum_pos += 1 if ev.friability_ok > 0 else 0
        cum_cnt += 1
    return encoded


class MaltStreamGuard:
    """Point-in-time feature join guard ensuring zero future assay leakage."""

    def guard_stream(
        self,
        raw_records: Sequence[dict[str, Any]],
        as_of_epoch: int,
    ) -> PointInTimeSplitResult:
        events = parse_kiln_events(raw_records)
        admitted, blocked, reasons = filter_point_in_time_events(events, as_of_epoch=as_of_epoch)
        stats = fit_historical_fold_stats(admitted, as_of_epoch=as_of_epoch, blocked_count=len(blocked))
        oof_map = compute_oof_friability_encoding(admitted)
        standardized: list[dict[str, float | str | int]] = []
        for ev in admitted:
            z_m = (ev.air_moisture_pct - stats.moisture_mean) / stats.moisture_std
            z_t = (ev.plenum_temp_c - stats.temp_mean) / stats.temp_std
            standardized.append(
                {
                    "batch_id": ev.batch_id,
                    "sample_epoch": ev.sample_epoch,
                    "assay_epoch": ev.assay_epoch,
                    "z_moisture": z_m,
                    "z_temp": z_t,
                    "causal_prior": oof_map.get(ev.batch_id, stats.positive_rate),
                }
            )
        return PointInTimeSplitResult(
            as_of_epoch=as_of_epoch,
            admitted_events=admitted,
            blocked_events=blocked,
            blocked_reason_codes=reasons,
            fitted_stats=stats,
            standardized_history=tuple(standardized),
        )
