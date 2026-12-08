"""Contracts for malt kiln feature drift detection and calibration error probing."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class PsiBucketSummary:
    bucket_index: int
    baseline_ratio: float
    current_ratio: float
    bucket_psi: float


@dataclass(frozen=True)
class DriftProbeResult:
    psi_score: float
    drift_severity: str
    positive_count: int
    total_count: int
    pr_auc_proxy: float
    ece_uncalibrated: float
    ece_calibrated: float
    status_code: str
    buckets: tuple[PsiBucketSummary, ...]
