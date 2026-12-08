"""PSI drift measurement, ECE verification, and empty positive bucket protection."""

from __future__ import annotations

import math
from typing import Sequence

from .contracts import DriftProbeResult, PsiBucketSummary


def compute_population_stability_index(
    baseline_values: Sequence[float],
    current_values: Sequence[float],
    edges: Sequence[float],
) -> tuple[float, tuple[PsiBucketSummary, ...]]:
    if not baseline_values or not current_values:
        return 0.0, ()
    n_buckets = len(edges) + 1
    base_counts = [0] * n_buckets
    curr_counts = [0] * n_buckets

    def _bucket_idx(val: float) -> int:
        for idx, edge in enumerate(edges):
            if val < edge:
                return idx
        return len(edges)

    for v in baseline_values:
        base_counts[_bucket_idx(float(v))] += 1
    for v in current_values:
        curr_counts[_bucket_idx(float(v))] += 1

    n_base = len(baseline_values)
    n_curr = len(current_values)
    eps = 1e-6
    total_psi = 0.0
    summaries: list[PsiBucketSummary] = []
    for idx in range(n_buckets):
        b_ratio = max(eps, base_counts[idx] / n_base)
        c_ratio = max(eps, curr_counts[idx] / n_curr)
        psi_b = (c_ratio - b_ratio) * math.log(c_ratio / b_ratio)
        total_psi += psi_b
        summaries.append(
            PsiBucketSummary(
                bucket_index=idx,
                baseline_ratio=b_ratio,
                current_ratio=c_ratio,
                bucket_psi=psi_b,
            )
        )
    return total_psi, tuple(summaries)


def compute_calibration_ece(
    confidences: Sequence[float],
    outcomes: Sequence[int],
    n_bins: int = 8,
) -> float:
    if not confidences or len(confidences) != len(outcomes):
        return 0.0
    n = len(confidences)
    ece = 0.0
    for b in range(n_bins):
        lo = b / n_bins
        hi = (b + 1) / n_bins
        members = [
            i
            for i, c in enumerate(confidences)
            if (lo <= c < hi) or (b == n_bins - 1 and abs(c - 1.0) <= 1e-12)
        ]
        if not members:
            continue
        mean_c = sum(confidences[i] for i in members) / len(members)
        mean_y = sum(1.0 if int(outcomes[i]) > 0 else 0.0 for i in members) / len(members)
        ece += (len(members) / n) * abs(mean_y - mean_c)
    return ece


def compute_safe_pr_auc(scores: Sequence[float], labels: Sequence[int]) -> tuple[float, str]:
    if not scores or len(scores) != len(labels):
        return 0.0, "EMPTY_EVAL_SLICE"
    total_pos = sum(1 for y in labels if int(y) > 0)
    if total_pos == 0:
        return 0.0, "EMPTY_POSITIVE_BUCKET"
    paired = sorted(zip(scores, labels), key=lambda pair: -float(pair[0]))
    tp = 0
    fp = 0
    precisions: list[float] = []
    recalls: list[float] = []
    for _, y in paired:
        if int(y) > 0:
            tp += 1
        else:
            fp += 1
        precisions.append(tp / (tp + fp))
        recalls.append(tp / total_pos)
    auc = 0.0
    prev_r = 0.0
    for p, r in zip(precisions, recalls):
        auc += p * (r - prev_r)
        prev_r = r
    return auc, "OK"


class MaltDriftProbe:
    """Evaluates kiln feature distribution drift and empty-positive-safe calibration."""

    def __init__(self, n_bins: int = 8) -> None:
        self.n_bins = n_bins

    def probe(
        self,
        baseline_moisture: Sequence[float],
        current_moisture: Sequence[float],
        edges: Sequence[float],
        uncalibrated_probs: Sequence[float],
        calibrated_probs: Sequence[float],
        labels: Sequence[int],
    ) -> DriftProbeResult:
        psi, buckets = compute_population_stability_index(baseline_moisture, current_moisture, edges)
        if psi >= 0.25:
            severity = "HIGH_DRIFT"
        elif psi >= 0.10:
            severity = "MODERATE_DRIFT"
        else:
            severity = "STABLE"

        pr_auc, pr_status = compute_safe_pr_auc(calibrated_probs, labels)
        ece_raw = compute_calibration_ece(uncalibrated_probs, labels, n_bins=self.n_bins)
        ece_cal = compute_calibration_ece(calibrated_probs, labels, n_bins=self.n_bins)
        pos_cnt = sum(1 for y in labels if int(y) > 0)

        return DriftProbeResult(
            psi_score=psi,
            drift_severity=severity,
            positive_count=pos_cnt,
            total_count=len(labels),
            pr_auc_proxy=pr_auc,
            ece_uncalibrated=ece_raw,
            ece_calibrated=ece_cal,
            status_code=pr_status,
            buckets=buckets,
        )

    @staticmethod
    def compute_ks_distance(baseline_values: Sequence[float], current_values: Sequence[float]) -> float:
        if not baseline_values or not current_values:
            return 0.0
        a = sorted(float(x) for x in baseline_values)
        b = sorted(float(x) for x in current_values)
        points = sorted(set(a) | set(b))
        na, nb = len(a), len(b)
        ia = ib = 0
        max_diff = 0.0
        for pt in points:
            while ia < na and a[ia] <= pt:
                ia += 1
            while ib < nb and b[ib] <= pt:
                ib += 1
            diff = abs(ia / na - ib / nb)
            if diff > max_diff:
                max_diff = diff
        return max_diff
