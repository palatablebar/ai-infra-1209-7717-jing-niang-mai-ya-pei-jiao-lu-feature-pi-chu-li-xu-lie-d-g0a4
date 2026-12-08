"""Contracts for masked roast batch packing and single-vs-batch invariance checks."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class PackedKilnCycle:
    batch_id: str
    valid_steps: int
    padded_length: int
    padded_sequence: tuple[tuple[float, float, float], ...]
    padded_mask: tuple[int, ...]
    masked_z_sequence: tuple[tuple[float, float, float], ...]
    pooled_mean_z: tuple[float, float, float]
    channel_means: tuple[float, float, float]


@dataclass(frozen=True)
class PackedRoastBatch:
    batch_size: int
    max_cycle_len: int
    cycles: tuple[PackedKilnCycle, ...]
    status_code: str
