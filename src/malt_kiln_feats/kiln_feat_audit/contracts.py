"""Contracts for kiln feature emission audit records and watch status."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class FrameAuditRecord:
    frame_uid: str
    batch_id: str
    epoch_id: int
    config_hash: str
    outage_tier: str
    leak_blocked_count: int
    frame_payload: dict[str, Any]
    emitted_ts: int
    ledger_mode: str


@dataclass(frozen=True)
class KilnAuditSummary:
    live_epoch_id: int
    live_config_hash: str
    in_memory_fallback: bool
    fallback_diagnostic: str
    total_frames: int
    synced_frames: int
    stale_frames: int
    subsystem_watch: tuple[dict[str, Any], ...]
    frames: tuple[FrameAuditRecord, ...]
