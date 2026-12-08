"""Contracts for same-furnace cohort version pinning and version-neutral common features."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from ..malt_contract_vault.contracts import KilnContractSpec

#: Pin established from the live contract at the cohort's first observed message.
PIN_FIRST_MESSAGE_LIVE = "FIRST_MESSAGE_LIVE"
#: Pin explicitly opened by an operator / replay / reconciliation job.
PIN_EXPLICIT_OPEN = "EXPLICIT_OPEN"
#: Pin reloaded from the SQLite cohort pin table after a process restart.
PIN_REOPENED_LEDGER = "REOPENED_LEDGER"
#: Pin forced to a specific historical epoch for audit replay.
PIN_REPLAY = "REPLAY_EPOCH"

PIN_SOURCES: tuple[str, ...] = (
    PIN_FIRST_MESSAGE_LIVE,
    PIN_EXPLICIT_OPEN,
    PIN_REOPENED_LEDGER,
    PIN_REPLAY,
)


class CohortPinImmutableError(RuntimeError):
    """Raised when an existing cohort pin is asked to bind to a different contract."""

    def __init__(self, cohort_key: str, existing_epoch: int, requested_epoch: int) -> None:
        self.code = "COHORT_PIN_IMMUTABLE"
        self.cohort_key = cohort_key
        self.existing_epoch = existing_epoch
        self.requested_epoch = requested_epoch
        super().__init__(
            f"COHORT_PIN_IMMUTABLE: cohort={cohort_key} pinned epoch={existing_epoch}, "
            f"refuse rebind to epoch={requested_epoch}"
        )


class CutoverVersionMismatchError(RuntimeError):
    """Raised when feature framing and damper fallback resolve different snapshots."""

    def __init__(self, frame_hash: str, damper_hash: str) -> None:
        self.code = "CUTOVER_VERSION_MISMATCH"
        self.frame_hash = frame_hash
        self.damper_hash = damper_hash
        super().__init__(
            f"CUTOVER_VERSION_MISMATCH: feature_frame={frame_hash}, damper_mux={damper_hash}"
        )


@dataclass(frozen=True)
class CanonicalCommonFeatures:
    """Version-independent physical common features for one moisture report.

    The values here are produced by the fixed SPEC v1->v2 physical conversions and
    never depend on the active contract bin edges or fallback parameters. Two
    reports carrying the same physical moisture/temperature/airflow therefore
    always share ``canonical_signature`` no matter which contract version grades
    them.
    """

    cohort_key: str
    furnace_id: str
    message_id: str
    source_schema: str
    moisture_wet_pct: float
    moisture_dry_ratio: float
    plenum_kelvin: float
    airflow_cfm: float
    canonical_signature: str

    def as_dict(self) -> dict[str, Any]:
        return {
            "cohort_key": self.cohort_key,
            "furnace_id": self.furnace_id,
            "message_id": self.message_id,
            "source_schema": self.source_schema,
            "moisture_wet_pct": round(self.moisture_wet_pct, 6),
            "moisture_dry_ratio": round(self.moisture_dry_ratio, 9),
            "plenum_kelvin": round(self.plenum_kelvin, 6),
            "airflow_cfm": round(self.airflow_cfm, 4),
            "canonical_signature": self.canonical_signature,
        }


@dataclass(frozen=True)
class CohortVersionPin:
    """Immutable binding of one furnace cohort (炉批) to one exact contract snapshot."""

    cohort_key: str
    epoch_id: int
    config_hash: str
    schema_version: str
    pin_source: str
    pinned_ts: int
    contract: KilnContractSpec
    first_frame_uid: str | None = None

    def as_dict(self) -> dict[str, Any]:
        return {
            "cohort_key": self.cohort_key,
            "epoch_id": self.epoch_id,
            "config_hash": self.config_hash,
            "schema_version": self.schema_version,
            "pin_source": self.pin_source,
            "pinned_ts": self.pinned_ts,
            "first_frame_uid": self.first_frame_uid,
        }


@dataclass(frozen=True)
class CutoverBatchResult:
    """Outcome of a streaming 1000-message cutover batch."""

    total: int
    frames: tuple[dict[str, Any], ...] = field(default_factory=tuple)
    cohort_keys: tuple[str, ...] = ()
    pins: tuple[dict[str, Any], ...] = ()
    elapsed_ms: float = 0.0
    ledger_mode: str = "SQLITE_WAL"
    persisted: bool = True

    def summary(self) -> dict[str, Any]:
        return {
            "total": self.total,
            "emitted": len(self.frames),
            "cohort_count": len(self.cohort_keys),
            "cohort_keys": list(self.cohort_keys),
            "pins": list(self.pins),
            "elapsed_ms": round(self.elapsed_ms, 3),
            "ledger_mode": self.ledger_mode,
            "persisted": self.persisted,
        }
