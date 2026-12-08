"""Same-furnace version cutover: cohort pinning, canonical common features, and one-snapshot framing.

The module solves the 焦香麦芽换版 cutover dilemma with three mechanisms:

1. **Version-neutral common features** (:func:`canonicalize_message`): every moisture
   report is canonicalized with the fixed SPEC physical conversions (wet-basis % ->
   dry-basis ratio, Celsius -> Kelvin, rpm -> cfm with gamma=2.85). Equal physical
   values therefore produce the same ``canonical_signature`` before/after a contract
   switch and across v1/v2 wire schemas.
2. **Cohort-level immutable version pins** (:class:`CutoverPinRegistry`): each furnace
   batch (同炉批) binds to exactly one immutable :class:`KilnContractSpec` when its first
   message arrives (or when explicitly opened). A global upgrade/rollback changes only
   the *live* pointer; an already pinned old furnace batch keeps its grading/reconciliation
   caliber while a brand-new batch opened after cutover immediately uses the new version.
3. **One snapshot per frame** (:class:`CutoverFrameEngine`): the moisture bins and the
   damper three-tier fallback both receive the same pinned contract object, so feature
   frames and 风门兜底 can never disagree on the adopted version during concurrent
   upgrade/rollback. Frames are appended (never updated) to the audit ledger and carry the
   exact ``epoch_id``/``config_hash`` actually used.
"""

from __future__ import annotations

import hashlib
import itertools
import json
import threading
import time
from bisect import bisect_right
from dataclasses import replace
from typing import Any, Mapping, Sequence

from ..damper_outage_mux import DamperOutageMux
from ..kiln_ledger_store import (
    ContractEpochNotFound,
    KilnLedgerStore,
)
from ..malt_contract_vault.contracts import KilnContractSpec
from ..malt_contract_vault.service import MaltContractVault
from ..roast_batch_packer import RoastBatchPacker
from .contracts import (
    PIN_EXPLICIT_OPEN,
    PIN_FIRST_MESSAGE_LIVE,
    PIN_REOPENED_LEDGER,
    PIN_REPLAY,
    CohortVersionPin,
    CutoverBatchResult,
    CutoverVersionMismatchError,
    CanonicalCommonFeatures,
    CohortPinImmutableError,
)

CANONICAL_GAMMA = 2.85
KELVIN_OFFSET = 273.15
DEFAULT_WET_PCT = 4.5
DEFAULT_TEMP_C = 78.0
DEFAULT_FAN_RPM_V1 = 820.0
DEFAULT_FAN_RPM_V2 = 800.0

_COHORT_KEY_ALIASES = (
    "cohort_id",
    "cohort_key",
    "furnace_batch_id",
    "kiln_batch_id",
    "roast_batch_id",
    "campaign_id",
    "batch_id",
)
_FURNACE_ID_ALIASES = ("kiln_id", "furnace_id", "kiln_no", "furnace_no", "kiln_zone")
_MESSAGE_ID_ALIASES = (
    "msg_id",
    "message_id",
    "report_id",
    "packet_id",
    "record_id",
    "telemetry_id",
)
_EMITTED_TS_ALIASES = (
    "emitted_ts",
    "event_epoch",
    "msg_epoch",
    "sample_epoch",
    "timestamp",
    "ts",
    "current_epoch",
)


def _first_present(record: Mapping[str, Any], keys: Sequence[str], default: str) -> str:
    for key in keys:
        value = record.get(key)
        if value is not None and str(value) != "":
            return str(value)
    return default


def _to_epoch(value: Any, default: int) -> int:
    if value is None:
        return default
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, (int, float)):
        return int(value)
    text = str(value).strip()
    try:
        return int(float(text))
    except (TypeError, ValueError):
        return default


def resolve_emitted_ts(record: Mapping[str, Any], fallback: int) -> int:
    for key in _EMITTED_TS_ALIASES:
        value = record.get(key)
        if value is not None:
            return _to_epoch(value, fallback)
    return int(fallback)


def immutable_contract_snapshot(contract: KilnContractSpec) -> KilnContractSpec:
    """Return a frozen-shape snapshot with a private deep-copied priors mapping."""
    return replace(
        contract,
        variety_priors={
            str(k): {str(pk): float(pv) for pk, pv in dict(v).items()}
            for k, v in contract.variety_priors.items()
        },
    )


def canonicalize_message(record: Mapping[str, Any], seq: int = 0) -> CanonicalCommonFeatures:
    """Project any v1/v2 moisture report onto version-independent physical features.

    The conversion math is fixed by ``docs/SPEC.md`` and deliberately reads no contract
    edges or policy parameters, so the same physical report canonicalizes identically
    under every contract epoch.
    """
    cohort_key = _first_present(record, _COHORT_KEY_ALIASES, "COHORT-DEFAULT")
    furnace_id = _first_present(record, _FURNACE_ID_ALIASES, "KILN-DEFAULT")
    message_id = _first_present(
        record, _MESSAGE_ID_ALIASES, f"{cohort_key}:SEQ{seq:06d}"
    )
    schema_tag = str(record.get("schema_tag") or record.get("schema_version") or "").strip()

    if record.get("dry_basis_ratio") is not None:
        dry_ratio = max(0.001, min(0.5, float(record["dry_basis_ratio"])))
        wet_frac = dry_ratio / (1.0 + dry_ratio)
        if record.get("plenum_kelvin") is not None:
            plenum_kelvin = max(250.0, float(record["plenum_kelvin"]))
        elif record.get("plenum_temp_c") is not None:
            plenum_kelvin = float(record["plenum_temp_c"]) + KELVIN_OFFSET
        else:
            plenum_kelvin = DEFAULT_TEMP_C + KELVIN_OFFSET
        if record.get("airflow_cfm") is not None:
            airflow_cfm = float(record["airflow_cfm"])
        else:
            airflow_cfm = float(record.get("fan_rpm", DEFAULT_FAN_RPM_V2)) * CANONICAL_GAMMA
        source_schema = schema_tag or "v2_kiln_drybasis"
    else:
        wet_raw = float(
            record.get(
                "air_moisture_pct",
                record.get("moisture_pct", record.get("moisture_wet_pct", DEFAULT_WET_PCT)),
            )
        )
        # Percent values (>1) are expressed as 0..100; fractions stay 0..1.
        wet_frac = max(0.001, min(0.45, wet_raw / 100.0 if wet_raw > 1.0 else wet_raw))
        dry_ratio = wet_frac / (1.0 - wet_frac)
        temp_c = float(
            record.get("plenum_temp_c", record.get("temp_c", record.get("plenum_temp", DEFAULT_TEMP_C)))
        )
        plenum_kelvin = temp_c + KELVIN_OFFSET
        fan_rpm = float(record.get("fan_rpm", record.get("fan_speed_rpm", DEFAULT_FAN_RPM_V1)))
        airflow_cfm = (
            float(record["airflow_cfm"])
            if record.get("airflow_cfm") is not None
            else fan_rpm * CANONICAL_GAMMA
        )
        source_schema = schema_tag or "v1_kiln_legacy"

    moisture_wet_pct = wet_frac * 100.0
    signature_source = json.dumps(
        [round(dry_ratio, 9), round(plenum_kelvin, 6), round(airflow_cfm, 4)],
        sort_keys=True,
        separators=(",", ":"),
    )
    canonical_signature = hashlib.sha256(signature_source.encode("utf-8")).hexdigest()[:16]

    return CanonicalCommonFeatures(
        cohort_key=cohort_key,
        furnace_id=furnace_id,
        message_id=message_id,
        source_schema=source_schema,
        moisture_wet_pct=moisture_wet_pct,
        moisture_dry_ratio=dry_ratio,
        plenum_kelvin=plenum_kelvin,
        airflow_cfm=airflow_cfm,
        canonical_signature=canonical_signature,
    )


def bin_index_for(edges: Sequence[float], value: float) -> int:
    """Bin convention shared with MoistureSchemaBridge: bisect_right over edges."""
    return bisect_right(tuple(float(e) for e in edges), float(value))


def bin_range_for(edges: Sequence[float], bin_index: int) -> tuple[float | None, float | None]:
    edges_t = tuple(float(e) for e in edges)
    if bin_index <= 0:
        return None, edges_t[0]
    if bin_index >= len(edges_t):
        return edges_t[-1], None
    return edges_t[bin_index - 1], edges_t[bin_index]


class CutoverPinRegistry:
    """Thread-safe, ledger-backed map from furnace cohort key to immutable version pin."""

    def __init__(self, store: KilnLedgerStore, vault: MaltContractVault) -> None:
        self.store = store
        self.vault = vault
        self._lock = threading.RLock()
        self._pins: dict[str, CohortVersionPin] = {}
        self._load_persisted()

    def _pin_from_row(self, row: Mapping[str, Any], source: str) -> CohortVersionPin:
        epoch_id = int(row["epoch_id"])
        contract = immutable_contract_snapshot(self.vault.contract_at_epoch(epoch_id))
        return CohortVersionPin(
            cohort_key=str(row["cohort_key"]),
            epoch_id=epoch_id,
            config_hash=str(row["config_hash"]),
            schema_version=str(row["schema_tag"]),
            pin_source=source,
            pinned_ts=int(row["pinned_ts"]),
            contract=contract,
            first_frame_uid=row.get("first_frame_uid"),
        )

    def _load_persisted(self) -> None:
        for row in self.store.list_cohort_pins():
            try:
                pin = self._pin_from_row(row, PIN_REOPENED_LEDGER)
            except ContractEpochNotFound:
                # A pin must always resolve to a preserved contract epoch; surface it
                # instead of silently re-pinning an audit cohort.
                raise
            self._pins[pin.cohort_key] = pin

    def get(self, cohort_key: str) -> CohortVersionPin | None:
        with self._lock:
            return self._pins.get(str(cohort_key))

    def list_pins(self) -> tuple[CohortVersionPin, ...]:
        with self._lock:
            return tuple(self._pins.values())

    def pins_as_dicts(self) -> list[dict[str, Any]]:
        return [pin.as_dict() for pin in self.list_pins()]

    def resolve(
        self,
        cohort_key: str,
        record: Mapping[str, Any] | None = None,
        ts: int | None = None,
        source: str = PIN_FIRST_MESSAGE_LIVE,
    ) -> CohortVersionPin:
        """Return the cohort pin, creating it from the live contract on first sight."""
        key = str(cohort_key)
        with self._lock:
            existing = self._pins.get(key)
            if existing is not None:
                return existing

            live = immutable_contract_snapshot(self.vault.current_contract())
            pinned_ts = int(
                ts
                if ts is not None
                else resolve_emitted_ts(record or {}, live.recorded_ts)
            )
            pin = CohortVersionPin(
                cohort_key=key,
                epoch_id=live.epoch_id,
                config_hash=live.config_hash,
                schema_version=live.schema_version,
                pin_source=source,
                pinned_ts=pinned_ts,
                contract=live,
            )
            row, created = self.store.insert_cohort_pin_if_absent(
                cohort_key=key,
                epoch_id=pin.epoch_id,
                config_hash=pin.config_hash,
                schema_tag=pin.schema_version,
                pin_source=pin.pin_source,
                pinned_ts=pinned_ts,
                first_frame_uid=None,
            )
            if created:
                self._pins[key] = pin
                return pin
            winner = self._pin_from_row(row, source)
            self._pins[key] = winner
            return winner

    def pin_explicit(
        self,
        cohort_key: str,
        epoch_id: int | None = None,
        ts: int | None = None,
        source: str = PIN_EXPLICIT_OPEN,
    ) -> CohortVersionPin:
        """Open/affirm a cohort pin, optionally bound to a specific historical epoch."""
        key = str(cohort_key)
        with self._lock:
            existing = self._pins.get(key)
            if epoch_id is None:
                spec = self.vault.current_contract()
            else:
                spec = self.vault.contract_at_epoch(int(epoch_id))
            spec = immutable_contract_snapshot(spec)

            if existing is not None:
                if existing.epoch_id != spec.epoch_id:
                    raise CohortPinImmutableError(key, existing.epoch_id, spec.epoch_id)
                return existing

            pinned_ts = int(ts if ts is not None else spec.recorded_ts)
            pin = CohortVersionPin(
                cohort_key=key,
                epoch_id=spec.epoch_id,
                config_hash=spec.config_hash,
                schema_version=spec.schema_version,
                pin_source=source,
                pinned_ts=pinned_ts,
                contract=spec,
            )
            row, created = self.store.insert_cohort_pin_if_absent(
                cohort_key=key,
                epoch_id=pin.epoch_id,
                config_hash=pin.config_hash,
                schema_tag=pin.schema_version,
                pin_source=pin.pin_source,
                pinned_ts=pinned_ts,
                first_frame_uid=None,
            )
            if created:
                self._pins[key] = pin
                return pin
            winner = self._pin_from_row(row, source)
            if winner.epoch_id != pin.epoch_id:
                raise CohortPinImmutableError(key, winner.epoch_id, pin.epoch_id)
            self._pins[key] = winner
            return winner

    def transient_pin(
        self, cohort_key: str, epoch_id: int
    ) -> CohortVersionPin:
        """Build a non-persisted snapshot pin for reconciliation/grade comparison."""
        spec = immutable_contract_snapshot(self.vault.contract_at_epoch(int(epoch_id)))
        return CohortVersionPin(
            cohort_key=str(cohort_key),
            epoch_id=spec.epoch_id,
            config_hash=spec.config_hash,
            schema_version=spec.schema_version,
            pin_source=PIN_REPLAY,
            pinned_ts=spec.recorded_ts,
            contract=spec,
        )


class CutoverFrameEngine:
    """Builds immutable feature frames using one pinned snapshot for every subsystem."""

    def __init__(
        self,
        registry: CutoverPinRegistry,
        mux: DamperOutageMux | None = None,
        packer: RoastBatchPacker | None = None,
    ) -> None:
        self.registry = registry
        self.mux = mux or DamperOutageMux()
        self.packer = packer or RoastBatchPacker()
        self._uid_counter = itertools.count(1)
        self.build_count = 0

    def _next_frame_uid(self, seed: Mapping[str, Any]) -> str:
        seq = next(self._uid_counter)
        raw = json.dumps(
            {"seq": seq, **dict(seed)},
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
        )
        digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:12].upper()
        return f"KCF-{digest}"

    def build_frame(
        self,
        record: Mapping[str, Any],
        *,
        cohort_key: str | None = None,
        pin: CohortVersionPin | None = None,
        emitted_ts: int | None = None,
        persist: bool = True,
        leak_blocked_count: int = 0,
    ) -> dict[str, Any]:
        canonical = canonicalize_message(record)
        key = str(cohort_key or canonical.cohort_key)

        if pin is None:
            pin = self.registry.resolve(key, record=record)
        contract = pin.contract
        ts = (
            int(emitted_ts)
            if emitted_ts is not None
            else resolve_emitted_ts(record, pin.pinned_ts)
        )

        # --- Version-specific grading derived from the pinned snapshot -------------
        moisture_bin = bin_index_for(contract.moisture_bin_edges, canonical.moisture_dry_ratio)
        kelvin_bin = bin_index_for(contract.kelvin_bin_edges, canonical.plenum_kelvin)
        m_lo, m_hi = bin_range_for(contract.moisture_bin_edges, moisture_bin)
        k_lo, k_hi = bin_range_for(contract.kelvin_bin_edges, kelvin_bin)

        # --- Damper fallback MUST consume the exact same snapshot ------------------
        muxed = self.mux.multiplex(dict(record), contract=contract)
        if muxed.config_hash != pin.config_hash:
            raise CutoverVersionMismatchError(pin.config_hash, muxed.config_hash)

        bed_means: list[float] = []
        bed_z: list[float] = []
        if record.get("bed_sequence"):
            packed_cycle = self.packer.pack_single(dict(record))
            bed_means = [round(x, 6) for x in packed_cycle.channel_means]
            bed_z = [round(x, 6) for x in packed_cycle.pooled_mean_z]

        frame_uid = self._next_frame_uid(
            {
                "cohort": key,
                "message": canonical.message_id,
                "signature": canonical.canonical_signature,
                "epoch": pin.epoch_id,
                "hash": pin.config_hash,
                "ts": ts,
            }
        )

        payload: dict[str, Any] = {
            # Identity / lineage ---------------------------------------------------
            "frame_uid": frame_uid,
            "frame_id": frame_uid,
            "message_id": canonical.message_id,
            "batch_id": str(record.get("batch_id", key)),
            "cohort_id": key,
            "cohort_key": key,
            "furnace_id": canonical.furnace_id,
            "pin_source": pin.pin_source,
            "emitted_ts": ts,
            "ledger_mode": (
                "MEMORY_FALLBACK" if self.registry.store.in_memory_fallback else "SQLITE_WAL"
            ),
            # Adopted contract version (the actually-used version) ----------------
            "epoch_id": pin.epoch_id,
            "contract_epoch_id": pin.epoch_id,
            "schema_version": pin.schema_version,
            "config_hash": pin.config_hash,
            "feature_config_hash": pin.config_hash,
            "damper_config_hash": muxed.config_hash,
            # Version-neutral common features -------------------------------------
            "common_features": canonical.as_dict(),
            "common_feature_signature": canonical.canonical_signature,
            "source_schema": canonical.source_schema,
            "dry_basis_ratio": round(canonical.moisture_dry_ratio, 6),
            "moisture_wet_pct": round(canonical.moisture_wet_pct, 6),
            "plenum_kelvin": round(canonical.plenum_kelvin, 3),
            "airflow_cfm": round(canonical.airflow_cfm, 2),
            # Versioned grading under the pinned edges ----------------------------
            "moisture_bin": moisture_bin,
            "kelvin_bin": kelvin_bin,
            "moisture_bin_range": [m_lo, m_hi],
            "kelvin_bin_range": [k_lo, k_hi],
            "moisture_bin_edges": list(contract.moisture_bin_edges),
            "kelvin_bin_edges": list(contract.kelvin_bin_edges),
            # Damper three-tier fallback under the same snapshot ------------------
            "outage_tier": muxed.tier_used,
            "fused_kelvin": round(muxed.fused_kelvin, 3),
            "fused_damper_pct": round(muxed.fused_damper_pct, 2),
            "raw_confidence": round(muxed.raw_confidence, 6),
            "calibrated_confidence": round(muxed.calibrated_confidence, 6),
            "ood_residual": round(muxed.ood_residual, 6),
            "ood_rejected": muxed.ood_rejected,
            "mux_reason": muxed.reason_code,
            # Optional kiln bed reduction ----------------------------------------
            "bed_channel_means": bed_means,
            "bed_pooled_z": bed_z,
            "leak_blocked_count": int(leak_blocked_count),
        }

        if persist:
            self.registry.store.append_frame_audit(
                frame_uid=frame_uid,
                batch_id=key,
                epoch_id=pin.epoch_id,
                config_hash=pin.config_hash,
                outage_tier=muxed.tier_used,
                leak_blocked_count=int(leak_blocked_count),
                frame_payload=payload,
                emitted_ts=ts,
            )
            self.registry.store.add_cohort_message_counts({key: 1}, ts)
        self.build_count += 1
        return payload

    def audit_row(self, frame_payload: Mapping[str, Any]) -> dict[str, Any]:
        return {
            "frame_uid": frame_payload["frame_uid"],
            "batch_id": frame_payload["cohort_key"],
            "epoch_id": frame_payload["epoch_id"],
            "config_hash": frame_payload["config_hash"],
            "outage_tier": frame_payload["outage_tier"],
            "leak_blocked_count": int(frame_payload.get("leak_blocked_count", 0)),
            "frame_payload": dict(frame_payload),
            "emitted_ts": frame_payload["emitted_ts"],
        }


class CutoverBatchProcessor:
    """Lean single-core batch path: one pin lookup + one bulk ledger transaction."""

    def __init__(self, engine: CutoverFrameEngine) -> None:
        self.engine = engine

    def process(
        self,
        records: Sequence[Mapping[str, Any]],
        *,
        persist: bool = True,
        leak_blocked_count: int = 0,
    ) -> CutoverBatchResult:
        started = time.perf_counter()
        payloads: list[dict[str, Any]] = []
        counts: dict[str, int] = {}
        cohort_order: list[str] = []
        pin_meta: dict[str, dict[str, Any]] = {}

        for record in records:
            payload = self.engine.build_frame(
                record,
                persist=False,
                leak_blocked_count=leak_blocked_count,
            )
            payloads.append(payload)
            key = str(payload["cohort_key"])
            counts[key] = counts.get(key, 0) + 1
            if key not in pin_meta:
                pin_meta[key] = {
                    "cohort_key": key,
                    "epoch_id": payload["epoch_id"],
                    "config_hash": payload["config_hash"],
                    "schema_version": payload["schema_version"],
                    "pin_source": payload["pin_source"],
                }
                cohort_order.append(key)

        ledger_mode = (
            "MEMORY_FALLBACK" if self.engine.registry.store.in_memory_fallback else "SQLITE_WAL"
        )
        if persist and payloads:
            rows = [self.engine.audit_row(p) for p in payloads]
            self.engine.registry.store.append_frame_audits_bulk(rows)
            last_ts = int(payloads[-1]["emitted_ts"])
            self.engine.registry.store.add_cohort_message_counts(counts, last_ts)

        elapsed_ms = (time.perf_counter() - started) * 1000.0
        pins = tuple(pin_meta[key] for key in cohort_order)
        return CutoverBatchResult(
            total=len(payloads),
            frames=tuple(payloads),
            cohort_keys=tuple(cohort_order),
            pins=pins,
            elapsed_ms=elapsed_ms,
            ledger_mode=ledger_mode,
            persisted=persist,
        )


class CutoverCoordinator:
    """Facade wiring the ledger, contract vault, pin registry, engine, and batch."""

    def __init__(
        self,
        db_location: str | None = ":memory:",
        policy_file: str | None = None,
        *,
        store: KilnLedgerStore | None = None,
        vault: MaltContractVault | None = None,
    ) -> None:
        self.store = store or KilnLedgerStore(db_location if db_location is not None else ":memory:")
        self.vault = vault or MaltContractVault(self.store, policy_file=policy_file)
        self.registry = CutoverPinRegistry(self.store, self.vault)
        self.mux = DamperOutageMux()
        self.packer = RoastBatchPacker(eps=self.vault.current_contract().welford_eps)
        self.engine = CutoverFrameEngine(self.registry, mux=self.mux, packer=self.packer)
        self.batch_processor = CutoverBatchProcessor(self.engine)

    # -- framing / batching ----------------------------------------------------
    def build_frame(self, record: Mapping[str, Any], **kwargs: Any) -> dict[str, Any]:
        return self.engine.build_frame(record, **kwargs)

    def process_batch(
        self, records: Sequence[Mapping[str, Any]], **kwargs: Any
    ) -> CutoverBatchResult:
        return self.batch_processor.process(records, **kwargs)

    # -- cohort pin management ------------------------------------------------
    def open_cohort(self, cohort_key: str, **kwargs: Any) -> CohortVersionPin:
        return self.registry.pin_explicit(cohort_key, source=PIN_EXPLICIT_OPEN, **kwargs)

    def pin_cohort(self, cohort_key: str, epoch_id: int | None = None, **kwargs: Any) -> CohortVersionPin:
        source = PIN_REPLAY if epoch_id is not None else PIN_EXPLICIT_OPEN
        return self.registry.pin_explicit(cohort_key, epoch_id=epoch_id, source=source, **kwargs)

    def pins(self) -> tuple[CohortVersionPin, ...]:
        return self.registry.list_pins()

    def pins_as_dicts(self) -> list[dict[str, Any]]:
        return self.registry.pins_as_dicts()

    # -- version operations ---------------------------------------------------
    def upgrade_contract(self, payload: Mapping[str, Any], ts: int = 1700500500) -> KilnContractSpec:
        return self.vault.upgrade_from_payload(dict(payload), ts=ts)

    def rollback_contract(
        self,
        target_epoch: int,
        ts: int = 1700500600,
        note: str = "CONTRACT_ROLLBACK",
    ) -> KilnContractSpec:
        return self.vault.rollback_to_epoch(int(target_epoch), ts=ts, note=note)

    def events(self, limit: int = 200) -> list[dict[str, Any]]:
        return self.store.list_cutover_events(limit)

    # -- cross-version equal-value reconciliation -----------------------------
    def reconcile_equal_value(
        self,
        before: Mapping[str, Any],
        after: Mapping[str, Any],
        *,
        before_cohort: str | None = None,
        after_cohort: str | None = None,
        before_epoch: int | None = None,
        after_epoch: int | None = None,
        before_pin: CohortVersionPin | None = None,
        after_pin: CohortVersionPin | None = None,
    ) -> dict[str, Any]:
        """Compare two physically equal reports graded on opposite sides of a cut.

        The common features are expected to match; the versioned bins may differ and
        each side reports the exact contract snapshot that produced its grade.
        """
        c_before = canonicalize_message(before)
        c_after = canonicalize_message(after)

        def _side(
            record: Mapping[str, Any],
            canonical: CanonicalCommonFeatures,
            cohort_override: str | None,
            epoch_override: int | None,
            pin: CohortVersionPin | None,
        ) -> dict[str, Any]:
            key = str(cohort_override or canonical.cohort_key)
            if pin is None:
                existing = self.registry.get(key)
                if existing is not None:
                    pin = existing
                elif epoch_override is not None:
                    pin = self.registry.transient_pin(key, int(epoch_override))
                else:
                    pin = self.registry.resolve(key, record=record)
            contract = pin.contract
            m_bin = bin_index_for(contract.moisture_bin_edges, canonical.moisture_dry_ratio)
            m_range = bin_range_for(contract.moisture_bin_edges, m_bin)
            return {
                "cohort_key": key,
                "epoch_id": pin.epoch_id,
                "config_hash": pin.config_hash,
                "schema_version": pin.schema_version,
                "pin_source": pin.pin_source,
                "moisture_bin": m_bin,
                "moisture_bin_range": [m_range[0], m_range[1]],
                "moisture_bin_edges": list(contract.moisture_bin_edges),
            }

        side_before = _side(before, c_before, before_cohort, before_epoch, before_pin)
        side_after = _side(after, c_after, after_cohort, after_epoch, after_pin)
        common_match = c_before.canonical_signature == c_after.canonical_signature
        moisture_match = abs(
            c_before.moisture_dry_ratio - c_after.moisture_dry_ratio
        ) < 1e-9
        grade_diverged = side_before["moisture_bin"] != side_after["moisture_bin"]
        return {
            "common_features_match": common_match,
            "moisture_common_match": moisture_match,
            "moisture_dry_ratio_before": round(c_before.moisture_dry_ratio, 9),
            "moisture_dry_ratio_after": round(c_after.moisture_dry_ratio, 9),
            "canonical_signature_before": c_before.canonical_signature,
            "canonical_signature_after": c_after.canonical_signature,
            "common_before": c_before.as_dict(),
            "common_after": c_after.as_dict(),
            "before": side_before,
            "after": side_after,
            "grade_diverged": grade_diverged,
            "resolution": (
                "COMMON_FEATURES_CONSISTENT_GRADE_VERSIONED"
                if common_match
                else "COMMON_FEATURES_DIVERGED_CHECK_INPUTS"
            ),
            "interpretation": (
                "同炉等值报文的公共物理特征一致；档位差异来自所钉契约的分箱边版本，"
                "每帧均可按 epoch_id/config_hash 追溯实际采用版本。"
                if common_match and grade_diverged
                else (
                    "公共特征一致且档位相同：跨版钉版保持了同炉口径。"
                    if common_match
                    else "两份报文的规范化物理值不一致，需核对原始含水计量。"
                )
            ),
        }

    # -- adversarial script replay --------------------------------------------
    def run_script(self, steps: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
        trace: list[dict[str, Any]] = []
        for index, step in enumerate(steps):
            op = str(step.get("op", "frame"))
            if op == "upgrade":
                spec = self.upgrade_contract(
                    step.get("payload", {k: v for k, v in step.items() if k != "op"}),
                    ts=int(step.get("ts", 1700500500)),
                )
                trace.append(
                    {"step": index, "op": op, "epoch_id": spec.epoch_id, "config_hash": spec.config_hash}
                )
            elif op == "rollback":
                spec = self.rollback_contract(
                    int(step["target_epoch"]),
                    ts=int(step.get("ts", 1700500600)),
                    note=str(step.get("note", "CONTRACT_ROLLBACK")),
                )
                trace.append(
                    {"step": index, "op": op, "epoch_id": spec.epoch_id, "config_hash": spec.config_hash}
                )
            elif op == "open_cohort":
                pin = self.open_cohort(
                    str(step["cohort_id"]),
                    epoch_id=step.get("epoch_id"),
                    ts=step.get("ts"),
                )
                trace.append({"step": index, "op": op, "pin": pin.as_dict()})
            elif op == "frame":
                frame = self.build_frame(step["record"], emitted_ts=step.get("ts"))
                trace.append(
                    {
                        "step": index,
                        "op": op,
                        "frame_uid": frame["frame_uid"],
                        "cohort_key": frame["cohort_key"],
                        "epoch_id": frame["epoch_id"],
                        "config_hash": frame["config_hash"],
                        "moisture_bin": frame["moisture_bin"],
                        "outage_tier": frame["outage_tier"],
                    }
                )
            elif op == "batch":
                result = self.process_batch(list(step.get("records", [])))
                trace.append(
                    {
                        "step": index,
                        "op": op,
                        "total": result.total,
                        "elapsed_ms": result.elapsed_ms,
                        "cohorts": result.cohort_keys,
                    }
                )
            else:
                raise ValueError(f"UNKNOWN_CUTOVER_SCRIPT_OP:{op}")
        return {
            "trace": trace,
            "pins": self.pins_as_dicts(),
            "events": self.events(limit=500),
            "integrity": self.verify_emitted_frames(),
        }

    # -- ledger integrity / immutability verification -------------------------
    def verify_emitted_frames(self) -> dict[str, Any]:
        rows = self.store.fetch_all_frame_audits()
        payload_mismatches: list[str] = []
        subsystem_mismatches = 0
        cohort_versions: dict[str, set[tuple[int, str]]] = {}
        for row in rows:
            try:
                payload = json.loads(row["frame_payload_json"])
            except json.JSONDecodeError:
                payload_mismatches.append(str(row["frame_uid"]))
                continue
            if (
                payload.get("config_hash") != row["config_hash"]
                or int(payload.get("epoch_id", -1)) != int(row["epoch_id"])
            ):
                payload_mismatches.append(str(row["frame_uid"]))
            if (
                payload.get("feature_config_hash") is not None
                and payload.get("feature_config_hash") != payload.get("damper_config_hash")
            ):
                subsystem_mismatches += 1
            key = str(row["batch_id"])
            cohort_versions.setdefault(key, set()).add(
                (int(row["epoch_id"]), str(row["config_hash"]))
            )
        multi_pin_cohorts = {
            key: [{"epoch_id": e, "config_hash": h} for e, h in sorted(versions)]
            for key, versions in cohort_versions.items()
            if len(versions) > 1
        }
        ok = (
            not payload_mismatches
            and subsystem_mismatches == 0
            and not multi_pin_cohorts
        )
        return {
            "total_frames": len(rows),
            "payload_ledger_mismatches": payload_mismatches,
            "subsystem_hash_mismatches": subsystem_mismatches,
            "cohorts_with_multiple_pins": multi_pin_cohorts,
            "ok": ok,
        }


def process_cutover_messages(
    messages: Sequence[Mapping[str, Any]],
    *,
    db_location: str | None = ":memory:",
    policy_file: str | None = None,
) -> CutoverBatchResult:
    """One-shot convenience entrypoint for a 1000-message cutover batch."""
    coordinator = CutoverCoordinator(db_location=db_location, policy_file=policy_file)
    return coordinator.process_batch(messages)
