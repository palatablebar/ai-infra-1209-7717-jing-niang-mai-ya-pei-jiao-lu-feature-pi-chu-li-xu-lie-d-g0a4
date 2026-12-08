"""Deterministic end-to-end narrative of the 焦香麦芽 same-furnace version cutover."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from .benchmark import CARAMEL_V2_EDGES, CARAMEL_V2_KELVIN_EDGES, DEFAULT_POLICY
from .service import canonicalize_message
from .service import CutoverCoordinator

EQUAL_WET_PCT = 4.5
EQUAL_DRY_RATIO = EQUAL_WET_PCT / 100.0 / (1.0 - EQUAL_WET_PCT / 100.0)  # 0.045/0.955

OLD_COHORT = "KILN-CARAMEL-OLD-01"
NEW_COHORT = "KILN-CARAMEL-NEW-02"
ROLLBACK_COHORT = "KILN-CARAMEL-ROLLBACK-03"
FURNACE = "KILN-CARAMEL-A"


def _old_wet_message(msg_id: str, epoch: int, *, damper_fault: bool = False) -> dict[str, Any]:
    record: dict[str, Any] = {
        "msg_id": msg_id,
        "cohort_id": OLD_COHORT,
        "kiln_id": FURNACE,
        "batch_id": OLD_COHORT,
        "schema_tag": "v1_kiln_legacy",
        "air_moisture_pct": EQUAL_WET_PCT,
        "plenum_temp_c": 78.3,
        "fan_rpm": 845.0,
        "malt_variety": "Pilsner" if not damper_fault else "Munich",
        "current_epoch": epoch,
        "last_valid_epoch": epoch - 10,
        "damper_open_pct": 64.0,
        "probe_a_ok": True,
        "probe_b_ok": True,
        "probe_a_kelvin": 351.2,
        "probe_b_kelvin": 351.8,
        "ema_kelvin": 350.9,
        "ema_damper_pct": 63.0,
    }
    if damper_fault:
        # Total probe outage -> TIER_3 variety prior; Munich v1 prior is 371.15 K.
        record.update(
            {
                "malt_variety": "Munich",
                "probe_a_ok": False,
                "probe_b_ok": False,
                "probe_a_kelvin": 0.0,
                "probe_b_kelvin": 0.0,
                "damper_open_pct": 0.0,
                "last_valid_epoch": 1700498000,
                "ema_kelvin": 369.5,
                "ema_damper_pct": 52.0,
            }
        )
    return record


def _new_dry_message(msg_id: str, epoch: int) -> dict[str, Any]:
    # Canonical thermal/airflow are expressed in v2 units but carry the SAME
    # physical values as the v1 wet pair (78.3 C -> 351.45 K; 845 rpm * 2.85).
    return {
        "msg_id": msg_id,
        "cohort_id": NEW_COHORT,
        "kiln_id": FURNACE,
        "batch_id": NEW_COHORT,
        "schema_tag": "v2_kiln_drybasis",
        "dry_basis_ratio": round(EQUAL_DRY_RATIO, 9),
        "plenum_kelvin": 351.45,
        "airflow_cfm": 2408.25,
        "malt_variety": "Munich",
        "current_epoch": epoch,
        "last_valid_epoch": epoch - 5,
        "damper_open_pct": 61.0,
        "probe_a_ok": True,
        "probe_b_ok": True,
        "probe_a_kelvin": 372.0,
        "probe_b_kelvin": 372.6,
        "ema_kelvin": 371.4,
        "ema_damper_pct": 60.0,
    }


def _rollback_message(msg_id: str, epoch: int) -> dict[str, Any]:
    record = _old_wet_message(msg_id, epoch, damper_fault=True)
    record["cohort_id"] = ROLLBACK_COHORT
    record["batch_id"] = ROLLBACK_COHORT
    return record


def build_cutover_demo(policy_file: str | Path | None = None) -> dict[str, Any]:
    policy = str(policy_file) if policy_file else str(DEFAULT_POLICY)
    coordinator = CutoverCoordinator(db_location=":memory:", policy_file=policy)
    genesis = coordinator.vault.current_contract()

    # 1) Old furnace batch: first equal-value message BEFORE the cut -> pin epoch 1.
    frame_old_before = coordinator.build_frame(_old_wet_message("MSG-OLD-0001", 1700500100))

    # 2) Global contract upgrade with shifted grading edges (the version that moves
    #    the equal physical value from bin 1 to bin 2).
    v1_priors = genesis.variety_priors
    upgraded = coordinator.upgrade_contract(
        {
            "expected_version": genesis.epoch_id,
            "schema_version": "v2_kiln_drybasis",
            "moisture_bin_edges": CARAMEL_V2_EDGES,
            "kelvin_bin_edges": CARAMEL_V2_KELVIN_EDGES,
            "confidence_temperature": 1.65,
            "max_probe_staleness_sec": 600,
            "variety_priors": {
                **v1_priors,
                "Munich": {**v1_priors["Munich"], "plenum_kelvin": 372.25},
            },
            "note": "CARAMEL_V2_GRADING",
        },
        ts=1700500500,
    )

    # 3) Same old furnace batch, equal value arriving AFTER the switch: the cohort
    #    pin keeps epoch 1 -> identical bin and identical v1 damper prior.
    frame_old_after = coordinator.build_frame(
        _old_wet_message("MSG-OLD-0002", 1700500700, damper_fault=True)
    )

    # 4) Brand-new furnace batch after cut: first sight pins the live v2 contract,
    #    so it immediately receives the new-version grading.
    frame_new_after = coordinator.build_frame(_new_dry_message("MSG-NEW-0001", 1700500750))

    # 5) Cross-version reconciliation of the equal-value pair.
    reconciliation = coordinator.reconcile_equal_value(
        _old_wet_message("MSG-OLD-0002", 1700500700, damper_fault=True),
        _new_dry_message("MSG-NEW-0001", 1700500750),
    )

    # 6) Concurrent-style rollback to epoch 1; a new cohort opened afterwards pins
    #    the rolled-back live version; earlier pins and frames are untouched.
    rolled_back = coordinator.rollback_contract(genesis.epoch_id, ts=1700500900)
    frame_rollback = coordinator.build_frame(_rollback_message("MSG-RB-0001", 1700500950))

    # 7) Verify every emitted frame is still byte-for-byte the emitted payload.
    stored_rows = {row["frame_uid"]: row for row in coordinator.store.fetch_all_frame_audits()}
    expected_frames = [
        frame_old_before,
        frame_old_after,
        frame_new_after,
        frame_rollback,
    ]
    immutability_checks = []
    for frame in expected_frames:
        row = stored_rows.get(frame["frame_uid"])
        unchanged = bool(row) and json.loads(row["frame_payload_json"]) == frame
        immutability_checks.append(
            {
                "frame_uid": frame["frame_uid"],
                "cohort_key": frame["cohort_key"],
                "epoch_id": frame["epoch_id"],
                "config_hash": frame["config_hash"],
                "payload_unchanged_after_cutover_and_rollback": unchanged,
            }
        )
    integrity = coordinator.verify_emitted_frames()

    canonical_equal = canonicalize_message(
        _old_wet_message("PROBE", 1700500100)
    )
    return {
        "mode": "cutover_demo",
        "scenario": "焦香麦芽同炉等值报文换版钉版",
        "equal_physical_value": {
            "wet_basis_pct": EQUAL_WET_PCT,
            "canonical_dry_ratio": round(EQUAL_DRY_RATIO, 9),
            "canonical_signature": canonical_equal.canonical_signature,
        },
        "contracts": {
            "genesis_v1": {
                "epoch_id": genesis.epoch_id,
                "config_hash": genesis.config_hash,
                "moisture_bin_edges": list(genesis.moisture_bin_edges),
                "munich_prior_kelvin": genesis.variety_priors["Munich"]["plenum_kelvin"],
            },
            "upgraded_v2": {
                "epoch_id": upgraded.epoch_id,
                "config_hash": upgraded.config_hash,
                "moisture_bin_edges": list(upgraded.moisture_bin_edges),
                "munich_prior_kelvin": upgraded.variety_priors["Munich"]["plenum_kelvin"],
            },
            "after_rollback": {
                "epoch_id": rolled_back.epoch_id,
                "config_hash": rolled_back.config_hash,
            },
        },
        "frames": {
            "old_cohort_before_switch": _compact(frame_old_before),
            "old_cohort_after_switch_pinned_v1": _compact(frame_old_after),
            "new_cohort_after_switch_pinned_v2": _compact(frame_new_after),
            "new_cohort_after_rollback_pinned_v1": _compact(frame_rollback),
        },
        "same_furnace_consistency": {
            "old_pair_common_signature_equal": (
                frame_old_before["common_feature_signature"]
                == frame_old_after["common_feature_signature"]
            ),
            "old_pair_moisture_bin_equal": (
                frame_old_before["moisture_bin"] == frame_old_after["moisture_bin"]
            ),
            "old_pair_pinned_epoch_equal": (
                frame_old_before["epoch_id"] == frame_old_after["epoch_id"] == 1
            ),
            "old_after_damper_used_v1_munich_prior": frame_old_after["fused_kelvin"]
            == round(genesis.variety_priors["Munich"]["plenum_kelvin"], 3),
            "frame_feature_and_damper_hash_agree": all(
                f["feature_config_hash"] == f["damper_config_hash"] == f["config_hash"]
                for f in expected_frames
            ),
        },
        "cross_version_reconciliation": reconciliation,
        "pins": coordinator.pins_as_dicts(),
        "version_events": coordinator.events(limit=50),
        "immutability_checks": immutability_checks,
        "ledger_integrity": integrity,
        "outcome": (
            "PASS: 同炉批钉住首发版本，换版/回滚不改写已出炉帧；"
            "新炉批开批即采用新版分档；公共特征跨版一致且版本可追溯。"
            if all(check["payload_unchanged_after_cutover_and_rollback"] for check in immutability_checks)
            and integrity["ok"]
            and frame_old_before["moisture_bin"] == frame_old_after["moisture_bin"]
            and frame_new_after["moisture_bin"] != frame_old_after["moisture_bin"]
            and reconciliation["common_features_match"]
            and reconciliation["moisture_common_match"]
            and reconciliation["grade_diverged"]
            else "CHECK_FAILED"
        ),
    }


def _compact(frame: dict[str, Any]) -> dict[str, Any]:
    keys = (
        "frame_uid",
        "message_id",
        "cohort_key",
        "furnace_id",
        "pin_source",
        "emitted_ts",
        "epoch_id",
        "schema_version",
        "config_hash",
        "feature_config_hash",
        "damper_config_hash",
        "common_feature_signature",
        "dry_basis_ratio",
        "moisture_wet_pct",
        "plenum_kelvin",
        "airflow_cfm",
        "moisture_bin",
        "moisture_bin_range",
        "kelvin_bin",
        "outage_tier",
        "fused_kelvin",
        "fused_damper_pct",
        "calibrated_confidence",
        "ood_rejected",
        "mux_reason",
    )
    return {key: frame[key] for key in keys if key in frame}
