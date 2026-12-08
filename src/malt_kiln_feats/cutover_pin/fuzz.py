"""Concurrent upgrade/rollback adversarial replay for the cutover pin invariants.

Worker threads push mixed-cohort batches through the real coordinator while a
controller thread performs optimistic-lock upgrades and epoch rollbacks. After the
chaos window the ledger is verified: every cohort's frames must carry exactly one
pinned (epoch, hash), and every frame's feature and damper hashes must agree.
"""

from __future__ import annotations

import os
import random
import tempfile
import threading
from pathlib import Path
from typing import Any

from .benchmark import (
    CARAMEL_V2_EDGES,
    CARAMEL_V2_KELVIN_EDGES,
    DEFAULT_POLICY,
)
from .service import CutoverCoordinator


def _random_message(rng: random.Random, index: int) -> dict[str, Any]:
    if rng.random() < 0.5:
        wet = round(4.2 + rng.random() * 0.9, 4)
        record: dict[str, Any] = {
            "msg_id": f"FUZZ-MSG-{index:06d}",
            "cohort_id": f"FUZZ-POOL-{rng.randrange(10):02d}",
            "kiln_id": "KILN-FUZZ",
            "batch_id": f"FUZZ-POOL-{rng.randrange(10):02d}",
            "schema_tag": "v1_kiln_legacy",
            "air_moisture_pct": wet,
            "plenum_temp_c": round(76.0 + rng.random() * 4.0, 2),
            "fan_rpm": int(800 + rng.random() * 60),
        }
    else:
        record = {
            "msg_id": f"FUZZ-MSG-{index:06d}",
            "cohort_id": f"FUZZ-POOL-{rng.randrange(10):02d}",
            "kiln_id": "KILN-FUZZ",
            "batch_id": f"FUZZ-POOL-{rng.randrange(10):02d}",
            "schema_tag": "v2_kiln_drybasis",
            "dry_basis_ratio": round(0.040 + rng.random() * 0.012, 6),
            "plenum_kelvin": round(348.0 + rng.random() * 12.0, 2),
            "airflow_cfm": int(2200 + rng.random() * 200),
        }
    record["malt_variety"] = rng.choice(["Pilsner", "Munich", "PaleAle", "Vienna"])
    kind = rng.random()
    epoch = 1700500000 + index
    record["current_epoch"] = epoch
    record["last_valid_epoch"] = epoch
    if kind < 0.75:
        record.update(
            {
                "probe_a_ok": True,
                "probe_b_ok": True,
                "probe_a_kelvin": round(350.0 + rng.random() * 4.0, 2),
                "probe_b_kelvin": round(350.0 + rng.random() * 4.0, 2),
                "damper_open_pct": 60.0,
            }
        )
    elif kind < 0.92:
        record.update(
            {
                "probe_a_ok": True,
                "probe_b_ok": False,
                "probe_a_kelvin": 352.0,
                "last_valid_epoch": epoch - 500,
                "ema_kelvin": 352.0,
                "ema_damper_pct": 57.0,
                "damper_open_pct": 57.0,
            }
        )
    else:
        record.update(
            {
                "probe_a_ok": False,
                "probe_b_ok": False,
                "damper_open_pct": 0.0,
                "last_valid_epoch": 1700490000,
                "ema_kelvin": 371.15,
                "ema_damper_pct": 55.0,
            }
        )
    # ~20% of messages belong to a brand-new unique cohort (first-sight pin race).
    if rng.random() < 0.2:
        unique = f"FUZZ-UNIQ-{index:06d}"
        record["cohort_id"] = unique
        record["batch_id"] = unique
    return record


def run_cutover_fuzz(
    operations: int = 1200,
    threads: int = 6,
    seed: int = 7717,
    policy_file: str | Path | None = None,
) -> dict[str, Any]:
    rng = random.Random(seed)
    policy = str(policy_file) if policy_file else str(DEFAULT_POLICY)
    tmp_dir = tempfile.mkdtemp(prefix="cutover_fuzz_")
    db_path = os.path.join(tmp_dir, "fuzz_cutover.sqlite")

    coordinator = CutoverCoordinator(db_location=db_path, policy_file=policy)
    stats = {"frame_records": 0, "batches": 0, "upgrades": 0, "rollbacks": 0, "conflicts": 0}
    errors: list[str] = []
    stats_lock = threading.Lock()
    stop_index = {"n": 0}
    index_lock = threading.Lock()

    frame_target = max(100, int(operations * 0.88))
    control_target = max(4, operations - frame_target)

    def _next_index() -> int:
        with index_lock:
            idx = stop_index["n"]
            stop_index["n"] += 1
            return idx

    def controller() -> None:
        local = random.Random(seed + 1)
        for step in range(control_target):
            try:
                if local.random() < 0.55:
                    live = coordinator.vault.current_contract()
                    payload: dict[str, Any] = {
                        "expected_version": live.epoch_id,
                        "confidence_temperature": round(1.1 + local.random() * 0.9, 3),
                        "note": f"FUZZ_UPGRADE_{step}",
                    }
                    if local.random() < 0.5:
                        payload["schema_version"] = "v2_kiln_drybasis"
                        payload["moisture_bin_edges"] = CARAMEL_V2_EDGES
                        payload["kelvin_bin_edges"] = CARAMEL_V2_KELVIN_EDGES
                    coordinator.upgrade_contract(payload, ts=1700500700 + step)
                    with stats_lock:
                        stats["upgrades"] += 1
                else:
                    epochs = [row.epoch_id for row in coordinator.store.list_contract_epochs()]
                    target = local.choice(epochs) if epochs else 1
                    coordinator.rollback_contract(
                        target, ts=1700500800 + step, note=f"FUZZ_ROLLBACK_{step}"
                    )
                    with stats_lock:
                        stats["rollbacks"] += 1
            except Exception as exc:  # noqa: BLE001 - recorded as fuzz failure evidence
                with stats_lock:
                    errors.append(f"controller:{type(exc).__name__}:{exc}")

    def worker(worker_id: int) -> None:
        local = random.Random(seed + 1000 + worker_id)
        chunk: list[dict[str, Any]] = []
        while True:
            idx = _next_index()
            if idx >= frame_target:
                break
            chunk.append(_random_message(local, idx))
            if len(chunk) >= 10:
                try:
                    result = coordinator.process_batch(chunk)
                    with stats_lock:
                        stats["frame_records"] += result.total
                        stats["batches"] += 1
                except Exception as exc:  # noqa: BLE001
                    with stats_lock:
                        errors.append(f"worker{worker_id}:{type(exc).__name__}:{exc}")
                chunk = []
        if chunk:
            try:
                result = coordinator.process_batch(chunk)
                with stats_lock:
                    stats["frame_records"] += result.total
                    stats["batches"] += 1
            except Exception as exc:  # noqa: BLE001
                with stats_lock:
                    errors.append(f"worker{worker_id}:{type(exc).__name__}:{exc}")

    controller_thread = threading.Thread(target=controller, name="cutover-controller")
    worker_threads = [
        threading.Thread(target=worker, args=(wid,), name=f"cutover-worker-{wid}")
        for wid in range(threads)
    ]
    controller_thread.start()
    for thread in worker_threads:
        thread.start()
    for thread in worker_threads:
        thread.join()
    controller_thread.join(timeout=30)

    integrity = coordinator.verify_emitted_frames()
    ok = integrity["ok"] and not errors and stats["frame_records"] > 0
    return {
        "mode": "cutover_fuzz",
        "seed": seed,
        "threads": threads,
        "operations_target": operations,
        "stats": stats,
        "integrity": integrity,
        "errors": errors[:20],
        "ok": ok,
        "db_path": db_path,
    }
