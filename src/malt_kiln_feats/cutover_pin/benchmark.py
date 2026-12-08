"""Single-core 1000-message cutover batch benchmark with P95 latency and peak memory.

Budgets from the task contract:
* batch of 1000 messages on one core: P95 wall latency <= 1000 ms;
* extra peak Python memory attributable to the batch <= 64 MiB.

The benchmark keeps the hot path realistic: canonicalization, pinned binning, the
three-tier damper mux, append-only SQLite frame persistence in one transaction, and
cohort count updates.
"""

from __future__ import annotations

import math
import random
import resource
import time
import tracemalloc
from pathlib import Path
from typing import Any, Sequence

from ..kiln_ledger_store import KilnLedgerStore
from ..malt_contract_vault import MaltContractVault
from .service import CutoverCoordinator

BUDGET_P95_BATCH_MS = 1000.0
BUDGET_EXTRA_PEAK_MIB = 64.0
BENCH_SEED = 7717

#: v2 cutover edges engineered so the canonical wet value 4.5%
#: (dry ratio 0.045/0.955 ~= 0.04712) moves moisture bin 1 -> 2.
CARAMEL_V2_EDGES = [0.030, 0.042, 0.058, 0.085, 0.125]
CARAMEL_V2_KELVIN_EDGES = [328.15, 348.15, 365.15, 385.15]

OLD_COHORT = "KILN-CARAMEL-OLD-BATCH"
NEW_COHORT = "KILN-CARAMEL-NEW-BATCH"
FURNACE_ID = "KILN-CARAMEL-A"

REPO_ROOT = Path(__file__).resolve().parents[3]
DEFAULT_POLICY = REPO_ROOT / "configs" / "kiln_policy.json"


def percentile_ms(sorted_latencies_ms: Sequence[float], percentile: float) -> float:
    if not sorted_latencies_ms:
        return 0.0
    ordered = sorted(sorted_latencies_ms)
    rank = math.ceil((percentile / 100.0) * len(ordered)) - 1
    return ordered[max(0, min(rank, len(ordered) - 1))]


def generate_cutover_messages(n: int = 1000, seed: int = BENCH_SEED) -> list[dict[str, Any]]:
    """Deterministic mixed v1/v2 reports spanning two cohorts and damper faults."""
    rng = random.Random(seed)
    records: list[dict[str, Any]] = []
    base_epoch = 1700500000
    old_count = int(n * 0.55)

    for i in range(n):
        is_old = i < old_count
        cohort = OLD_COHORT if is_old else NEW_COHORT
        epoch = base_epoch + i
        if is_old:
            wet_pct = round(4.3 + rng.random() * 0.6, 4)  # ~4.30..4.90 wet %
            record: dict[str, Any] = {
                "msg_id": f"MSG-OLD-{i:05d}",
                "cohort_id": cohort,
                "kiln_id": FURNACE_ID,
                "batch_id": cohort,
                "schema_tag": "v1_kiln_legacy",
                "air_moisture_pct": wet_pct,
                "plenum_temp_c": round(77.0 + rng.random() * 3.0, 2),
                "fan_rpm": int(810 + rng.random() * 50),
            }
        else:
            dry_ratio = round(0.044 + rng.random() * 0.008, 6)  # ~0.044..0.052 dry
            record = {
                "msg_id": f"MSG-NEW-{i:05d}",
                "cohort_id": cohort,
                "kiln_id": FURNACE_ID,
                "batch_id": cohort,
                "schema_tag": "v2_kiln_drybasis",
                "dry_basis_ratio": dry_ratio,
                "plenum_kelvin": round(350.0 + rng.random() * 8.0, 2),
                "airflow_cfm": int(2300 + rng.random() * 120),
            }

        variety = rng.choice(["Pilsner", "Munich", "PaleAle", "Vienna"])
        fault_kind = rng.random()
        record.update(
            {
                "malt_variety": variety,
                "current_epoch": epoch,
                "last_valid_epoch": epoch,
                "damper_open_pct": round(55.0 + rng.random() * 20.0, 1),
            }
        )
        if fault_kind < 0.80:
            probe_a = round(351.0 + rng.random() * 3.0, 2)
            record.update(
                {
                    "probe_a_ok": True,
                    "probe_b_ok": True,
                    "probe_a_kelvin": probe_a,
                    "probe_b_kelvin": round(probe_a + rng.random() * 1.2, 2),
                }
            )
        elif fault_kind < 0.95:
            stale = int(400 + rng.random() * 400)
            record.update(
                {
                    "probe_a_ok": True,
                    "probe_b_ok": False,
                    "probe_a_kelvin": round(352.0 + rng.random() * 4.0, 2),
                    "last_valid_epoch": epoch - stale,
                    "ema_kelvin": 352.5,
                    "ema_damper_pct": 58.0,
                    "damper_open_pct": 58.0,
                }
            )
        else:
            record.update(
                {
                    "probe_a_ok": False,
                    "probe_b_ok": False,
                    "damper_open_pct": 0.0,
                    "last_valid_epoch": base_epoch - 5000,
                    "ema_kelvin": 369.5,
                    "ema_damper_pct": 52.0,
                }
            )
        records.append(record)
    return records


def build_bench_coordinator(
    policy_file: str | Path | None = None,
    *,
    db_location: str = ":memory:",
) -> CutoverCoordinator:
    """Construct the cutover world: old cohort pinned to epoch 1, upgrade to v2, new cohort pinned to epoch 2."""
    policy = str(policy_file) if policy_file else str(DEFAULT_POLICY)
    store = KilnLedgerStore(db_location)
    vault = MaltContractVault(store, policy_file=policy if Path(policy).is_file() else None)
    coordinator = CutoverCoordinator(store=store, vault=vault)
    coordinator.open_cohort(OLD_COHORT, epoch_id=1, ts=1700490000)
    coordinator.upgrade_contract(
        {
            "expected_version": 1,
            "schema_version": "v2_kiln_drybasis",
            "moisture_bin_edges": CARAMEL_V2_EDGES,
            "kelvin_bin_edges": CARAMEL_V2_KELVIN_EDGES,
            "confidence_temperature": 1.65,
            "max_probe_staleness_sec": 600,
            "note": "CARAMEL_V2_GRADING",
        },
        ts=1700500500,
    )
    coordinator.open_cohort(NEW_COHORT, epoch_id=2, ts=1700500501)
    return coordinator


def run_cutover_benchmark(
    messages: int = 1000,
    rounds: int = 21,
    seed: int = BENCH_SEED,
    policy_file: str | Path | None = None,
    *,
    check_budget: bool = False,
) -> dict[str, Any]:
    """Run warmup + timed batches and a separate traced single-batch memory measurement."""
    records = generate_cutover_messages(messages, seed=seed)
    coordinator = build_bench_coordinator(policy_file=policy_file)

    warmup = min(3, rounds)
    for _ in range(warmup):
        coordinator.process_batch(records)

    latencies_ms: list[float] = []
    for _ in range(max(1, rounds)):
        started = time.perf_counter()
        coordinator.process_batch(records)
        latencies_ms.append((time.perf_counter() - started) * 1000.0)

    p50 = percentile_ms(latencies_ms, 50)
    p95 = percentile_ms(latencies_ms, 95)
    p99 = percentile_ms(latencies_ms, 99)
    mean = sum(latencies_ms) / len(latencies_ms)

    # Memory measurement on a fresh coordinator + one batch, traced from the start.
    tracemalloc.start(2)
    mem_coordinator = build_bench_coordinator(policy_file=policy_file)
    memory_result = mem_coordinator.process_batch(records)
    _, peak_traced = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    peak_py_mib = peak_traced / (1024 * 1024)
    max_rss_mib = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0

    within_time = p95 <= BUDGET_P95_BATCH_MS
    within_memory = peak_py_mib <= BUDGET_EXTRA_PEAK_MIB
    report: dict[str, Any] = {
        "mode": "cutover_batch_bench",
        "messages_per_batch": messages,
        "timed_rounds": len(latencies_ms),
        "warmup_rounds": warmup,
        "seed": seed,
        "latency_ms": {
            "min": round(min(latencies_ms), 3),
            "mean": round(mean, 3),
            "p50": round(p50, 3),
            "p95": round(p95, 3),
            "p99": round(p99, 3),
            "max": round(max(latencies_ms), 3),
        },
        "budget_p95_ms": BUDGET_P95_BATCH_MS,
        "p95_within_budget": within_time,
        "tracemalloc_peak_py_mib": round(peak_py_mib, 2),
        "budget_extra_peak_mib": BUDGET_EXTRA_PEAK_MIB,
        "memory_within_budget": within_memory,
        "process_max_rss_mib": round(max_rss_mib, 1),
        "memory_note": "tracemalloc peak of Python allocations during one fresh 1000-message batch",
        "frames_in_memory_batch": len(memory_result.frames),
        "cohort_count": len(memory_result.cohort_keys),
        "within_budget": within_time and within_memory,
    }
    if check_budget and not report["within_budget"]:
        report["check_failed"] = True
    return report
