#!/usr/bin/env python3
"""Acceptance check for the 焦香麦芽 same-furnace cutover pinning task.

Runs the narrative invariant demo, the 1000-message P95/memory budget bench,
and a small concurrent upgrade/rollback fuzz. Exits non-zero if any invariant
or performance/memory budget is breached.

Usage:
    python3 scripts/cutover_check.py [--messages 1000] [--rounds 21] [--fuzz-ops 300]
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from malt_kiln_feats.cutover_pin.benchmark import run_cutover_benchmark  # noqa: E402
from malt_kiln_feats.cutover_pin.demo import build_cutover_demo  # noqa: E402
from malt_kiln_feats.cutover_pin.fuzz import run_cutover_fuzz  # noqa: E402


def main() -> int:
    parser = argparse.ArgumentParser(description="Cutover pin acceptance check")
    parser.add_argument("--messages", type=int, default=1000)
    parser.add_argument("--rounds", type=int, default=21)
    parser.add_argument("--fuzz-ops", type=int, default=300)
    parser.add_argument("--policy", default=str(ROOT / "configs" / "kiln_policy.json"))
    args = parser.parse_args()

    print("== 1/3 narrative cutover invariants ==")
    demo = build_cutover_demo(policy_file=args.policy)
    print(json.dumps({"outcome": demo["outcome"], "integrity_ok": demo["ledger_integrity"]["ok"]},
                      ensure_ascii=False))
    demo_ok = demo["outcome"].startswith("PASS") and demo["ledger_integrity"]["ok"]

    print("== 2/3 batch P95 / memory budget ==")
    bench = run_cutover_benchmark(
        messages=args.messages, rounds=args.rounds, policy_file=args.policy
    )
    print(json.dumps(
        {
            "p95_ms": bench["latency_ms"]["p95"],
            "budget_p95_ms": bench["budget_p95_ms"],
            "p95_within_budget": bench["p95_within_budget"],
            "tracemalloc_peak_py_mib": bench["tracemalloc_peak_py_mib"],
            "budget_extra_peak_mib": bench["budget_extra_peak_mib"],
            "memory_within_budget": bench["memory_within_budget"],
        },
        ensure_ascii=False,
    ))
    bench_ok = bench["within_budget"]

    print("== 3/3 concurrent upgrade/rollback fuzz ==")
    fuzz = run_cutover_fuzz(operations=args.fuzz_ops, threads=4, seed=7717,
                           policy_file=args.policy)
    print(json.dumps({"ok": fuzz["ok"], "stats": fuzz["stats"],
                      "integrity_ok": fuzz["integrity"]["ok"],
                      "errors": fuzz["errors"][:5]}, ensure_ascii=False))
    fuzz_ok = fuzz["ok"]

    ok = demo_ok and bench_ok and fuzz_ok
    print(f"ACCEPTANCE={'PASS' if ok else 'FAIL'}")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
