"""CLI entrypoint for malt kiln feature compatibility, upgrades, and outage demos."""

from __future__ import annotations

import argparse
import json
import tempfile
from pathlib import Path
from typing import Sequence

from .kiln_ledger_store import ContractEpochConflict
from .pipeline import MaltKilnFeaturePipeline
from .cutover_pin.benchmark import run_cutover_benchmark
from .cutover_pin.demo import build_cutover_demo
from .cutover_pin.fuzz import run_cutover_fuzz


def _project_root() -> Path:
    return Path(__file__).resolve().parents[2]


def run_demo_flow(db_loc: str, policy_loc: str) -> dict:
    root = _project_root()
    pipe = MaltKilnFeaturePipeline(db_location=db_loc, policy_file=policy_loc)
    v1_frame = pipe.execute_sample(root / "sample_data" / "pilsner_batch_nominal.json")
    v2_res = pipe.execute_sample(root / "sample_data" / "contract_v2_damper_fault.json")
    return {
        "mode": "demo",
        "v1_nominal_frame": v1_frame,
        "v2_upgrade_and_outage": v2_res,
    }


def run_degraded_flow(policy_loc: str) -> dict:
    root = _project_root()
    with tempfile.TemporaryDirectory() as tmpdir:
        blocker = Path(tmpdir) / "file_parent_blocker"
        blocker.write_text("blocker-file", encoding="utf-8")
        unwritable_db = blocker / "nested_kiln.sqlite"
        pipe = MaltKilnFeaturePipeline(db_location=unwritable_db, policy_file=policy_loc)
        dirty_res = pipe.execute_sample(root / "sample_data" / "future_leak_cycle_dirty.json")
        conflict_msg = ""
        try:
            pipe.upgrade_contract({"expected_version": 0, "schema_version": "v2_kiln_drybasis"})
        except ContractEpochConflict as exc:
            conflict_msg = str(exc)
        return {
            "mode": "degraded",
            "in_memory_fallback": pipe.store.in_memory_fallback,
            "fallback_diagnostic": pipe.store.fallback_diagnostic,
            "optimistic_lock_guard": conflict_msg,
            "dirty_cycle_report": dirty_res,
        }


def build_cli_parser() -> argparse.ArgumentParser:
    root = _project_root()
    default_pol = str(root / "configs" / "kiln_policy.json")
    parser = argparse.ArgumentParser(prog="malt-kiln-feats", description="Malt kiln feature compatibility CLI")
    parser.add_argument("--db", default=":memory:", help="SQLite ledger path")
    parser.add_argument("--policy", default=default_pol, help="Contract policy JSON path")
    sub = parser.add_subparsers(dest="subcommand", required=True)

    sub.add_parser("demo", help="Run nominal + v2 contract upgrade + outage demo")
    sub.add_parser("run", help="Alias of demo: run the nominal + upgrade + outage flow")
    sub.add_parser("degraded", help="Run cycle rejection, OOD spike, and unwritable fallback demo")

    cutover_demo = sub.add_parser(
        "cutover-demo",
        help="Same-furnace equal-value messages across contract upgrade/rollback with cohort pins",
    )
    cutover_demo.add_argument("--policy", default=None, help="Contract policy JSON path")
    cutover_alias = sub.add_parser(
        "cutover",
        help="Alias of cutover-demo: same-furnace version cutover pinning scenario",
    )
    cutover_alias.add_argument("--policy", default=None, help="Contract policy JSON path")

    bench_cmd = sub.add_parser("bench", help="Benchmark a 1000-message cutover batch (P95 + memory)")
    bench_cmd.add_argument("--messages", type=int, default=1000)
    bench_cmd.add_argument("--rounds", type=int, default=21)
    bench_cmd.add_argument("--seed", type=int, default=7717)
    bench_cmd.add_argument("--policy", default=None)
    bench_cmd.add_argument("--check", action="store_true", help="Exit 1 when P95/memory budgets breach")

    fuzz_cmd = sub.add_parser("fuzz", help="Concurrent upgrade/rollback adversarial cutover replay")
    fuzz_cmd.add_argument("--operations", type=int, default=1200)
    fuzz_cmd.add_argument("--threads", type=int, default=6)
    fuzz_cmd.add_argument("--seed", type=int, default=7717)
    fuzz_cmd.add_argument("--policy", default=None)

    replay_cmd = sub.add_parser("fault-replay", help="Replay a cutover script or sample JSON file")
    replay_cmd.add_argument("--input", required=True, help="Scenario/script JSON path")

    ext_cmd = sub.add_parser("extract", help="Extract feature frame from sample JSON")
    ext_cmd.add_argument("--input", required=True, help="JSON sample path")

    upg_cmd = sub.add_parser("upgrade-contract", help="Upgrade kiln feature contract version")
    upg_cmd.add_argument("--input", required=True, help="Contract upgrade JSON path")

    aud_cmd = sub.add_parser("audit-trail", help="Inspect emitted feature audit frames")
    aud_cmd.add_argument("--limit", type=int, default=20)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_cli_parser()
    args = parser.parse_args(argv)
    default_policy = str(_project_root() / "configs" / "kiln_policy.json")
    policy_loc = getattr(args, "policy", None) or args.policy or default_policy
    if args.subcommand in ("demo", "run"):
        payload = run_demo_flow(args.db, args.policy)
    elif args.subcommand == "degraded":
        payload = run_degraded_flow(args.policy)
    elif args.subcommand in ("cutover-demo", "cutover"):
        payload = build_cutover_demo(policy_file=policy_loc)
    elif args.subcommand == "bench":
        payload = run_cutover_benchmark(
            messages=args.messages,
            rounds=args.rounds,
            seed=args.seed,
            policy_file=policy_loc,
            check_budget=args.check,
        )
        print(json.dumps(payload, ensure_ascii=False, indent=2))
        return 1 if args.check and not payload["within_budget"] else 0
    elif args.subcommand == "fuzz":
        payload = run_cutover_fuzz(
            operations=args.operations,
            threads=args.threads,
            seed=args.seed,
            policy_file=policy_loc,
        )
        print(json.dumps(payload, ensure_ascii=False, indent=2))
        return 0 if payload["ok"] else 1
    elif args.subcommand == "fault-replay":
        raw = json.loads(Path(args.input).read_text(encoding="utf-8"))
        if isinstance(raw, dict) and "script" in raw:
            from .cutover_pin.service import CutoverCoordinator

            coordinator = CutoverCoordinator(db_location=args.db, policy_file=policy_loc)
            payload = {"mode": "fault_replay_script", **coordinator.run_script(raw["script"])}
        else:
            pipe = MaltKilnFeaturePipeline(db_location=args.db, policy_file=policy_loc)
            payload = {"mode": "fault_replay_sample", "result": pipe.execute_sample(args.input)}
    elif args.subcommand == "extract":
        pipe = MaltKilnFeaturePipeline(db_location=args.db, policy_file=args.policy)
        payload = pipe.execute_sample(args.input)
    elif args.subcommand == "upgrade-contract":
        pipe = MaltKilnFeaturePipeline(db_location=args.db, policy_file=args.policy)
        raw = json.loads(Path(args.input).read_text(encoding="utf-8"))
        payload = pipe.upgrade_contract(raw.get("contract_upgrade", raw))
    elif args.subcommand == "audit-trail":
        pipe = MaltKilnFeaturePipeline(db_location=args.db, policy_file=args.policy)
        summary = pipe.audit.summarize(pipe.vault.current_contract(), limit=args.limit)
        payload = {
            "live_epoch_id": summary.live_epoch_id,
            "live_config_hash": summary.live_config_hash,
            "in_memory_fallback": summary.in_memory_fallback,
            "total_frames": summary.total_frames,
            "subsystem_watch": list(summary.subsystem_watch),
        }
    else:
        parser.error(f"Unknown subcommand: {args.subcommand}")
        return 2
    print(json.dumps(payload, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
