"""CLI entrypoint for malt kiln feature compatibility, upgrades, and outage demos."""

from __future__ import annotations

import argparse
import json
import tempfile
from pathlib import Path
from typing import Sequence

from .kiln_ledger_store import ContractEpochConflict
from .pipeline import MaltKilnFeaturePipeline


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
    sub.add_parser("degraded", help="Run cycle rejection, OOD spike, and unwritable fallback demo")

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
    if args.subcommand == "demo":
        payload = run_demo_flow(args.db, args.policy)
    elif args.subcommand == "degraded":
        payload = run_degraded_flow(args.policy)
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
