"""Standard-library ThreadingHTTPServer and pure-function router for malt kiln features."""

from __future__ import annotations

import argparse
import json
import os
from dataclasses import asdict
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from .damper_outage_mux import DamperOutageMux, StaleMuxContractError
from .cutover_pin import CutoverCoordinator
from .cutover_pin.contracts import CohortPinImmutableError, CutoverVersionMismatchError
from .kiln_feat_audit import KilnFeatureAudit
from .kiln_ledger_store import (
    ContractEpochConflict,
    ContractEpochNotFound,
    FrameAlreadyEmitted,
    KilnLedgerStore,
)
from .kilnbed_welford_stat import KilnBedWelfordAnalyzer
from .malt_contract_vault import MaltContractVault
from .malt_drift_probe import MaltDriftProbe
from .malt_stream_guard import MaltStreamGuard
from .moisture_schema_bridge import (
    FeatureGraphCycleError,
    MoistureSchemaBridge,
    StaleSchemaContractError,
)
from .pipeline import MaltKilnFeaturePipeline
from .roast_batch_packer import RoastBatchPacker

API_ROUTE_TABLE: tuple[dict[str, str], ...] = (
    {"method": "GET", "path": "/healthz", "purpose": "Liveness and live contract epoch"},
    {"method": "GET", "path": "/routes", "purpose": "API route directory"},
    {"method": "POST", "path": "/api/stream/guard", "purpose": "Point-in-time stream guard"},
    {"method": "POST", "path": "/api/schema/bridge", "purpose": "Cross-version schema bridge & DAG check"},
    {"method": "POST", "path": "/api/kilnbed/stat", "purpose": "Welford kiln bed telemetry stats"},
    {"method": "POST", "path": "/api/damper/mux", "purpose": "Three-tier damper outage multiplexer"},
    {"method": "POST", "path": "/api/roast/pack", "purpose": "Batch-invariant roast sequence packer"},
    {"method": "POST", "path": "/api/contract/upgrade", "purpose": "Upgrade contract with optimistic lock"},
    {"method": "GET", "path": "/api/audit/frames", "purpose": "Inspect feature audit frames"},
    {"method": "POST", "path": "/api/drift/probe", "purpose": "PSI drift & ECE calibration probe"},
    {"method": "POST", "path": "/api/pipeline/frame", "purpose": "Full feature frame extraction pipeline"},
    {"method": "POST", "path": "/api/cutover/frame", "purpose": "Cohort-pinned frame with shared contract snapshot"},
    {"method": "POST", "path": "/api/cutover/batch", "purpose": "1000-message same-furnace cutover batch"},
    {"method": "POST", "path": "/api/cutover/reconcile", "purpose": "Equal-value cross-version common-feature reconciliation"},
    {"method": "GET", "path": "/api/cutover/pins", "purpose": "List cohort version pins and cutover events"},
    {"method": "POST", "path": "/api/contract/rollback", "purpose": "Roll back live contract epoch without rewriting frames/pins"},
)


def _cutover_coordinator(store: KilnLedgerStore, vault: MaltContractVault) -> CutoverCoordinator:
    return CutoverCoordinator(store=store, vault=vault)


def dispatch(
    method: str,
    path: str,
    payload: dict[str, Any] | None = None,
    db_path: str | Path = ":memory:",
    policy_path: str | Path | None = None,
) -> tuple[int, dict[str, Any]]:
    body = payload or {}
    clean_path = urlparse(path).path
    verb = method.upper()

    store = KilnLedgerStore(db_path)
    vault = MaltContractVault(store, policy_file=policy_path)
    live = vault.current_contract()

    try:
        if verb == "GET" and clean_path == "/healthz":
            return HTTPStatus.OK, {
                "status": "ok",
                "service": "malt_kiln_feats",
                "epoch_id": live.epoch_id,
                "schema_version": live.schema_version,
                "config_hash": live.config_hash,
                "in_memory_fallback": store.in_memory_fallback,
            }

        if verb == "GET" and clean_path == "/routes":
            return HTTPStatus.OK, {"routes": list(API_ROUTE_TABLE)}

        if verb == "POST" and clean_path == "/api/stream/guard":
            guard = MaltStreamGuard()
            split = guard.guard_stream(
                raw_records=body.get("history_records", []),
                as_of_epoch=int(body.get("as_of_epoch", 1700500000)),
            )
            return HTTPStatus.OK, {
                "as_of_epoch": split.as_of_epoch,
                "accepted_count": split.fitted_stats.accepted_count,
                "blocked_future_count": split.fitted_stats.blocked_future_count,
                "blocked_reason_codes": list(split.blocked_reason_codes),
                "standardized_history": list(split.standardized_history),
            }

        if verb == "POST" and clean_path == "/api/schema/bridge":
            bridge = MoistureSchemaBridge(cached_hash=str(body.get("cached_hash", "")))
            order = ()
            if "feature_graph" in body:
                order = bridge.validate_derivations(body["feature_graph"])
            vec = bridge.bridge_record(
                body.get("record", {}),
                contract=live,
                strict_cache=bool(body.get("strict_cache", False)),
            )
            return HTTPStatus.OK, {
                "topological_order": list(order),
                "bridged": asdict(vec),
            }

        if verb == "POST" and clean_path == "/api/kilnbed/stat":
            analyzer = KilnBedWelfordAnalyzer(eps=live.welford_eps)
            stat_vec = analyzer.analyze_cycle(
                batch_id=str(body.get("batch_id", "CYCLE-1")),
                bed_sequence=body.get("bed_sequence", []),
                valid_mask=body.get("valid_mask", []),
            )
            return HTTPStatus.OK, {
                "batch_id": stat_vec.batch_id,
                "active_steps": stat_vec.active_steps,
                "mean_z_vector": list(stat_vec.mean_z_vector),
                "summaries": [asdict(s) for s in stat_vec.summaries],
                "notes": list(stat_vec.notes),
            }

        if verb == "POST" and clean_path == "/api/damper/mux":
            mux = DamperOutageMux(cached_hash=str(body.get("cached_hash", "")))
            out = mux.multiplex(
                telemetry=body.get("telemetry", body),
                contract=live,
                strict_cache=bool(body.get("strict_cache", False)),
            )
            return HTTPStatus.OK, asdict(out)

        if verb == "POST" and clean_path == "/api/roast/pack":
            packer = RoastBatchPacker(eps=live.welford_eps)
            packed = packer.pack_batch(body.get("cycles", []))
            return HTTPStatus.OK, {
                "status_code": packed.status_code,
                "batch_size": packed.batch_size,
                "max_cycle_len": packed.max_cycle_len,
                "cycles": [
                    {
                        "batch_id": c.batch_id,
                        "valid_steps": c.valid_steps,
                        "channel_means": list(c.channel_means),
                        "pooled_mean_z": list(c.pooled_mean_z),
                    }
                    for c in packed.cycles
                ],
            }

        if verb == "POST" and clean_path == "/api/contract/upgrade":
            spec = vault.upgrade_from_payload(body, ts=int(body.get("recorded_ts", 1700500500)))
            return HTTPStatus.OK, {
                "contract": spec.as_dict(),
                "downstream_watch": vault.watch_states(),
            }

        if verb == "GET" and clean_path == "/api/audit/frames":
            audit = KilnFeatureAudit(store)
            summary = audit.summarize(live)
            return HTTPStatus.OK, {
                "live_epoch_id": summary.live_epoch_id,
                "live_config_hash": summary.live_config_hash,
                "in_memory_fallback": summary.in_memory_fallback,
                "total_frames": summary.total_frames,
                "synced_frames": summary.synced_frames,
                "stale_frames": summary.stale_frames,
                "subsystem_watch": list(summary.subsystem_watch),
            }

        if verb == "POST" and clean_path == "/api/drift/probe":
            probe = MaltDriftProbe()
            res = probe.probe(
                baseline_moisture=body.get("baseline_moisture", []),
                current_moisture=body.get("current_moisture", []),
                edges=body.get("edges", live.moisture_bin_edges),
                uncalibrated_probs=body.get("uncalibrated_probs", []),
                calibrated_probs=body.get("calibrated_probs", []),
                labels=body.get("labels", []),
            )
            return HTTPStatus.OK, {
                "psi_score": res.psi_score,
                "drift_severity": res.drift_severity,
                "positive_count": res.positive_count,
                "total_count": res.total_count,
                "pr_auc_proxy": res.pr_auc_proxy,
                "ece_uncalibrated": res.ece_uncalibrated,
                "ece_calibrated": res.ece_calibrated,
                "status_code": res.status_code,
            }

        if verb == "POST" and clean_path == "/api/pipeline/frame":
            pipe = MaltKilnFeaturePipeline(db_location=db_path, policy_file=policy_path)
            frame = pipe.build_feature_frame(
                live_telemetry=body.get("live_telemetry", body),
                history_records=body.get("history_records", []),
                as_of_epoch=body.get("as_of_epoch"),
                malt_variety=body.get("malt_variety"),
            )
            return HTTPStatus.OK, frame

        if verb == "POST" and clean_path == "/api/contract/rollback":
            target = int(body.get("target_epoch", body.get("epoch_id", 1)))
            spec = vault.rollback_to_epoch(
                target,
                ts=int(body.get("recorded_ts", 1700500600)),
                note=str(body.get("note", "CONTRACT_ROLLBACK")),
            )
            return HTTPStatus.OK, {
                "contract": spec.as_dict(),
                "downstream_watch": vault.watch_states(),
            }

        if verb == "GET" and clean_path == "/api/cutover/pins":
            coordinator = _cutover_coordinator(store, vault)
            return HTTPStatus.OK, {
                "pins": coordinator.pins_as_dicts(),
                "events": coordinator.events(limit=200),
                "live_epoch_id": live.epoch_id,
                "live_config_hash": live.config_hash,
            }

        if verb == "POST" and clean_path == "/api/cutover/frame":
            coordinator = _cutover_coordinator(store, vault)
            record = body.get("record", body)
            frame = coordinator.build_frame(
                record,
                cohort_key=body.get("cohort_key"),
                emitted_ts=body.get("emitted_ts"),
            )
            return HTTPStatus.OK, frame

        if verb == "POST" and clean_path == "/api/cutover/batch":
            coordinator = _cutover_coordinator(store, vault)
            messages = body.get("messages", body.get("records", []))
            result = coordinator.process_batch(
                messages, persist=bool(body.get("persist", True))
            )
            payload = result.summary()
            payload["frames"] = list(result.frames)
            return HTTPStatus.OK, payload

        if verb == "POST" and clean_path == "/api/cutover/reconcile":
            coordinator = _cutover_coordinator(store, vault)
            report = coordinator.reconcile_equal_value(
                body["before"],
                body["after"],
                before_cohort=body.get("before_cohort"),
                after_cohort=body.get("after_cohort"),
                before_epoch=body.get("before_epoch"),
                after_epoch=body.get("after_epoch"),
            )
            return HTTPStatus.OK, report

        return HTTPStatus.NOT_FOUND, {"error": "ENDPOINT_NOT_FOUND", "path": clean_path}

    except ContractEpochConflict as exc:
        return HTTPStatus.CONFLICT, {"error": exc.code, "detail": str(exc)}
    except ContractEpochNotFound as exc:
        return HTTPStatus.NOT_FOUND, {"error": exc.code, "detail": str(exc)}
    except CohortPinImmutableError as exc:
        return HTTPStatus.CONFLICT, {"error": exc.code, "detail": str(exc)}
    except FrameAlreadyEmitted as exc:
        return HTTPStatus.CONFLICT, {"error": exc.code, "detail": str(exc)}
    except CutoverVersionMismatchError as exc:
        return HTTPStatus.CONFLICT, {"error": exc.code, "detail": str(exc)}
    except (StaleSchemaContractError, StaleMuxContractError) as exc:
        return HTTPStatus.PRECONDITION_FAILED, {"error": exc.code, "detail": str(exc)}
    except FeatureGraphCycleError as exc:
        return HTTPStatus.UNPROCESSABLE_ENTITY, {"error": exc.code, "cycle_path": list(exc.cycle_path)}
    except (KeyError, ValueError) as exc:
        return HTTPStatus.BAD_REQUEST, {"error": "MALFORMED_REQUEST", "detail": str(exc)}


def build_http_handler(
    db_path: str | Path = ":memory:",
    policy_path: str | Path | None = None,
) -> type[BaseHTTPRequestHandler]:
    class KilnHttpHandler(BaseHTTPRequestHandler):
        def _reply(self, status: int, body: dict[str, Any]) -> None:
            encoded = json.dumps(body, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

        def do_GET(self) -> None:
            code, obj = dispatch("GET", self.path, None, db_path=db_path, policy_path=policy_path)
            self._reply(code, obj)

        def do_POST(self) -> None:
            size = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(size) if size > 0 else b"{}"
            try:
                parsed = json.loads(raw.decode("utf-8"))
            except json.JSONDecodeError as exc:
                self._reply(HTTPStatus.BAD_REQUEST, {"error": "INVALID_JSON", "detail": str(exc)})
                return
            code, obj = dispatch("POST", self.path, parsed, db_path=db_path, policy_path=policy_path)
            self._reply(code, obj)

        def log_message(self, format: str, *args: Any) -> None:
            return

    return KilnHttpHandler


def main() -> int:
    parser = argparse.ArgumentParser(description="Malt kiln feature compatibility HTTP server")
    parser.add_argument("--host", default=os.environ.get("KILN_BIND_HOST", "0.0.0.0"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("KILN_BIND_PORT", "8000")))
    parser.add_argument("--db", default=os.environ.get("MALT_KILN_DB", "/tmp/malt_kiln_feats.sqlite"))
    parser.add_argument("--policy", default=os.environ.get("MALT_KILN_POLICY", "configs/kiln_policy.json"))
    args = parser.parse_args()

    handler = build_http_handler(db_path=args.db, policy_path=args.policy)
    srv = ThreadingHTTPServer((args.host, args.port), handler)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        srv.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
