"""Translates v1/v2 malt kiln schemas, bins features, and detects cyclic derivations."""

from __future__ import annotations

from bisect import bisect_right
from typing import Any, Mapping, Sequence

from ..malt_contract_vault.contracts import KilnContractSpec
from .contracts import (
    BridgedKilnVector,
    FeatureGraphCycleError,
    StaleSchemaContractError,
)


def detect_feature_dependency_cycle(graph: Mapping[str, Sequence[str]]) -> tuple[str, ...] | None:
    """Three-color DFS detecting self-references or multi-node cycles in feature graphs."""
    state: dict[str, int] = {}  # 0=unvisited, 1=visiting, 2=done
    trail: list[str] = []

    def dfs(node: str) -> tuple[str, ...] | None:
        state[node] = 1
        trail.append(node)
        for dep in sorted(graph.get(node, ())):
            dep_state = state.get(dep, 0)
            if dep_state == 1:
                idx = trail.index(dep)
                return tuple(trail[idx:] + [dep])
            if dep_state == 0:
                found = dfs(dep)
                if found is not None:
                    return found
        trail.pop()
        state[node] = 2
        return None

    all_nodes = sorted(set(graph.keys()) | {d for deps in graph.values() for d in deps})
    for root_node in all_nodes:
        if state.get(root_node, 0) == 0:
            cycle = dfs(root_node)
            if cycle is not None:
                return cycle
    return None


def topological_feature_order(graph: Mapping[str, Sequence[str]]) -> tuple[str, ...]:
    cycle = detect_feature_dependency_cycle(graph)
    if cycle is not None:
        raise FeatureGraphCycleError(cycle)
    visited: set[str] = set()
    order: list[str] = []

    def visit(node: str) -> None:
        if node in visited:
            return
        visited.add(node)
        for dep in sorted(graph.get(node, ())):
            visit(dep)
        order.append(node)

    all_nodes = sorted(set(graph.keys()) | {d for deps in graph.values() for d in deps})
    for n in all_nodes:
        visit(n)
    return tuple(order)


def convert_legacy_to_drybasis(raw: Mapping[str, Any]) -> tuple[float, float, float, str]:
    tag = str(raw.get("schema_tag", "v1_kiln_legacy"))
    if "dry_basis_ratio" in raw and "plenum_kelvin" in raw:
        dry_ratio = max(0.001, min(0.5, float(raw["dry_basis_ratio"])))
        kelvin = max(250.0, float(raw["plenum_kelvin"]))
        cfm = float(raw.get("airflow_cfm", float(raw.get("fan_rpm", 800.0)) * 2.85))
        return dry_ratio, kelvin, cfm, tag

    wet_pct = float(raw.get("air_moisture_pct", 4.5))
    wet_frac = max(0.001, min(0.45, wet_pct / 100.0 if wet_pct > 1.0 else wet_pct))
    dry_ratio = wet_frac / (1.0 - wet_frac)
    temp_c = float(raw.get("plenum_temp_c", 78.0))
    kelvin = temp_c + 273.15
    cfm = float(raw.get("fan_rpm", 820.0)) * 2.85
    return dry_ratio, kelvin, cfm, tag


class MoistureSchemaBridge:
    """Bridges multi-generation kiln schemas and invalidates bins on contract hash changes."""

    def __init__(self, cached_hash: str = "") -> None:
        self._cached_hash = cached_hash
        self._m_edges: tuple[float, ...] = ()
        self._k_edges: tuple[float, ...] = ()
        self._hydrated = False
        self.rebuild_events = 0

    def sync_contract(self, contract: KilnContractSpec, strict: bool = False) -> bool:
        if self._cached_hash and self._cached_hash != contract.config_hash:
            if strict:
                raise StaleSchemaContractError(self._cached_hash, contract.config_hash)
            self._cached_hash = contract.config_hash
            self._m_edges = contract.moisture_bin_edges
            self._k_edges = contract.kelvin_bin_edges
            self._hydrated = True
            self.rebuild_events += 1
            return True
        if not self._cached_hash or not self._hydrated:
            self._cached_hash = contract.config_hash
            self._m_edges = contract.moisture_bin_edges
            self._k_edges = contract.kelvin_bin_edges
            self._hydrated = True
            return False
        return False

    def validate_derivations(self, graph: Mapping[str, Sequence[str]]) -> tuple[str, ...]:
        return topological_feature_order(graph)

    def bridge_record(
        self,
        raw: Mapping[str, Any],
        contract: KilnContractSpec,
        strict_cache: bool = False,
    ) -> BridgedKilnVector:
        rebuilt = self.sync_contract(contract, strict=strict_cache)
        dry_ratio, kelvin, cfm, src_tag = convert_legacy_to_drybasis(raw)
        m_bin = bisect_right(self._m_edges, dry_ratio)
        k_bin = bisect_right(self._k_edges, kelvin)
        return BridgedKilnVector(
            batch_id=str(raw.get("batch_id", "UNKNOWN")),
            source_schema=src_tag,
            target_epoch=contract.epoch_id,
            config_hash=contract.config_hash,
            dry_basis_ratio=dry_ratio,
            plenum_kelvin=kelvin,
            airflow_cfm=cfm,
            moisture_bin=m_bin,
            kelvin_bin=k_bin,
            rebuilt_from_invalidation=rebuilt,
        )

    def bridge_batch(
        self,
        records: Sequence[Mapping[str, Any]],
        contract: KilnContractSpec,
        strict_cache: bool = False,
    ) -> tuple[BridgedKilnVector, ...]:
        return tuple(self.bridge_record(rec, contract=contract, strict_cache=strict_cache) for rec in records)

    def describe_moisture_bin(self, bin_index: int, contract: KilnContractSpec) -> tuple[float | None, float | None]:
        edges = contract.moisture_bin_edges
        if bin_index <= 0:
            return None, edges[0]
        if bin_index >= len(edges):
            return edges[-1], None
        return edges[bin_index - 1], edges[bin_index]

    @staticmethod
    def drybasis_to_wet_pct(dry_ratio: float) -> float:
        if dry_ratio < 0.0:
            raise ValueError("INVALID_DRY_BASIS: ratio cannot be negative")
        return (dry_ratio / (1.0 + dry_ratio)) * 100.0
