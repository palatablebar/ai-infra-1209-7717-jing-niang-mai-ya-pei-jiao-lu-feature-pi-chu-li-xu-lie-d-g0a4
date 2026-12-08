"""Contracts for malt kiln moisture feature translation and DAG cycle errors."""

from __future__ import annotations

from dataclasses import dataclass


class FeatureGraphCycleError(ValueError):
    """Raised when derived feature definitions contain a cyclic dependency."""

    def __init__(self, cycle_path: tuple[str, ...]) -> None:
        self.code = "FEATURE_GRAPH_CYCLE"
        self.cycle_path = cycle_path
        super().__init__(f"FEATURE_GRAPH_CYCLE: {' -> '.join(cycle_path)}")


class StaleSchemaContractError(RuntimeError):
    """Raised when schema bridge holds an outdated contract config_hash."""

    def __init__(self, cached_hash: str, live_hash: str) -> None:
        self.code = "CONTRACT_HASH_MISMATCH"
        self.cached_hash = cached_hash
        self.live_hash = live_hash
        super().__init__(
            f"CONTRACT_HASH_MISMATCH: bridge={cached_hash}, live={live_hash}"
        )


@dataclass(frozen=True)
class BridgedKilnVector:
    batch_id: str
    source_schema: str
    target_epoch: int
    config_hash: str
    dry_basis_ratio: float
    plenum_kelvin: float
    airflow_cfm: float
    moisture_bin: int
    kelvin_bin: int
    rebuilt_from_invalidation: bool
