"""Malt feature contract registry with optimistic locking and config-hash propagation."""

from .contracts import (
    CONTRACT_BOUND_SUBSYSTEMS,
    ContractUpgradeRequest,
    KilnContractSpec,
)
from .service import MaltContractVault

__all__ = [
    "CONTRACT_BOUND_SUBSYSTEMS",
    "ContractUpgradeRequest",
    "KilnContractSpec",
    "MaltContractVault",
]
