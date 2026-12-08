"""Three-tier damper outage fallback multiplexer, confidence calibration, and OOD gate."""

from .contracts import (
    DamperMuxOutput,
    OutageTier,
    StaleMuxContractError,
)
from .service import DamperOutageMux, calibrate_health_probability

__all__ = [
    "DamperMuxOutput",
    "OutageTier",
    "StaleMuxContractError",
    "DamperOutageMux",
    "calibrate_health_probability",
]
