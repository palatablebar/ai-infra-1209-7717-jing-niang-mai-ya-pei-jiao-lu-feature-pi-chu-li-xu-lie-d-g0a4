"""Same-furnace contract cutover pinning, canonical common features, and shared-snapshot framing.

Public entrypoints:
    CutoverCoordinator      facade used by the pipeline / CLI / HTTP routes
    CutoverPinRegistry      thread-safe cohort -> immutable contract pin registry
    CutoverFrameEngine      builds one frame with one snapshot for bridge + damper mux
    CutoverBatchProcessor   lean 1000-message batch path
    canonicalize_message    version-independent physical common features
    run_cutover_benchmark   P95 / memory budget harness (see .benchmark)
    run_cutover_fuzz        concurrent upgrade/rollback adversarial replay
    build_cutover_demo      narrative same-furnace cutover scenario

Short aliases (CommonFeatures / VersionPin / CohortPinRegistry / ...) are provided
for callers that prefer the vocabulary of the requirement card.
"""

from .contracts import (
    PIN_EXPLICIT_OPEN,
    PIN_FIRST_MESSAGE_LIVE,
    PIN_REOPENED_LEDGER,
    PIN_REPLAY,
    PIN_SOURCES,
    CanonicalCommonFeatures,
    CohortPinImmutableError,
    CohortVersionPin,
    CutoverBatchResult,
    CutoverVersionMismatchError,
)
from .service import (
    CutoverBatchProcessor,
    CutoverCoordinator,
    CutoverFrameEngine,
    CutoverPinRegistry,
    bin_index_for,
    bin_range_for,
    canonicalize_message,
    immutable_contract_snapshot,
    process_cutover_messages,
    resolve_emitted_ts,
)

# Vocabulary aliases -----------------------------------------------------------
CommonFeatures = CanonicalCommonFeatures
CommonFeatureVector = CanonicalCommonFeatures
VersionPin = CohortVersionPin
CohortPin = CohortVersionPin
CohortPinRegistry = CutoverPinRegistry
VersionPinRegistry = CutoverPinRegistry
VersionCutoverCoordinator = CutoverCoordinator
FurnaceCutoverCoordinator = CutoverCoordinator
CutoverService = CutoverCoordinator
CutoverEngine = CutoverFrameEngine
BatchCutoverProcessor = CutoverBatchProcessor

__all__ = [
    "PIN_EXPLICIT_OPEN",
    "PIN_FIRST_MESSAGE_LIVE",
    "PIN_REOPENED_LEDGER",
    "PIN_REPLAY",
    "PIN_SOURCES",
    "CanonicalCommonFeatures",
    "CohortPinImmutableError",
    "CohortVersionPin",
    "CutoverBatchResult",
    "CutoverVersionMismatchError",
    "CutoverBatchProcessor",
    "CutoverCoordinator",
    "CutoverFrameEngine",
    "CutoverPinRegistry",
    "bin_index_for",
    "bin_range_for",
    "canonicalize_message",
    "immutable_contract_snapshot",
    "process_cutover_messages",
    "resolve_emitted_ts",
    "CommonFeatures",
    "CommonFeatureVector",
    "VersionPin",
    "CohortPin",
    "CohortPinRegistry",
    "VersionPinRegistry",
    "VersionCutoverCoordinator",
    "FurnaceCutoverCoordinator",
    "CutoverService",
    "CutoverEngine",
    "BatchCutoverProcessor",
]
