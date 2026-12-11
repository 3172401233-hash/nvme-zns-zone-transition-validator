"""NVMe ZNS zone-transition validator.

A deterministic, standard-library-only simulator and validator for the
generation-fenced zone append/reset/completion lifecycle, multi-tenant
isolation, hot-reset recovery reconciliation and GC watermark/throughput
enforcement.

The fastest way to explore the public API::

    from zns_validator import (
        ZnsDevice, Limits, AppendRequest, ResetPolicy,
        HostMappingTable, reconcile, hot_reset, run_benchmark, run_scenario,
    )

Run the test suite with the standard library only::

    python3 -m unittest discover -s tests -v

Run a scenario file or the built-in bug-sequence demo::

    python3 -m zns_validator examples/scenario_bug_sequence.json
    python3 -m zns_validator demo
    python3 -m zns_validator benchmark
"""

from .device import ZnsDevice
from .errors import (
    ERROR_CODE_BY_NAME,
    GCQueueLimitExceededError,
    GCWatermarkError,
    IOLimitExceededError,
    InvalidArgumentError,
    LimitExceededError,
    MappingNotFoundError,
    NamespaceLimitExceededError,
    NamespaceNotFoundError,
    OwnerMismatchError,
    RecoveryError,
    ResetInFlightError,
    StaleGenerationError,
    TenantLimitExceededError,
    ZoneBusyError,
    ZoneBoundaryError,
    ZoneFullError,
    ZoneLimitExceededError,
    ZoneNotFoundError,
    ZoneNotOwnedError,
    ZoneNotWritableError,
    ZoneOfflineError,
    ZoneReadOnlyError,
    ZoneStateError,
    ZnsError,
)
from .gc import GCReport, GarbageCollector, Relocation
from .host import HostMappingTable, HostZoneRecord, MappingEntry
from .journal import MediaJournal, replay_journal
from .model import (
    GC_OWNER_NSID,
    GC_TENANT_ID,
    VERSION,
    AppendRequest,
    AppendResult,
    ClaimResult,
    CompletionResult,
    DiagnosticEvent,
    Extent,
    GCTask,
    IOLifeStatus,
    IORecord,
    Limits,
    NamespaceInfo,
    ResetPolicy,
    ResetResult,
    Zone,
    ZoneState,
    ZoneToken,
)
from .errors import CrossTenantAccessError
from .recovery import RecoveryReport, ZoneReconciliation, hot_reset, reconcile
from .scenario import BUILTIN_BUG_SEQUENCE, ScenarioRunner, run_scenario, run_scenario_file
from .workload import BenchmarkConfig, THROUGHPUT_THRESHOLD, run_benchmark

__version__ = VERSION

__all__ = [
    "ZnsDevice",
    "ZnsError",
    "ERROR_CODE_BY_NAME",
    "InvalidArgumentError",
    "ZoneNotFoundError",
    "NamespaceNotFoundError",
    "ZoneNotOwnedError",
    "OwnerMismatchError",
    "StaleGenerationError",
    "ZoneStateError",
    "ZoneFullError",
    "ZoneNotWritableError",
    "ZoneReadOnlyError",
    "ZoneOfflineError",
    "ZoneBoundaryError",
    "ResetInFlightError",
    "ZoneBusyError",
    "LimitExceededError",
    "ZoneLimitExceededError",
    "NamespaceLimitExceededError",
    "TenantLimitExceededError",
    "IOLimitExceededError",
    "GCQueueLimitExceededError",
    "MappingNotFoundError",
    "CrossTenantAccessError",
    "GCWatermarkError",
    "RecoveryError",
    "GarbageCollector",
    "GCReport",
    "Relocation",
    "HostMappingTable",
    "HostZoneRecord",
    "MappingEntry",
    "MediaJournal",
    "replay_journal",
    "ZoneState",
    "ResetPolicy",
    "IOLifeStatus",
    "Limits",
    "NamespaceInfo",
    "Zone",
    "ZoneToken",
    "Extent",
    "IORecord",
    "AppendRequest",
    "AppendResult",
    "CompletionResult",
    "ResetResult",
    "ClaimResult",
    "GCTask",
    "DiagnosticEvent",
    "GC_OWNER_NSID",
    "GC_TENANT_ID",
    "hot_reset",
    "reconcile",
    "RecoveryReport",
    "ZoneReconciliation",
    "ScenarioRunner",
    "run_scenario",
    "run_scenario_file",
    "BUILTIN_BUG_SEQUENCE",
    "BenchmarkConfig",
    "THROUGHPUT_THRESHOLD",
    "run_benchmark",
    "__version__",
]
