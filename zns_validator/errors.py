"""Typed errors for the NVMe ZNS zone-transition validator.

Every failure carries a stable machine-readable ``code`` so that scenario
runners, CLI output and generated verification scripts can assert on the exact
failure class instead of matching human-readable text.
"""

from typing import Any, Dict, Optional


class ZnsError(Exception):
    """Base class for every explicit device/validator failure."""

    code = "ZNS_ERROR"

    def __init__(self, message: str = "", details: Optional[Dict[str, Any]] = None):
        super().__init__(message or self.code)
        self.message = message or self.code
        self.details: Dict[str, Any] = dict(details or {})

    def to_dict(self) -> Dict[str, Any]:
        return {"code": self.code, "message": self.message, "details": self.details}


class InvalidArgumentError(ZnsError):
    code = "INVALID_ARGUMENT"


class ZoneNotFoundError(ZnsError):
    code = "ZONE_NOT_FOUND"


class NamespaceNotFoundError(ZnsError):
    code = "NAMESPACE_NOT_FOUND"


class ZoneNotOwnedError(ZnsError):
    code = "ZONE_NOT_OWNED"


class OwnerMismatchError(ZnsError):
    """A request names an owner (namespace/tenant) that does not match."""

    code = "OWNER_MISMATCH"


class StaleGenerationError(ZnsError):
    """An event carries an older zone generation than the current incarnation.

    Old append, reset and completion events must never mutate the current
    owner, write pointer or generation.  The engine raises this before any
    state change for operations that are still executed synchronously.
    """

    code = "STALE_GENERATION"


class ZoneStateError(ZnsError):
    """A write/reset was attempted in a zone lifecycle state that forbids it."""

    code = "ZONE_STATE_INVALID"


class ZoneFullError(ZoneStateError):
    code = "ZONE_FULL"


class ZoneNotWritableError(ZoneStateError):
    code = "ZONE_NOT_WRITABLE"


class ZoneReadOnlyError(ZoneStateError):
    code = "ZONE_READ_ONLY"


class ZoneOfflineError(ZoneStateError):
    code = "ZONE_OFFLINE"


class ZoneBoundaryError(ZnsError):
    """An append would cross the zone capacity boundary."""

    code = "ZONE_BOUNDARY_EXCEEDED"


class ResetInFlightError(ZnsError):
    """A strict reset was requested while current-generation I/O is pending."""

    code = "RESET_IO_IN_FLIGHT"


class ZoneBusyError(ZnsError):
    """A zone with live data or pending I/O cannot be silently re-owned."""

    code = "ZONE_NOT_EMPTY"


class LimitExceededError(ZnsError):
    code = "LIMIT_EXCEEDED"


class ZoneLimitExceededError(LimitExceededError):
    code = "ZONE_LIMIT_EXCEEDED"


class NamespaceLimitExceededError(LimitExceededError):
    code = "NAMESPACE_LIMIT_EXCEEDED"


class TenantLimitExceededError(LimitExceededError):
    code = "TENANT_LIMIT_EXCEEDED"


class IOLimitExceededError(LimitExceededError):
    code = "IO_LIMIT_EXCEEDED"


class GCQueueLimitExceededError(LimitExceededError):
    code = "GC_QUEUE_LIMIT_EXCEEDED"


class WritePointerLimitError(LimitExceededError):
    code = "WRITE_POINTER_LIMIT"


class MappingNotFoundError(ZnsError):
    code = "MAPPING_NOT_FOUND"


class CrossTenantAccessError(ZnsError):
    code = "CROSS_TENANT_ACCESS"


class GCWatermarkError(ZnsError):
    code = "GC_WATERMARK"


class RecoveryError(ZnsError):
    code = "RECOVERY_REJECTED"


ERROR_CODE_BY_NAME = {
    cls.code: cls
    for cls in (
        ZnsError,
        InvalidArgumentError,
        ZoneNotFoundError,
        NamespaceNotFoundError,
        ZoneNotOwnedError,
        OwnerMismatchError,
        StaleGenerationError,
        ZoneStateError,
        ZoneFullError,
        ZoneNotWritableError,
        ZoneReadOnlyError,
        ZoneOfflineError,
        ZoneBoundaryError,
        ResetInFlightError,
        ZoneBusyError,
        LimitExceededError,
        ZoneLimitExceededError,
        NamespaceLimitExceededError,
        TenantLimitExceededError,
        IOLimitExceededError,
        GCQueueLimitExceededError,
        WritePointerLimitError,
        MappingNotFoundError,
        CrossTenantAccessError,
        GCWatermarkError,
        RecoveryError,
    )
}
