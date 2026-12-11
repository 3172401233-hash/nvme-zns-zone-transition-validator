"""Domain model for the ZNS zone-transition simulator.

Sizes are expressed in integer *blocks*.  A controller has a fixed
``block_bytes`` geometry; every zone has a fixed ``capacity_blocks`` so the
write pointer is always bounded by real geometry.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional, Tuple


PACKAGE_NAME = "zns_validator"
VERSION = "1.0.0"

GC_OWNER_NSID = 0
GC_TENANT_ID = "__gc__"


class ZoneState(str, Enum):
    """NVMe ZNS zone lifecycle states relevant to the transition engine."""

    EMPTY = "empty"
    IMPLICIT_OPENED = "implicit_opened"
    EXPLICIT_OPENED = "explicit_opened"
    CLOSED = "closed"
    FULL = "full"
    READ_ONLY = "read_only"
    OFFLINE = "offline"

    @classmethod
    def parse(cls, value: Any) -> "ZoneState":
        if isinstance(value, ZoneState):
            return value
        text = str(value).strip().lower()
        for state in cls:
            if state.value == text or state.name.lower() == text:
                return state
        raise ValueError("unknown zone state: %r" % (value,))


#: States from which a zone append is accepted.  EMPTY is implicitly opened by
#: the first append, exactly like a real ZNS device.
WRITABLE_STATES: Tuple[ZoneState, ...] = (
    ZoneState.EMPTY,
    ZoneState.IMPLICIT_OPENED,
    ZoneState.EXPLICIT_OPENED,
)


class ResetPolicy(str, Enum):
    """How a reset treats I/O that is still outstanding in the epoch."""

    STRICT = "strict"
    """Refuse the reset with RESET_IO_IN_FLIGHT until the I/O drains."""

    FENCE = "fence"
    """Fence outstanding I/O: their late completions become stale no-ops."""


class IOLifeStatus(str, Enum):
    PENDING = "pending"
    COMPLETED = "completed"
    FAILED = "failed"
    FENCED = "fenced"


@dataclass(frozen=True)
class Limits:
    """Hard, injectable caps for every bounded structure in the device."""

    max_zones: int = 64
    max_namespaces: int = 16
    max_tenants: int = 32
    max_inflight: int = 256
    max_gc_queue: int = 128
    max_zone_capacity_blocks: int = 4096
    max_events: int = 20000

    def __post_init__(self) -> None:
        for name in (
            "max_zones",
            "max_namespaces",
            "max_tenants",
            "max_inflight",
            "max_gc_queue",
            "max_zone_capacity_blocks",
            "max_events",
        ):
            value = getattr(self, name)
            if not isinstance(value, int) or isinstance(value, bool) or value < 1:
                raise ValueError("limits.%s must be a positive integer" % name)

    def to_dict(self) -> Dict[str, int]:
        return {
            "max_zones": self.max_zones,
            "max_namespaces": self.max_namespaces,
            "max_tenants": self.max_tenants,
            "max_inflight": self.max_inflight,
            "max_gc_queue": self.max_gc_queue,
            "max_zone_capacity_blocks": self.max_zone_capacity_blocks,
            "max_events": self.max_events,
        }


@dataclass
class NamespaceInfo:
    nsid: int
    tenant_id: str
    name: str = ""

    def to_dict(self) -> Dict[str, Any]:
        return {"nsid": self.nsid, "tenant": self.tenant_id, "name": self.name}


@dataclass
class ZoneToken:
    """Fencing token identifying one exact owner/epoch of a zone."""

    zone_id: str
    generation: int
    nsid: Optional[int]
    tenant_id: Optional[str]

    def to_dict(self) -> Dict[str, Any]:
        return {
            "zone_id": self.zone_id,
            "generation": self.generation,
            "nsid": self.nsid,
            "tenant": self.tenant_id,
        }


@dataclass
class Extent:
    """A durably committed, byte-range tagged with its data owner."""

    extent_id: str
    zone_id: str
    generation: int
    nsid: Optional[int]
    tenant_id: Optional[str]
    offset_blocks: int
    length_blocks: int
    io_id: str
    sha256: str
    live: bool = True
    relocated_from: Optional[str] = None

    @property
    def end_blocks(self) -> int:
        return self.offset_blocks + self.length_blocks

    def to_dict(self) -> Dict[str, Any]:
        return {
            "extent_id": self.extent_id,
            "zone_id": self.zone_id,
            "generation": self.generation,
            "nsid": self.nsid,
            "tenant": self.tenant_id,
            "offset_blocks": self.offset_blocks,
            "length_blocks": self.length_blocks,
            "io_id": self.io_id,
            "sha256": self.sha256,
            "live": self.live,
            "relocated_from": self.relocated_from,
        }


@dataclass
class Zone:
    zone_id: str
    capacity_blocks: int
    state: ZoneState = ZoneState.EMPTY
    nsid: Optional[int] = None
    tenant_id: Optional[str] = None
    generation: int = 0
    write_pointer: int = 0
    extents: List[Extent] = field(default_factory=list)
    backing: bytearray = field(default_factory=bytearray)

    @property
    def free_blocks(self) -> int:
        return self.capacity_blocks - self.write_pointer

    def live_blocks(self) -> int:
        return sum(e.length_blocks for e in self.extents if e.live)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "zone_id": self.zone_id,
            "capacity_blocks": self.capacity_blocks,
            "state": self.state.value,
            "nsid": self.nsid,
            "tenant": self.tenant_id,
            "generation": self.generation,
            "write_pointer": self.write_pointer,
            "free_blocks": self.free_blocks,
            "live_blocks": self.live_blocks(),
            "extent_count": len(self.extents),
        }


@dataclass
class IORecord:
    io_id: str
    zone_id: str
    generation: int
    nsid: Optional[int]
    tenant_id: Optional[str]
    offset_blocks: int
    length_blocks: int
    status: IOLifeStatus
    payload: Optional[bytes]
    created_seq: int
    finished_seq: Optional[int] = None
    extent_id: Optional[str] = None
    error: Optional[str] = None
    data_nsid: Optional[int] = None
    data_tenant: Optional[str] = None


@dataclass
class AppendRequest:
    zone_id: str
    length_blocks: int
    nsid: int
    tenant_id: str
    generation: Optional[int] = None
    data: Optional[bytes] = None
    io_id: Optional[str] = None
    complete: bool = True
    data_nsid: Optional[int] = None
    data_tenant: Optional[str] = None
    lba: Optional[int] = None


@dataclass
class AppendResult:
    ok: bool
    io_id: str
    zone_id: str
    offset_blocks: int
    length_blocks: int
    write_pointer: int
    generation: int
    state: str
    committed: bool
    extent_id: Optional[str] = None
    duplicate: bool = False

    def to_dict(self) -> Dict[str, Any]:
        return {
            "ok": self.ok,
            "io_id": self.io_id,
            "zone_id": self.zone_id,
            "offset_blocks": self.offset_blocks,
            "length_blocks": self.length_blocks,
            "write_pointer": self.write_pointer,
            "generation": self.generation,
            "state": self.state,
            "committed": self.committed,
            "extent_id": self.extent_id,
            "duplicate": self.duplicate,
        }


@dataclass
class CompletionResult:
    io_id: str
    status: str
    applied: bool
    stale: bool
    reason: str = ""
    extent_id: Optional[str] = None
    duplicate: bool = False

    def to_dict(self) -> Dict[str, Any]:
        return {
            "io_id": self.io_id,
            "status": self.status,
            "applied": self.applied,
            "stale": self.stale,
            "reason": self.reason,
            "extent_id": self.extent_id,
            "duplicate": self.duplicate,
        }


@dataclass
class ResetResult:
    zone_id: str
    old_generation: int
    new_generation: int
    invalidated_extents: List[str] = field(default_factory=list)
    fenced_io_ids: List[str] = field(default_factory=list)
    policy: str = ResetPolicy.STRICT.value

    def to_dict(self) -> Dict[str, Any]:
        return {
            "zone_id": self.zone_id,
            "old_generation": self.old_generation,
            "new_generation": self.new_generation,
            "invalidated_extents": list(self.invalidated_extents),
            "fenced_io_ids": list(self.fenced_io_ids),
            "policy": self.policy,
        }


@dataclass
class ClaimResult:
    zone_id: str
    nsid: int
    tenant_id: str
    generation: int
    changed: bool

    def to_dict(self) -> Dict[str, Any]:
        return {
            "zone_id": self.zone_id,
            "nsid": self.nsid,
            "tenant": self.tenant_id,
            "generation": self.generation,
            "changed": self.changed,
        }


@dataclass
class GCTask:
    task_id: str
    zone_id: str
    reason: str
    seq: int
    priority: int = 0

    def to_dict(self) -> Dict[str, Any]:
        return {
            "task_id": self.task_id,
            "zone_id": self.zone_id,
            "reason": self.reason,
            "seq": self.seq,
            "priority": self.priority,
        }


@dataclass
class DiagnosticEvent:
    seq: int
    kind: str
    details: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return {"seq": self.seq, "kind": self.kind, "details": self.details}


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def deterministic_payload(seed: str, length_bytes: int) -> bytes:
    """Return a stable non-zero payload for simulator writes."""
    if length_bytes <= 0:
        return b""
    pattern = hashlib.sha256(seed.encode("utf-8")).digest()
    repeats = (length_bytes + len(pattern) - 1) // len(pattern)
    return (pattern * repeats)[:length_bytes]
