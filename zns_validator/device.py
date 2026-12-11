"""The simulated NVMe ZNS controller / zone device.

The controller owns the authoritative per-zone state: exactly one owner, one
generation and one write pointer per zone.  Every asynchronous event carries
the epoch it was issued in; the engine re-validates that epoch at apply time,
so a stale append, reset or completion can never touch a newer incarnation.

All mutating operations are serialized by a re-entrant lock, which makes the
engine safe to drive from real worker threads as well as deterministic
single-threaded scenario scripts.
"""

from __future__ import annotations

import base64
from collections import Counter, deque
import threading
from typing import Any, Callable, Dict, List, Optional, Tuple

from .errors import (
    GCQueueLimitExceededError,
    IOLimitExceededError,
    InvalidArgumentError,
    LimitExceededError,
    NamespaceLimitExceededError,
    OwnerMismatchError,
    ResetInFlightError,
    StaleGenerationError,
    TenantLimitExceededError,
    ZoneBusyError,
    ZoneBoundaryError,
    ZoneFullError,
    ZoneLimitExceededError,
    ZoneNotFoundError,
    ZoneNotOwnedError,
    ZoneOfflineError,
    ZoneReadOnlyError,
    ZoneNotWritableError,
)
from .gc import GarbageCollector
from .journal import MediaJournal, replay_journal, verify_extent_hash
from .model import (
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
    deterministic_payload,
    sha256_hex,
    WRITABLE_STATES,
)


class ZnsDevice:
    """In-memory ZNS controller with a durable media journal."""

    def __init__(
        self,
        limits: Optional[Limits] = None,
        block_bytes: int = 4096,
        journal: Optional[MediaJournal] = None,
        name: str = "zns-controller",
        gc_watermark: int = 2,
    ):
        if not isinstance(block_bytes, int) or block_bytes < 1:
            raise InvalidArgumentError("block_bytes must be a positive integer")
        self.limits = limits or Limits()
        self.block_bytes = block_bytes
        self.journal = journal or MediaJournal()
        self.name = name
        self.gc_watermark = int(gc_watermark)
        if not 0 <= self.gc_watermark <= self.limits.max_zones:
            raise InvalidArgumentError("gc_watermark out of range")

        self._lock = threading.RLock()
        self._zones: Dict[str, Zone] = {}
        self._namespaces: Dict[int, NamespaceInfo] = {}
        self._io: Dict[str, IORecord] = {}
        self._pending_count = 0
        self._gc_queue: "deque[GCTask]" = deque()

        self._zone_seq = 0
        self._ns_seq = 0
        self._io_seq = 0
        self._extent_seq = 0
        self._gc_seq = 0
        self._event_seq = 0

        self.events: "deque[DiagnosticEvent]" = deque(maxlen=self.limits.max_events)
        self.counters: Counter = Counter()
        self.gc = GarbageCollector(self, watermark=self.gc_watermark)

    # ------------------------------------------------------------------ #
    # Construction / persistence
    # ------------------------------------------------------------------ #

    @classmethod
    def from_journal(
        cls,
        journal: MediaJournal,
        limits: Optional[Limits] = None,
        block_bytes: int = 4096,
        name: str = "zns-controller",
        gc_watermark: int = 2,
    ) -> "ZnsDevice":
        """Rebuild a controller from a durable journal (hot reset path)."""
        device = cls(
            limits=limits,
            block_bytes=block_bytes,
            journal=journal,
            name=name,
            gc_watermark=gc_watermark,
        )
        replayed = replay_journal(journal, block_bytes=block_bytes)
        device._zones = replayed.zones
        device._namespaces = replayed.namespaces
        for nsid, info in replayed.namespaces.items():
            device._ns_seq = max(device._ns_seq, nsid)
        device._record("controller_restored", records_replayed=replayed.records_replayed,
                       zones=len(replayed.zones), namespaces=len(replayed.namespaces))
        return device

    def media_json(self) -> str:
        return self.journal.to_json()

    # ------------------------------------------------------------------ #
    # Event / statistics helpers
    # ------------------------------------------------------------------ #

    def _record(self, kind: str, **details: Any) -> DiagnosticEvent:
        self._event_seq += 1
        event = DiagnosticEvent(seq=self._event_seq, kind=kind, details=details)
        self.events.append(event)
        self.counters[kind] += 1
        return event

    def event_dicts(self) -> List[Dict[str, Any]]:
        return [event.to_dict() for event in self.events]

    # ------------------------------------------------------------------ #
    # Topology: zones and namespaces
    # ------------------------------------------------------------------ #

    def add_zone(
        self,
        zone_id: str,
        capacity_blocks: int,
        state: ZoneState = ZoneState.EMPTY,
        *,
        persist: bool = True,
    ) -> Zone:
        with self._lock:
            if not isinstance(zone_id, str) or not zone_id:
                raise InvalidArgumentError("zone_id must be a non-empty string")
            if zone_id in self._zones:
                raise InvalidArgumentError("zone already exists: %s" % zone_id)
            if not isinstance(capacity_blocks, int) or capacity_blocks < 1:
                raise InvalidArgumentError("capacity_blocks must be positive")
            if capacity_blocks > self.limits.max_zone_capacity_blocks:
                raise ZoneLimitExceededError(
                    "zone capacity %s exceeds max_zone_capacity_blocks %s"
                    % (capacity_blocks, self.limits.max_zone_capacity_blocks),
                    {"capacity_blocks": capacity_blocks,
                     "limit": self.limits.max_zone_capacity_blocks},
                )
            if len(self._zones) >= self.limits.max_zones:
                raise ZoneLimitExceededError(
                    "zone descriptor limit reached: %s" % self.limits.max_zones,
                    {"limit": self.limits.max_zones, "current": len(self._zones)},
                )
            parsed_state = ZoneState.parse(state)
            zone = Zone(
                zone_id=zone_id,
                capacity_blocks=capacity_blocks,
                state=parsed_state,
                backing=bytearray(capacity_blocks * self.block_bytes),
            )
            self._zones[zone_id] = zone
            self._zone_seq += 1
            if persist:
                self.journal.append(
                    "geometry",
                    zone_id=zone_id,
                    capacity_blocks=capacity_blocks,
                    block_bytes=self.block_bytes,
                )
            self._record("zone_added", zone_id=zone_id, capacity_blocks=capacity_blocks)
            return zone

    def seed_zone(
        self,
        zone_id: str,
        capacity_blocks: int,
        *,
        state: Any = ZoneState.EMPTY,
        nsid: Optional[int] = None,
        tenant_id: Optional[str] = None,
        generation: int = 0,
        write_pointer: int = 0,
    ) -> Zone:
        """Create a zone with an explicit initial incarnation (scenario fixtures).

        The geometry and owner claim are written to the journal with the given
        generation so a later hot reset reproduces the seeded state.
        """
        zone = self.add_zone(zone_id, capacity_blocks, state=state)
        with self._lock:
            if nsid is not None and tenant_id is not None:
                self.register_namespace(nsid, tenant_id)
                zone.nsid = nsid
                zone.tenant_id = tenant_id
                zone.generation = int(generation)
                if generation >= 1:
                    self.journal.append(
                        "owner_claim",
                        zone_id=zone_id,
                        nsid=nsid,
                        tenant=tenant_id,
                        generation=int(generation),
                    )
            if write_pointer:
                if not 0 <= write_pointer <= capacity_blocks:
                    raise InvalidArgumentError("seed write_pointer out of range")
                zone.write_pointer = int(write_pointer)
                if zone.state == ZoneState.EMPTY and write_pointer > 0:
                    zone.state = ZoneState.IMPLICIT_OPENED
                if write_pointer >= capacity_blocks:
                    zone.state = ZoneState.FULL
            return zone

    def register_namespace(self, nsid: int, tenant_id: str, name: str = "") -> NamespaceInfo:
        with self._lock:
            if not isinstance(nsid, int) or isinstance(nsid, bool) or nsid < 0:
                raise InvalidArgumentError("nsid must be a non-negative integer")
            if not tenant_id or not isinstance(tenant_id, str):
                raise InvalidArgumentError("tenant_id must be a non-empty string")
            existing = self._namespaces.get(nsid)
            if existing is not None:
                if existing.tenant_id != tenant_id:
                    raise OwnerMismatchError(
                        "nsid %s already owned by tenant %r, cannot register %r"
                        % (nsid, existing.tenant_id, tenant_id),
                        {"nsid": nsid, "existing_tenant": existing.tenant_id,
                         "requested_tenant": tenant_id},
                    )
                return existing
            if len(self._namespaces) >= self.limits.max_namespaces:
                raise NamespaceLimitExceededError(
                    "namespace limit reached: %s" % self.limits.max_namespaces,
                    {"limit": self.limits.max_namespaces, "current": len(self._namespaces)},
                )
            tenants = {info.tenant_id for info in self._namespaces.values()}
            if tenant_id not in tenants and len(tenants) >= self.limits.max_tenants:
                raise TenantLimitExceededError(
                    "tenant limit reached: %s" % self.limits.max_tenants,
                    {"limit": self.limits.max_tenants, "current": len(tenants)},
                )
            info = NamespaceInfo(nsid=nsid, tenant_id=tenant_id, name=name or "ns-%s" % nsid)
            self._namespaces[nsid] = info
            self._ns_seq = max(self._ns_seq, nsid)
            self.journal.append("namespace_register", nsid=nsid, tenant=tenant_id, name=info.name)
            self._record("namespace_registered", nsid=nsid, tenant=tenant_id)
            return info

    # ------------------------------------------------------------------ #
    # Lookups / tokens / counts
    # ------------------------------------------------------------------ #

    def get_zone(self, zone_id: str) -> Zone:
        zone = self._zones.get(zone_id)
        if zone is None:
            raise ZoneNotFoundError(
                "unknown zone: %s" % zone_id, {"zone_id": zone_id, "known": sorted(self._zones)}
            )
        return zone

    def zone_ids(self) -> List[str]:
        return sorted(self._zones)

    def list_zones(self) -> List[Zone]:
        return [self._zones[zid] for zid in sorted(self._zones)]

    def current_token(self, zone_id: str) -> ZoneToken:
        with self._lock:
            zone = self.get_zone(zone_id)
            return ZoneToken(zone.zone_id, zone.generation, zone.nsid, zone.tenant_id)

    def namespace(self, nsid: int) -> NamespaceInfo:
        info = self._namespaces.get(nsid)
        if info is None:
            from .errors import NamespaceNotFoundError

            raise NamespaceNotFoundError("unknown namespace: %s" % nsid, {"nsid": nsid})
        return info

    def pending_count(self, zone_id: Optional[str] = None) -> int:
        with self._lock:
            if zone_id is None:
                return self._pending_count
            return sum(
                1
                for record in self._io.values()
                if record.status == IOLifeStatus.PENDING and record.zone_id == zone_id
            )

    def gc_queue_depth(self) -> int:
        with self._lock:
            return len(self._gc_queue)

    def available_zone_count(self) -> int:
        """Zones in EMPTY lifecycle state (WP zero, no extents after reset)."""
        with self._lock:
            return sum(1 for zone in self._zones.values() if zone.state == ZoneState.EMPTY)

    def free_zone_count(self) -> int:
        return self.available_zone_count()

    def _check_incarnation(
        self,
        zone: Zone,
        generation: Optional[int],
        nsid: Optional[int],
        tenant_id: Optional[str],
    ) -> None:
        if generation is not None and generation != zone.generation:
            raise StaleGenerationError(
                "stale generation %s for zone %s; current generation is %s"
                % (generation, zone.zone_id, zone.generation),
                {
                    "zone_id": zone.zone_id,
                    "offered_generation": generation,
                    "current_generation": zone.generation,
                    "current_nsid": zone.nsid,
                    "current_tenant": zone.tenant_id,
                },
            )
        if nsid is not None and zone.nsid is not None and nsid != zone.nsid:
            raise OwnerMismatchError(
                "namespace %s is not the owner of zone %s (owner nsid=%s)"
                % (nsid, zone.zone_id, zone.nsid),
                {"zone_id": zone.zone_id, "requested_nsid": nsid, "owner_nsid": zone.nsid},
            )
        if tenant_id is not None and zone.tenant_id is not None and tenant_id != zone.tenant_id:
            raise OwnerMismatchError(
                "tenant %r is not the owner of zone %s (owner tenant=%r)"
                % (tenant_id, zone.zone_id, zone.tenant_id),
                {
                    "zone_id": zone.zone_id,
                    "requested_tenant": tenant_id,
                    "owner_tenant": zone.tenant_id,
                },
            )

    # ------------------------------------------------------------------ #
    # Zone lifecycle / ownership
    # ------------------------------------------------------------------ #

    def transition_state(self, zone_id: str, state: Any) -> Zone:
        """Management hook used by tests/scenarios to inject device states."""
        with self._lock:
            zone = self.get_zone(zone_id)
            zone.state = ZoneState.parse(state)
            self._record("zone_state_changed", zone_id=zone_id, state=zone.state.value)
            return zone

    def close_zone(self, zone_id: str) -> Zone:
        with self._lock:
            zone = self.get_zone(zone_id)
            if zone.state not in WRITABLE_STATES:
                raise ZoneStateError_(zone)
            zone.state = ZoneState.CLOSED
            self._record("zone_closed", zone_id=zone_id)
            return zone

    def open_zone(self, zone_id: str, explicit: bool = True) -> Zone:
        with self._lock:
            zone = self.get_zone(zone_id)
            if zone.state in (ZoneState.OFFLINE, ZoneState.READ_ONLY, ZoneState.FULL):
                raise ZoneStateError_(zone)
            zone.state = ZoneState.EXPLICIT_OPENED if explicit else ZoneState.IMPLICIT_OPENED
            self._record("zone_opened", zone_id=zone_id, explicit=explicit)
            return zone

    def claim_zone(
        self,
        zone_id: str,
        nsid: int,
        tenant_id: str,
        *,
        generation: Optional[int] = None,
        force_reset: bool = False,
        policy: ResetPolicy = ResetPolicy.FENCE,
    ) -> ClaimResult:
        """Assign a zone to one namespace/tenant.

        Re-owning a non-empty zone is refused unless the caller explicitly
        resets/reclaims it first (or passes ``force_reset``), preventing old
        tenant data from becoming visible to a new owner.
        """
        with self._lock:
            zone = self.get_zone(zone_id)
            self.register_namespace(nsid, tenant_id)
            self._check_incarnation(zone, generation, None, None)
            if zone.nsid == nsid and zone.tenant_id == tenant_id:
                return ClaimResult(zone_id, nsid, tenant_id, zone.generation, changed=False)

            has_data = bool(zone.extents) or zone.write_pointer > 0
            has_pending = self.pending_count(zone_id) > 0
            if zone.nsid is not None and (has_data or has_pending) and not force_reset:
                raise ZoneBusyError(
                    "zone %s is owned by nsid=%s tenant=%r and still holds data or I/O; "
                    "reset/reclaim before reassigning"
                    % (zone_id, zone.nsid, zone.tenant_id),
                    {
                        "zone_id": zone_id,
                        "current_nsid": zone.nsid,
                        "current_tenant": zone.tenant_id,
                        "has_data": has_data,
                        "pending": self.pending_count(zone_id),
                    },
                )

            if force_reset and (has_data or has_pending):
                self.reset_zone(zone_id, policy=policy)

            zone.nsid = nsid
            zone.tenant_id = tenant_id
            zone.generation += 1
            zone.state = ZoneState.EMPTY
            zone.write_pointer = 0
            zone.extents = []
            zone.backing = bytearray(zone.capacity_blocks * self.block_bytes)
            self.journal.append(
                "owner_claim",
                zone_id=zone_id,
                nsid=nsid,
                tenant=tenant_id,
                generation=zone.generation,
            )
            self._record(
                "owner_claim",
                zone_id=zone_id,
                nsid=nsid,
                tenant=tenant_id,
                generation=zone.generation,
                changed=True,
            )
            self.counters["claims"] += 1
            return ClaimResult(zone_id, nsid, tenant_id, zone.generation, changed=True)

    def reset_zone(
        self,
        zone_id: str,
        *,
        generation: Optional[int] = None,
        nsid: Optional[int] = None,
        tenant_id: Optional[str] = None,
        policy: ResetPolicy = ResetPolicy.STRICT,
        reason: str = "",
    ) -> ResetResult:
        """Reset a zone, opening a fresh generation.

        A stale reset token is rejected before anything changes.  Under
        STRICT policy outstanding current-generation I/O blocks the reset;
        under FENCE they are marked fenced so their later completions are
        recognized as stale no-ops.
        """
        if isinstance(policy, str):
                policy = ResetPolicy(policy)
        with self._lock:
            zone = self.get_zone(zone_id)
            # Fencing first: an old reset event must not change the new state.
            self._check_incarnation(zone, generation, nsid, tenant_id)
            if zone.state == ZoneState.OFFLINE:
                raise ZoneOfflineError("cannot reset offline zone %s" % zone_id, {"zone_id": zone_id})
            if zone.state == ZoneState.READ_ONLY:
                raise ZoneReadOnlyError("cannot reset read-only zone %s" % zone_id, {"zone_id": zone_id})

            pending_ids = [
                io_id
                for io_id, record in self._io.items()
                if record.status == IOLifeStatus.PENDING and record.zone_id == zone_id
            ]
            fenced_ids: List[str] = []
            if pending_ids:
                if policy == ResetPolicy.STRICT:
                    raise ResetInFlightError(
                        "reset of zone %s blocked by %d outstanding I/O: %s"
                        % (zone_id, len(pending_ids), ",".join(sorted(pending_ids))),
                        {"zone_id": zone_id, "io_ids": sorted(pending_ids), "policy": policy.value},
                    )
                for io_id in pending_ids:
                    record = self._io[io_id]
                    record.status = IOLifeStatus.FENCED
                    record.finished_seq = self._event_seq + 1
                    fenced_ids.append(io_id)
                    self._pending_count -= 1

            old_generation = zone.generation
            invalidated = [extent.extent_id for extent in zone.extents]
            zone.extents = []
            zone.backing = bytearray(zone.capacity_blocks * self.block_bytes)
            zone.write_pointer = 0
            zone.state = ZoneState.EMPTY
            zone.generation += 1

            self.journal.append(
                "zone_reset",
                zone_id=zone_id,
                old_generation=old_generation,
                new_generation=zone.generation,
                invalidated_extents=invalidated,
                fenced_io_ids=fenced_ids,
                reason=reason,
            )
            self._record(
                "zone_reset",
                zone_id=zone_id,
                old_generation=old_generation,
                new_generation=zone.generation,
                invalidated=invalidated,
                fenced=fenced_ids,
                policy=policy.value,
                reason=reason,
            )
            self.counters["resets"] += 1
            return ResetResult(
                zone_id=zone_id,
                old_generation=old_generation,
                new_generation=zone.generation,
                invalidated_extents=invalidated,
                fenced_io_ids=fenced_ids,
                policy=policy.value,
            )

    def drain_pending(self, zone_id: Optional[str] = None, *, success: bool = True) -> List[str]:
        """Deterministically complete all pending I/O (simulates waiting)."""
        completed: List[str] = []
        with self._lock:
            io_ids = [
                io_id
                for io_id, record in self._io.items()
                if record.status == IOLifeStatus.PENDING
                and (zone_id is None or record.zone_id == zone_id)
            ]
        for io_id in io_ids:
            self.complete_io(io_id, success=success)
            completed.append(io_id)
        return completed

    # ------------------------------------------------------------------ #
    # Append + completion
    # ------------------------------------------------------------------ #

    def append(self, request: AppendRequest) -> AppendResult:
        """Execute a zone append from a structured request."""
        with self._lock:
            zone = self.get_zone(request.zone_id)
            self._check_incarnation(
                zone, request.generation, request.nsid, request.tenant_id
            )
            if zone.nsid is None or zone.tenant_id is None:
                raise ZoneNotOwnedError(
                    "zone %s has no valid owner" % zone.zone_id, {"zone_id": zone.zone_id}
                )
            if request.nsid != zone.nsid or request.tenant_id != zone.tenant_id:
                # Defensive: _check_incarnation only compares when both sides set.
                raise OwnerMismatchError(
                    "append owner %s/%r does not match zone owner %s/%r"
                    % (request.nsid, request.tenant_id, zone.nsid, zone.tenant_id),
                    {"zone_id": zone.zone_id},
                )

            length = request.length_blocks
            if not isinstance(length, int) or isinstance(length, bool) or length <= 0:
                raise InvalidArgumentError("length_blocks must be a positive integer")
            if length > zone.capacity_blocks:
                raise ZoneBoundaryError(
                    "append length %s exceeds zone capacity %s"
                    % (length, zone.capacity_blocks),
                    {"zone_id": zone.zone_id, "length_blocks": length,
                     "capacity_blocks": zone.capacity_blocks},
                )

            state = zone.state
            if state == ZoneState.OFFLINE:
                raise ZoneOfflineError("append rejected: zone %s is offline" % zone.zone_id)
            if state == ZoneState.READ_ONLY:
                raise ZoneReadOnlyError("append rejected: zone %s is read-only" % zone.zone_id)
            if state == ZoneState.CLOSED:
                raise ZoneNotWritableError(
                    "append rejected: zone %s is closed; open or reset it first" % zone.zone_id
                )
            if state == ZoneState.FULL or zone.write_pointer >= zone.capacity_blocks:
                raise ZoneFullError(
                    "zone %s is full (write_pointer=%s capacity=%s); reset required"
                    % (zone.zone_id, zone.write_pointer, zone.capacity_blocks),
                    {"zone_id": zone.zone_id, "write_pointer": zone.write_pointer,
                     "capacity_blocks": zone.capacity_blocks},
                )
            if state not in WRITABLE_STATES:
                raise ZoneNotWritableError(
                    "append rejected in zone state %s" % state.value,
                    {"zone_id": zone.zone_id, "state": state.value},
                )

            end_pointer = zone.write_pointer + length
            if end_pointer > zone.capacity_blocks:
                raise ZoneBoundaryError(
                    "append of %s blocks at WP %s would cross capacity %s"
                    % (length, zone.write_pointer, zone.capacity_blocks),
                    {
                        "zone_id": zone.zone_id,
                        "write_pointer": zone.write_pointer,
                        "length_blocks": length,
                        "capacity_blocks": zone.capacity_blocks,
                    },
                )

            if self._pending_count >= self.limits.max_inflight:
                raise IOLimitExceededError(
                    "outstanding I/O limit reached: %s" % self.limits.max_inflight,
                    {"limit": self.limits.max_inflight, "current": self._pending_count},
                )

            self._io_seq += 1
            io_id = request.io_id or "io-%d" % self._io_seq
            if io_id in self._io:
                raise InvalidArgumentError("duplicate io_id: %s" % io_id)

            total_bytes = length * self.block_bytes
            if request.data is None:
                payload = deterministic_payload("%s:%s:%s" % (zone.zone_id, io_id, zone.generation),
                                               total_bytes)
            else:
                payload = bytes(request.data)
                if len(payload) != total_bytes:
                    raise InvalidArgumentError(
                        "data length %s does not match %s blocks * block_bytes %s"
                        % (len(payload), length, self.block_bytes),
                    )

            offset = zone.write_pointer
            record = IORecord(
                io_id=io_id,
                zone_id=zone.zone_id,
                generation=zone.generation,
                nsid=zone.nsid,
                tenant_id=zone.tenant_id,
                offset_blocks=offset,
                length_blocks=length,
                status=IOLifeStatus.PENDING,
                payload=payload,
                created_seq=self._event_seq + 1,
                data_nsid=request.data_nsid,
                data_tenant=request.data_tenant,
            )
            self._io[io_id] = record
            self._pending_count += 1

            # The append contract reserves its range and advances the single
            # write pointer exactly once, under the lock.
            zone.write_pointer = end_pointer
            if zone.state == ZoneState.EMPTY:
                zone.state = ZoneState.IMPLICIT_OPENED
            if zone.write_pointer >= zone.capacity_blocks:
                zone.state = ZoneState.FULL

            self._record(
                "append_reserved",
                io_id=io_id,
                zone_id=zone.zone_id,
                generation=zone.generation,
                owner_nsid=zone.nsid,
                tenant=zone.tenant_id,
                offset_blocks=offset,
                length_blocks=length,
                write_pointer=zone.write_pointer,
            )
            self.counters["appends_accepted"] += 1

            result = AppendResult(
                ok=True,
                io_id=io_id,
                zone_id=zone.zone_id,
                offset_blocks=offset,
                length_blocks=length,
                write_pointer=zone.write_pointer,
                generation=zone.generation,
                state=zone.state.value,
                committed=False,
            )

            if request.complete:
                completion = self.complete_io(io_id, success=True)
                result.committed = completion.applied
                result.extent_id = completion.extent_id
            return result

    def append_simple(
        self,
        zone_id: str,
        length_blocks: int,
        nsid: int,
        tenant_id: str,
        *,
        generation: Optional[int] = None,
        data: Optional[bytes] = None,
        io_id: Optional[str] = None,
        complete: bool = True,
        data_nsid: Optional[int] = None,
        data_tenant: Optional[str] = None,
    ) -> AppendResult:
        return self.append(
            AppendRequest(
                zone_id=zone_id,
                length_blocks=length_blocks,
                nsid=nsid,
                tenant_id=tenant_id,
                generation=generation,
                data=data,
                io_id=io_id,
                complete=complete,
                data_nsid=data_nsid,
                data_tenant=data_tenant,
            )
        )

    def complete_io(
        self,
        io_id: str,
        success: bool = True,
        *,
        data: Optional[bytes] = None,
    ) -> CompletionResult:
        """Apply an I/O completion with generation fencing.

        Unknown, duplicate, failed and fenced completions are reported rather
        than raised; in particular a late completion from a reset epoch is a
        stale no-op and never frees or rewrites current state.
        """
        with self._lock:
            record = self._io.get(io_id)
            if record is None:
                self.counters["completion_unknown"] += 1
                self._record("completion_unknown", io_id=io_id)
                return CompletionResult(
                    io_id=io_id, status="unknown", applied=False, stale=True,
                    reason="unknown_io_after_controller_reset",
                )

            if record.status == IOLifeStatus.COMPLETED:
                self.counters["completion_duplicate"] += 1
                return CompletionResult(
                    io_id=io_id, status="completed", applied=True, stale=False,
                    extent_id=record.extent_id, duplicate=True,
                )
            if record.status == IOLifeStatus.FAILED:
                return CompletionResult(
                    io_id=io_id, status="failed", applied=False, stale=False,
                    reason="io_already_failed",
                )
            if record.status == IOLifeStatus.FENCED:
                self.counters["stale_completions"] += 1
                self._record(
                    "stale_completion_ignored",
                    io_id=io_id,
                    zone_id=record.zone_id,
                    io_generation=record.generation,
                    reason="io_fenced_by_reset",
                )
                return CompletionResult(
                    io_id=io_id, status="stale_fenced", applied=False, stale=True,
                    reason="io_fenced_by_reset",
                )

            zone = self._zones.get(record.zone_id)
            if (
                zone is None
                or zone.generation != record.generation
                or zone.nsid != record.nsid
                or zone.tenant_id != record.tenant_id
            ):
                record.status = IOLifeStatus.FENCED
                record.finished_seq = self._event_seq + 1
                self._pending_count -= 1
                self.counters["stale_completions"] += 1
                self._record(
                    "stale_completion_ignored",
                    io_id=io_id,
                    zone_id=record.zone_id,
                    io_generation=record.generation,
                    current_generation=zone.generation if zone else None,
                    reason="epoch_changed_before_completion",
                )
                return CompletionResult(
                    io_id=io_id, status="stale_fenced", applied=False, stale=True,
                    reason="epoch_changed_before_completion",
                )

            self._event_seq += 1
            record.finished_seq = self._event_seq
            if not success:
                record.status = IOLifeStatus.FAILED
                record.error = "completion_reported_failure"
                self._pending_count -= 1
                self.counters["completions_failed"] += 1
                self.journal.append("append_failed", io_id=io_id, zone_id=record.zone_id,
                                    generation=record.generation)
                self._record("io_failed", io_id=io_id, zone_id=record.zone_id)
                return CompletionResult(io_id=io_id, status="failed", applied=False)

            payload = record.payload if data is None else bytes(data)
            if payload is None:
                payload = deterministic_payload(
                    "%s:%s:%s" % (record.zone_id, record.io_id, record.generation),
                    record.length_blocks * self.block_bytes,
                )
            digest = sha256_hex(payload)
            self._extent_seq += 1
            extent_id = "ext-%d" % self._extent_seq
            extent = Extent(
                extent_id=extent_id,
                zone_id=record.zone_id,
                generation=record.generation,
                nsid=record.data_nsid if record.data_nsid is not None else record.nsid,
                tenant_id=record.data_tenant if record.data_tenant is not None else record.tenant_id,
                offset_blocks=record.offset_blocks,
                length_blocks=record.length_blocks,
                io_id=record.io_id,
                sha256=digest,
                live=True,
            )
            zone.extents.append(extent)
            start = record.offset_blocks * self.block_bytes
            end = start + len(payload)
            if end > len(zone.backing):
                raise LimitExceededError("internal backing bounds violation")
            zone.backing[start:end] = payload

            record.status = IOLifeStatus.COMPLETED
            record.extent_id = extent_id
            self._pending_count -= 1
            self.counters["completions_applied"] += 1
            self.journal.append(
                "append_commit",
                zone_id=record.zone_id,
                generation=record.generation,
                nsid=extent.nsid,
                tenant=extent.tenant_id,
                owner_nsid=record.nsid,
                owner_tenant=record.tenant_id,
                io_id=record.io_id,
                extent_id=extent_id,
                offset_blocks=record.offset_blocks,
                length_blocks=record.length_blocks,
                sha256=digest,
                data_b64=base64.b64encode(payload).decode("ascii"),
            )
            self._record(
                "append_committed",
                io_id=io_id,
                extent_id=extent_id,
                zone_id=record.zone_id,
                generation=record.generation,
                offset_blocks=record.offset_blocks,
                length_blocks=record.length_blocks,
            )
            return CompletionResult(
                io_id=io_id, status="completed", applied=True, stale=False,
                extent_id=extent_id,
            )

    # ------------------------------------------------------------------ #
    # Reads / invalidation
    # ------------------------------------------------------------------ #

    def read_zone(
        self,
        zone_id: str,
        offset_blocks: int,
        length_blocks: int,
        *,
        generation: Optional[int] = None,
        nsid: Optional[int] = None,
        tenant_id: Optional[str] = None,
    ) -> bytes:
        with self._lock:
            zone = self.get_zone(zone_id)
            self._check_incarnation(zone, generation, nsid, tenant_id)
            if not isinstance(offset_blocks, int) or offset_blocks < 0:
                raise InvalidArgumentError("offset_blocks must be non-negative")
            if not isinstance(length_blocks, int) or length_blocks <= 0:
                raise InvalidArgumentError("length_blocks must be positive")
            end = offset_blocks + length_blocks
            if end > zone.capacity_blocks:
                raise ZoneBoundaryError("read range crosses zone capacity",
                                        {"zone_id": zone_id, "offset": offset_blocks,
                                         "length": length_blocks, "capacity": zone.capacity_blocks})
            start = offset_blocks * self.block_bytes
            stop = end * self.block_bytes
            return bytes(zone.backing[start:stop])

    def find_extent(self, extent_id: str) -> Tuple[Zone, Extent]:
        with self._lock:
            for zone in self._zones.values():
                for extent in zone.extents:
                    if extent.extent_id == extent_id:
                        return zone, extent
            from .errors import MappingNotFoundError

            raise MappingNotFoundError("unknown extent: %s" % extent_id, {"extent_id": extent_id})

    def verify_extent(self, extent_id: str) -> bool:
        with self._lock:
            zone, extent = self.find_extent(extent_id)
            return verify_extent_hash(zone, extent, self.block_bytes)

    def invalidate_extent(self, extent_id: str) -> Extent:
        with self._lock:
            zone, extent = self.find_extent(extent_id)
            extent.live = False
            self.journal.append("extent_dead", zone_id=zone.zone_id, extent_id=extent_id,
                                generation=zone.generation)
            self._record("extent_invalidated", extent_id=extent_id, zone_id=zone.zone_id)
            return extent

    # ------------------------------------------------------------------ #
    # GC queue
    # ------------------------------------------------------------------ #

    def enqueue_gc(self, zone_id: str, reason: str = "manual", priority: int = 0) -> GCTask:
        with self._lock:
            self.get_zone(zone_id)
            if len(self._gc_queue) >= self.limits.max_gc_queue:
                raise GCQueueLimitExceededError(
                    "GC queue limit reached: %s" % self.limits.max_gc_queue,
                    {"limit": self.limits.max_gc_queue, "current": len(self._gc_queue)},
                )
            self._gc_seq += 1
            task = GCTask(
                task_id="gc-%d" % self._gc_seq,
                zone_id=zone_id,
                reason=reason,
                seq=self._gc_seq,
                priority=priority,
            )
            self._gc_queue.append(task)
            self._record("gc_enqueued", task_id=task.task_id, zone_id=zone_id, reason=reason)
            return task

    def pop_gc_task(self) -> Optional[GCTask]:
        with self._lock:
            if not self._gc_queue:
                return None
            return self._gc_queue.popleft()

    def gc_tasks(self) -> List[GCTask]:
        with self._lock:
            return list(self._gc_queue)

    # ------------------------------------------------------------------ #
    # Invariant verification
    # ------------------------------------------------------------------ #

    def invariant_report(self) -> Dict[str, Any]:
        """Check every hard invariant; returns ``ok`` plus violation strings."""
        violations: List[str] = []
        with self._lock:
            if len(self._zones) > self.limits.max_zones:
                violations.append("zone descriptor cap exceeded")
            if len(self._namespaces) > self.limits.max_namespaces:
                violations.append("namespace cap exceeded")
            if self._pending_count > self.limits.max_inflight:
                violations.append("pending I/O cap exceeded")
            if len(self._gc_queue) > self.limits.max_gc_queue:
                violations.append("GC queue cap exceeded")

            pending_seen = 0
            for io_id, record in self._io.items():
                if record.status == IOLifeStatus.PENDING:
                    pending_seen += 1
                    zone = self._zones.get(record.zone_id)
                    if zone is None:
                        violations.append("pending io %s references missing zone" % io_id)
                    elif (
                        zone.generation != record.generation
                        or zone.nsid != record.nsid
                        or zone.tenant_id != record.tenant_id
                    ):
                        violations.append("pending io %s fences mismatch" % io_id)
            if pending_seen != self._pending_count:
                violations.append("pending counter mismatch: %d vs %d"
                                  % (pending_seen, self._pending_count))

            for zone in self._zones.values():
                if not 0 <= zone.write_pointer <= zone.capacity_blocks:
                    violations.append("zone %s write pointer out of range" % zone.zone_id)
                seen_ranges: List[Tuple[int, int]] = []
                for extent in zone.extents:
                    if extent.generation != zone.generation:
                        violations.append("extent %s generation mismatch in %s"
                                          % (extent.extent_id, zone.zone_id))
                    end = extent.offset_blocks + extent.length_blocks
                    if extent.offset_blocks < 0 or end > zone.capacity_blocks:
                        violations.append("extent %s out of bounds in %s"
                                          % (extent.extent_id, zone.zone_id))
                    for start, stop in seen_ranges:
                        if extent.offset_blocks < stop and start < end:
                            violations.append("overlapping extents in %s" % zone.zone_id)
                    seen_ranges.append((extent.offset_blocks, end))
                    if extent.live and not verify_extent_hash(zone, extent, self.block_bytes):
                        violations.append("hash mismatch for extent %s" % extent.extent_id)
                if zone.state == ZoneState.FULL and zone.write_pointer < zone.capacity_blocks:
                    violations.append("zone %s marked FULL but WP below capacity" % zone.zone_id)

        return {"ok": not violations, "violations": violations}

    def snapshot(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "name": self.name,
                "block_bytes": self.block_bytes,
                "limits": self.limits.to_dict(),
                "zones": [zone.to_dict() for zone in self.list_zones()],
                "namespaces": [info.to_dict() for info in self._namespaces.values()],
                "pending_io": self._pending_count,
                "gc_queue_depth": len(self._gc_queue),
                "available_zones": self.available_zone_count(),
                "journal_records": len(self.journal),
                "counters": dict(self.counters),
            }


def ZoneStateError_(zone: Zone) -> ZoneStateError:
    if zone.state == ZoneState.READ_ONLY:
        return ZoneReadOnlyError("zone %s is read-only" % zone.zone_id)
    if zone.state == ZoneState.OFFLINE:
        return ZoneOfflineError("zone %s is offline" % zone.zone_id)
    return ZoneNotWritableError("zone %s is not writable in state %s"
                                % (zone.zone_id, zone.state.value))
