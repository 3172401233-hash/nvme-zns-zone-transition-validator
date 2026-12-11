"""Host-side logical-to-physical mapping state.

The host keeps LBA mappings and its own view of each zone's generation and
write pointer.  After a device hot reset this view may diverge from the
controller's media-replayed state; :mod:`zns_validator.recovery` reconciles
the two explicitly instead of silently trusting either side.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

from .errors import CrossTenantAccessError, MappingNotFoundError
from .model import AppendResult, CompletionResult


@dataclass
class MappingEntry:
    nsid: int
    lba: int
    tenant_id: str
    zone_id: str
    offset_blocks: int
    length_blocks: int
    generation: int
    extent_id: str
    sha256: str = ""
    dead: bool = False

    def key(self) -> Tuple[int, int]:
        return (self.nsid, self.lba)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "nsid": self.nsid,
            "lba": self.lba,
            "tenant": self.tenant_id,
            "zone_id": self.zone_id,
            "offset_blocks": self.offset_blocks,
            "length_blocks": self.length_blocks,
            "generation": self.generation,
            "extent_id": self.extent_id,
            "sha256": self.sha256,
            "dead": self.dead,
        }


@dataclass
class HostZoneRecord:
    zone_id: str
    nsid: Optional[int]
    tenant_id: Optional[str]
    generation: int
    write_pointer: int
    capacity_blocks: Optional[int] = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "zone_id": self.zone_id,
            "nsid": self.nsid,
            "tenant": self.tenant_id,
            "generation": self.generation,
            "write_pointer": self.write_pointer,
            "capacity_blocks": self.capacity_blocks,
        }


class HostMappingTable:
    """Per-namespace LBA mappings.  Namespaces are isolated key spaces."""

    def __init__(self) -> None:
        self._entries: Dict[Tuple[int, int], MappingEntry] = {}
        # extent_id -> (nsid, lba) for GC relocation updates
        self._extent_index: Dict[str, Tuple[int, int]] = {}
        self.discarded: List[MappingEntry] = []

    def bind(
        self,
        nsid: int,
        lba: int,
        tenant_id: str,
        zone_id: str,
        offset_blocks: int,
        length_blocks: int,
        generation: int,
        extent_id: str,
        sha256: str = "",
    ) -> MappingEntry:
        entry = MappingEntry(
            nsid=nsid,
            lba=lba,
            tenant_id=tenant_id,
            zone_id=zone_id,
            offset_blocks=offset_blocks,
            length_blocks=length_blocks,
            generation=generation,
            extent_id=extent_id,
            sha256=sha256,
        )
        self._entries[entry.key()] = entry
        self._extent_index[extent_id] = entry.key()
        return entry

    def bind_append(
        self,
        nsid: int,
        lba: int,
        tenant_id: str,
        result: AppendResult,
        sha256: str = "",
    ) -> MappingEntry:
        if not result.committed or not result.extent_id:
            raise ValueError("cannot bind an uncommitted append to an LBA")
        return self.bind(
            nsid=nsid,
            lba=lba,
            tenant_id=tenant_id,
            zone_id=result.zone_id,
            offset_blocks=result.offset_blocks,
            length_blocks=result.length_blocks,
            generation=result.generation,
            extent_id=result.extent_id,
            sha256=sha256,
        )

    def get(self, nsid: int, lba: int, tenant_id: Optional[str] = None) -> MappingEntry:
        entry = self._entries.get((nsid, lba))
        if entry is None:
            raise MappingNotFoundError(
                "no host mapping for nsid=%s lba=%s" % (nsid, lba),
                {"nsid": nsid, "lba": lba},
            )
        if tenant_id is not None and entry.tenant_id != tenant_id:
            raise CrossTenantAccessError(
                "tenant %r cannot access mapping owned by %r" % (tenant_id, entry.tenant_id),
                {"nsid": nsid, "lba": lba, "requested_tenant": tenant_id, "owner_tenant": entry.tenant_id},
            )
        return entry

    def mark_dead(self, nsid: int, lba: int) -> MappingEntry:
        entry = self.get(nsid, lba)
        entry.dead = True
        return entry

    def relocate(
        self,
        old_extent_id: str,
        new_zone_id: str,
        new_offset_blocks: int,
        new_generation: int,
        new_extent_id: str,
        new_sha256: str = "",
    ) -> Optional[MappingEntry]:
        """Point every mapping that referenced an extent at its GC copy."""
        key = self._extent_index.get(old_extent_id)
        if key is None:
            return None
        entry = self._entries[key]
        entry.zone_id = new_zone_id
        entry.offset_blocks = new_offset_blocks
        entry.generation = new_generation
        entry.extent_id = new_extent_id
        if new_sha256:
            entry.sha256 = new_sha256
        entry.dead = False
        self._extent_index[new_extent_id] = key
        return entry

    def discard_for_zone_epoch(
        self,
        zone_id: str,
        current_generation: int,
        device_write_pointer: int,
        capacity_blocks: Optional[int] = None,
    ) -> List[MappingEntry]:
        """Invalidate host mappings that cannot survive device reconciliation.

        A mapping is discarded when its zone epoch is older than the device's
        current generation or its range lies beyond the device write pointer
        (data that was never durably committed).  Discarded entries are kept
        in ``discarded`` for an explicit audit trail.
        """
        removed: List[MappingEntry] = []
        for key, entry in list(self._entries.items()):
            if entry.zone_id != zone_id:
                continue
            beyond_wp = entry.offset_blocks + entry.length_blocks > device_write_pointer
            stale_epoch = entry.generation != current_generation
            out_of_capacity = (
                capacity_blocks is not None
                and entry.offset_blocks + entry.length_blocks > capacity_blocks
            )
            if stale_epoch or beyond_wp or out_of_capacity:
                del self._entries[key]
                self._extent_index.pop(entry.extent_id, None)
                entry.dead = True
                self.discarded.append(entry)
                removed.append(entry)
        return removed

    def entries_for_zone(self, zone_id: str) -> List[MappingEntry]:
        return [e for e in self._entries.values() if e.zone_id == zone_id]

    def all_entries(self) -> List[MappingEntry]:
        return list(self._entries.values())

    def to_dict(self) -> Dict[str, Any]:
        return {
            "mappings": [e.to_dict() for e in self._entries.values()],
            "discarded": [e.to_dict() for e in self.discarded],
        }
