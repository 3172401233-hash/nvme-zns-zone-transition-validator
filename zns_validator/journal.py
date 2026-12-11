"""Append-only durable media journal.

The journal is the simulated non-volatile medium.  Only *durable* facts are
recorded: geometry, namespace registration, owner claims, resets and
successfully committed appends.  Volatile reservations (an append accepted at
the write pointer but not yet completed) are deliberately absent, which is
exactly why a hot reset can leave the controller state different from a host
record that counted those reservations.

Replay is deterministic and reconstructs per-zone owner/generation/write
pointer/valid extents, so every recovered byte is explainable from a record.
"""

from __future__ import annotations

import base64
import json
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

from .model import Extent, NamespaceInfo, Zone, ZoneState, sha256_hex


JOURNAL_VERSION = 1


class MediaJournal:
    def __init__(self, records: Optional[List[Dict[str, Any]]] = None):
        self.records: List[Dict[str, Any]] = list(records or [])
        self._seq = max((int(r.get("seq", 0)) for r in self.records), default=0)

    def append(self, record_type: str, **fields: Any) -> Dict[str, Any]:
        self._seq += 1
        record: Dict[str, Any] = {"seq": self._seq, "type": record_type}
        record.update(fields)
        self.records.append(record)
        return record

    def __len__(self) -> int:
        return len(self.records)

    def to_json(self) -> str:
        return json.dumps(
            {"version": JOURNAL_VERSION, "records": self.records},
            ensure_ascii=False,
            sort_keys=False,
        )

    @classmethod
    def from_json(cls, text: str) -> "MediaJournal":
        payload = json.loads(text)
        if isinstance(payload, dict) and "records" in payload:
            records = payload["records"]
        elif isinstance(payload, list):
            records = payload
        else:
            raise ValueError("invalid media journal payload")
        return cls(records=records)

    def clone(self) -> "MediaJournal":
        return MediaJournal.from_json(self.to_json())


@dataclass
class ReplayedMedia:
    zones: Dict[str, Zone] = field(default_factory=dict)
    namespaces: Dict[int, NamespaceInfo] = field(default_factory=dict)
    records_replayed: int = 0

    def zone_summary(self) -> List[Dict[str, Any]]:
        return [zone.to_dict() for _, zone in sorted(self.zones.items())]


def _decode_data(record: Dict[str, Any]) -> Optional[bytes]:
    encoded = record.get("data_b64")
    if not encoded:
        return None
    return base64.b64decode(encoded.encode("ascii"))


def replay_journal(
    journal: MediaJournal,
    block_bytes: int = 4096,
    known_capacities: Optional[Dict[str, int]] = None,
) -> ReplayedMedia:
    """Rebuild authoritative device state by replaying durable records."""

    known_capacities = dict(known_capacities or {})
    result = ReplayedMedia(records_replayed=len(journal.records))

    def ensure_zone(zone_id: str, capacity: Optional[int] = None) -> Zone:
        zone = result.zones.get(zone_id)
        if zone is not None:
            return zone
        cap = int(capacity if capacity is not None else known_capacities.get(zone_id, 0))
        if cap <= 0:
            raise ValueError("journal references unknown zone capacity: %s" % zone_id)
        zone = Zone(
            zone_id=zone_id,
            capacity_blocks=cap,
            state=ZoneState.EMPTY,
            backing=bytearray(cap * block_bytes),
        )
        result.zones[zone_id] = zone
        return zone

    for record in journal.records:
        rtype = record.get("type")
        if rtype == "namespace_register":
            nsid = int(record["nsid"])
            result.namespaces[nsid] = NamespaceInfo(
                nsid=nsid,
                tenant_id=str(record.get("tenant", "")),
                name=str(record.get("name", "")),
            )
            continue

        zone_id = str(record.get("zone_id", ""))
        if not zone_id:
            continue

        if rtype == "geometry":
            ensure_zone(zone_id, int(record["capacity_blocks"]))
            continue

        zone = ensure_zone(zone_id, record.get("capacity_blocks"))

        if rtype == "owner_claim":
            zone.nsid = record.get("nsid")
            zone.tenant_id = record.get("tenant")
            zone.generation = int(record["generation"])
            zone.state = ZoneState.EMPTY
            zone.write_pointer = 0
            zone.extents = []
            zone.backing = bytearray(zone.capacity_blocks * block_bytes)
            continue

        if rtype == "zone_reset":
            zone.generation = int(record["new_generation"])
            zone.state = ZoneState.EMPTY
            zone.write_pointer = 0
            zone.extents = []
            zone.backing = bytearray(zone.capacity_blocks * block_bytes)
            continue

        if rtype == "append_commit":
            generation = int(record["generation"])
            # Records from a superseded epoch are ignored defensively; normal
            # replay already clears extents on reset/claim.
            if generation != zone.generation:
                continue
            offset = int(record["offset_blocks"])
            length = int(record["length_blocks"])
            data = _decode_data(record)
            extent = Extent(
                extent_id=str(record["extent_id"]),
                zone_id=zone_id,
                generation=generation,
                nsid=record.get("nsid"),
                tenant_id=record.get("tenant"),
                offset_blocks=offset,
                length_blocks=length,
                io_id=str(record["io_id"]),
                sha256=str(record.get("sha256", "")),
                live=True,
                relocated_from=record.get("relocated_from"),
            )
            zone.extents.append(extent)
            if data is not None:
                start = offset * block_bytes
                end = start + len(data)
                if end <= len(zone.backing):
                    zone.backing[start:end] = data
            zone.write_pointer = max(zone.write_pointer, offset + length)
            if zone.write_pointer >= zone.capacity_blocks:
                zone.state = ZoneState.FULL
            elif zone.state == ZoneState.EMPTY:
                zone.state = ZoneState.IMPLICIT_OPENED
            continue

        if rtype == "extent_dead":
            extent_id = str(record["extent_id"])
            for extent in zone.extents:
                if extent.extent_id == extent_id:
                    extent.live = False
            continue

        if rtype == "gc_relocate":
            # Relocation is represented by the destination append_commit and a
            # later source zone_reset; this record only aids explanation.
            continue

        if rtype in ("append_reserved", "append_failed", "completion"):
            # Volatile/non-durable events are never replayed as state.
            continue

    return result


def verify_extent_hash(zone: Zone, extent: Extent, block_bytes: int) -> bool:
    start = extent.offset_blocks * block_bytes
    end = start + extent.length_blocks * block_bytes
    if end > len(zone.backing):
        return False
    return sha256_hex(bytes(zone.backing[start:end])) == extent.sha256


def journal_record_summary(journal: MediaJournal) -> List[Tuple[str, int]]:
    counts: Dict[str, int] = {}
    for record in journal.records:
        counts[str(record.get("type"))] = counts.get(str(record.get("type")), 0) + 1
    return sorted(counts.items())
