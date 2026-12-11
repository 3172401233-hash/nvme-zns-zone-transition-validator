"""Hot-reset recovery and host/controller state reconciliation.

After a hot reset the controller rebuilds zone state from the durable media
journal.  The host may still hold an older owner/generation/write pointer and
mappings for writes whose reservations were never committed.  Reconciliation
compares the two views, classifies every divergence and applies only safe
actions: adopt device generation/owner/write pointer and discard host mappings
that cannot correspond to durable media.  The device write pointer is never
rolled back inside an epoch.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

from .device import ZnsDevice
from .host import HostMappingTable, HostZoneRecord
from .journal import verify_extent_hash


@dataclass
class ZoneReconciliation:
    zone_id: str
    device: Dict[str, Any]
    host: Optional[Dict[str, Any]]
    divergences: List[Dict[str, Any]] = field(default_factory=list)
    actions: List[Dict[str, Any]] = field(default_factory=list)
    discarded_mappings: List[Dict[str, Any]] = field(default_factory=list)
    data_verified: bool = True
    explanation: List[str] = field(default_factory=list)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "zone_id": self.zone_id,
            "device": self.device,
            "host": self.host,
            "divergences": self.divergences,
            "actions": self.actions,
            "discarded_mappings": self.discarded_mappings,
            "data_verified": self.data_verified,
            "explanation": self.explanation,
        }


@dataclass
class RecoveryReport:
    reset: Dict[str, Any]
    zones: List[ZoneReconciliation] = field(default_factory=list)
    verdict: str = "CONSISTENT"
    ok: bool = True

    @property
    def divergence_count(self) -> int:
        return sum(len(zone.divergences) for zone in self.zones)

    @property
    def discarded_mapping_count(self) -> int:
        return sum(len(zone.discarded_mappings) for zone in self.zones)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "ok": self.ok,
            "verdict": self.verdict,
            "reset": self.reset,
            "zones": [zone.to_dict() for zone in self.zones],
            "divergence_count": self.divergence_count,
            "discarded_mapping_count": self.discarded_mapping_count,
        }


def hot_reset(device: ZnsDevice) -> Dict[str, Any]:
    """Simulate a controller hot reset and rebuild volatile state from media."""
    journal = device.journal
    restored = ZnsDevice.from_journal(
        journal,
        limits=device.limits,
        block_bytes=device.block_bytes,
        name=device.name,
        gc_watermark=device.gc_watermark,
    )
    with device._lock:
        device._zones = restored._zones
        device._namespaces = restored._namespaces
        device._io = {}
        device._pending_count = 0
        device._gc_queue.clear()
        device._gc_seq = 0
        device._record(
            "controller_hot_reset",
            journal_records=len(journal),
            zones_recovered=len(restored._zones),
            namespaces_recovered=len(restored._namespaces),
        )
    return {
        "journal_records": len(journal),
        "zones_recovered": len(restored._zones),
        "namespaces_recovered": len(restored._namespaces),
        "zones": [zone.to_dict() for zone in restored.list_zones()],
    }


def reconcile(
    device: ZnsDevice,
    host_map: Optional[HostMappingTable] = None,
    host_zones: Optional[Dict[str, HostZoneRecord]] = None,
) -> RecoveryReport:
    """Reconcile the host view against the media-replayed controller state."""
    host_zones = host_zones or {}
    report = RecoveryReport(reset={})
    all_consistent = True

    for zone in device.list_zones():
        recon = ZoneReconciliation(
            zone_id=zone.zone_id,
            device=zone.to_dict(),
            host=host_zones[zone.zone_id].to_dict() if zone.zone_id in host_zones else None,
        )

        live_extents = [e for e in zone.extents if e.live]
        recon.explanation.append(
            "capacity=%s blocks is fixed geometry; device WP=%s; %d durable extent(s), "
            "%d live block(s) trace to append_commit journal records"
            % (
                zone.capacity_blocks,
                zone.write_pointer,
                len(zone.extents),
                zone.live_blocks(),
            )
        )
        for extent in zone.extents:
            if not verify_extent_hash(zone, extent, device.block_bytes):
                recon.data_verified = False
                recon.divergences.append({
                    "code": "DATA_HASH_MISMATCH",
                    "extent_id": extent.extent_id,
                })
                report.ok = False

        host_record = host_zones.get(zone.zone_id)
        if host_record is not None:
            if host_record.capacity_blocks is not None and host_record.capacity_blocks != zone.capacity_blocks:
                recon.divergences.append({
                    "code": "CAPACITY_MISMATCH",
                    "host_capacity": host_record.capacity_blocks,
                    "device_capacity": zone.capacity_blocks,
                })
                recon.actions.append({"action": "KEEP_DEVICE_GEOMETRY", "zone_id": zone.zone_id})
                all_consistent = False

            if host_record.generation != zone.generation:
                recon.divergences.append({
                    "code": "GENERATION_MISMATCH",
                    "host_generation": host_record.generation,
                    "device_generation": zone.generation,
                })
                recon.actions.append({
                    "action": "ADOPT_DEVICE_GENERATION",
                    "zone_id": zone.zone_id,
                    "generation": zone.generation,
                })
                all_consistent = False

            if host_record.nsid != zone.nsid or host_record.tenant_id != zone.tenant_id:
                recon.divergences.append({
                    "code": "OWNER_MISMATCH",
                    "host_owner": {"nsid": host_record.nsid, "tenant": host_record.tenant_id},
                    "device_owner": {"nsid": zone.nsid, "tenant": zone.tenant_id},
                })
                recon.actions.append({
                    "action": "ADOPT_DEVICE_OWNER",
                    "zone_id": zone.zone_id,
                    "nsid": zone.nsid,
                    "tenant": zone.tenant_id,
                })
                all_consistent = False

            if host_record.write_pointer > zone.write_pointer:
                recon.divergences.append({
                    "code": "HOST_WRITE_POINTER_AHEAD",
                    "host_write_pointer": host_record.write_pointer,
                    "device_write_pointer": zone.write_pointer,
                })
                recon.actions.append({
                    "action": "ADOPT_DEVICE_WRITE_POINTER",
                    "zone_id": zone.zone_id,
                    "write_pointer": zone.write_pointer,
                })
                all_consistent = False
            elif host_record.write_pointer < zone.write_pointer:
                recon.divergences.append({
                    "code": "HOST_WRITE_POINTER_BEHIND",
                    "host_write_pointer": host_record.write_pointer,
                    "device_write_pointer": zone.write_pointer,
                })
                recon.actions.append({
                    "action": "ADOPT_DEVICE_WRITE_POINTER",
                    "zone_id": zone.zone_id,
                    "write_pointer": zone.write_pointer,
                })
                all_consistent = False

        if host_map is not None:
            discarded = host_map.discard_for_zone_epoch(
                zone.zone_id,
                current_generation=zone.generation,
                device_write_pointer=zone.write_pointer,
                capacity_blocks=zone.capacity_blocks,
            )
            for entry in discarded:
                recon.discarded_mappings.append(entry.to_dict())
                recon.actions.append({
                    "action": "DISCARD_MAPPING",
                    "nsid": entry.nsid,
                    "lba": entry.lba,
                    "zone_id": entry.zone_id,
                    "offset_blocks": entry.offset_blocks,
                    "length_blocks": entry.length_blocks,
                    "reason": "stale_epoch_or_beyond_device_write_pointer",
                })
                all_consistent = False

        report.zones.append(recon)

    report.verdict = "CONSISTENT" if all_consistent and report.ok else "RECONCILED"
    return report
