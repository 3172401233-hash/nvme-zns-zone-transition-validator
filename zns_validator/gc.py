"""Garbage collection for the shared zone pool.

GC compacts victim zones by relocating their live extents into GC-owned
destination zones and then resetting the victims.  Every relocation is a
normal fenced append tagged with the original data owner, and host mappings
are repointed atomically.  The collector never violates the safe free-zone
watermark and never touches zones it was not asked to reclaim.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

from .model import GC_OWNER_NSID, GC_TENANT_ID, Extent, Zone, ZoneState


@dataclass
class Relocation:
    old_extent_id: str
    new_extent_id: str
    old_zone_id: str
    new_zone_id: str
    old_offset_blocks: int
    new_offset_blocks: int
    length_blocks: int
    nsid: Optional[int]
    tenant_id: Optional[str]

    def to_dict(self) -> Dict[str, Any]:
        return {
            "old_extent_id": self.old_extent_id,
            "new_extent_id": self.new_extent_id,
            "old_zone_id": self.old_zone_id,
            "new_zone_id": self.new_zone_id,
            "old_offset_blocks": self.old_offset_blocks,
            "new_offset_blocks": self.new_offset_blocks,
            "length_blocks": self.length_blocks,
            "nsid": self.nsid,
            "tenant": self.tenant_id,
        }


@dataclass
class GCReport:
    tasks_processed: int = 0
    zones_reclaimed: int = 0
    extents_moved: int = 0
    blocks_moved: int = 0
    cost_ticks: int = 0
    watermark: int = 0
    min_available_zones: Optional[int] = None
    relocations: List[Relocation] = field(default_factory=list)
    reclaimed_zones: List[str] = field(default_factory=list)
    skipped: List[Dict[str, str]] = field(default_factory=list)
    paused_reason: Optional[str] = None

    def add(self, other: "GCReport") -> None:
        self.tasks_processed += other.tasks_processed
        self.zones_reclaimed += other.zones_reclaimed
        self.extents_moved += other.extents_moved
        self.blocks_moved += other.blocks_moved
        self.cost_ticks += other.cost_ticks
        self.relocations.extend(other.relocations)
        self.reclaimed_zones.extend(other.reclaimed_zones)
        self.skipped.extend(other.skipped)
        samples = [n for n in (self.min_available_zones, other.min_available_zones) if n is not None]
        self.min_available_zones = min(samples) if samples else None
        if other.paused_reason and self.paused_reason is None:
            self.paused_reason = other.paused_reason

    def to_dict(self) -> Dict[str, Any]:
        return {
            "tasks_processed": self.tasks_processed,
            "zones_reclaimed": self.zones_reclaimed,
            "extents_moved": self.extents_moved,
            "blocks_moved": self.blocks_moved,
            "cost_ticks": self.cost_ticks,
            "watermark": self.watermark,
            "min_available_zones": self.min_available_zones,
            "relocations": [r.to_dict() for r in self.relocations],
            "reclaimed_zones": list(self.reclaimed_zones),
            "skipped": list(self.skipped),
            "paused_reason": self.paused_reason,
            "watermark_ok": (
                self.min_available_zones is None or self.min_available_zones >= self.watermark
            ),
        }


class GarbageCollector:
    def __init__(self, device: Any, watermark: int = 2):
        self.device = device
        self.watermark = int(watermark)

    # ------------------------------------------------------------------ #
    # Destination selection
    # ------------------------------------------------------------------ #

    def _gc_destination(self, required_blocks: int) -> Optional[Zone]:
        """Find or claim an EMPTY GC-owned zone with enough free space."""
        device = self.device
        candidates = [
            zone
            for zone in device.list_zones()
            if zone.state == ZoneState.EMPTY
            and zone.nsid == GC_OWNER_NSID
            and zone.tenant_id == GC_TENANT_ID
        ]
        for zone in candidates:
            if zone.free_blocks >= required_blocks:
                return zone
        # Pack into the largest candidate if none fits the whole victim.
        if candidates:
            return max(candidates, key=lambda z: z.free_blocks)
        # Claim any unowned empty zone for the GC pool.
        for zone in device.list_zones():
            if zone.state == ZoneState.EMPTY and zone.nsid is None:
                device.claim_zone(
                    zone.zone_id, GC_OWNER_NSID, GC_TENANT_ID,
                    force_reset=False,
                )
                return device.get_zone(zone.zone_id)
        return None

    def _any_empty_destination(self) -> bool:
        return any(zone.state == ZoneState.EMPTY for zone in self.device.list_zones())

    # ------------------------------------------------------------------ #
    # Victim selection
    # ------------------------------------------------------------------ #

    def select_victims(self, threshold: float = 0.6, max_zones: Optional[int] = None) -> List[str]:
        """Zones with dead blocks and a low live ratio, most dead first."""
        scored = []
        for zone in self.device.list_zones():
            if zone.state in (ZoneState.OFFLINE, ZoneState.READ_ONLY):
                continue
            live = zone.live_blocks()
            dead = sum(
                e.length_blocks for e in zone.extents if not e.live
            )
            if dead <= 0:
                continue
            ratio = live / zone.capacity_blocks if zone.capacity_blocks else 1.0
            if ratio <= threshold:
                scored.append((dead, ratio, zone.zone_id))
        scored.sort(key=lambda item: (-item[0], item[1], item[2]))
        ids = [item[2] for item in scored]
        return ids[:max_zones] if max_zones else ids

    # ------------------------------------------------------------------ #
    # One victim
    # ------------------------------------------------------------------ #

    def reclaim_zone(
        self,
        zone_id: str,
        *,
        cost_per_block: int = 1,
        reset_cost: int = 2,
        host_map: Any = None,
    ) -> GCReport:
        report = GCReport(watermark=self.watermark)
        device = self.device
        with device._lock:
            zone = device.get_zone(zone_id)
            available_before = device.available_zone_count()
            report.min_available_zones = available_before

            if zone.state in (ZoneState.OFFLINE, ZoneState.READ_ONLY):
                report.skipped.append({"zone_id": zone_id, "reason": "zone_%s" % zone.state.value})
                return report

            live_extents = [e for e in zone.extents if e.live]
            if not live_extents:
                # Nothing live: a reset reclaims the whole zone immediately.
                device.reset_zone(
                    zone_id,
                    generation=zone.generation,
                    nsid=zone.nsid,
                    tenant_id=zone.tenant_id,
                    policy="fence",
                    reason="gc-empty-reclaim",
                )
                report.zones_reclaimed += 1
                report.reclaimed_zones.append(zone_id)
                report.cost_ticks += reset_cost
                after = device.available_zone_count()
                report.min_available_zones = min(report.min_available_zones or after, after)
                return report

            total_live_blocks = sum(e.length_blocks for e in live_extents)
            # Watermark headroom: consuming one EMPTY destination dips the count
            # by one before the victim reset restores it.  Require the dip to
            # stay at or above the configured watermark.
            if available_before - 1 < self.watermark:
                report.paused_reason = "WATERMARK"
                report.skipped.append({
                    "zone_id": zone_id,
                    "reason": "watermark",
                    "available": str(available_before),
                    "watermark": str(self.watermark),
                })
                return report
            if not self._any_empty_destination():
                report.paused_reason = "NO_DESTINATION"
                report.skipped.append({"zone_id": zone_id, "reason": "no_empty_destination"})
                return report

            current_dest: Optional[Zone] = None
            for extent in sorted(live_extents, key=lambda e: (e.offset_blocks, e.extent_id)):
                if current_dest is None or current_dest.free_blocks < extent.length_blocks:
                    current_dest = self._gc_destination(extent.length_blocks)
                    if current_dest is None:
                        report.paused_reason = "NO_DESTINATION"
                        report.skipped.append({"zone_id": zone_id, "reason": "no_destination_fit"})
                        return report

                payload = bytes(
                    device.read_zone(
                        zone_id,
                        extent.offset_blocks,
                        extent.length_blocks,
                        generation=zone.generation,
                        nsid=zone.nsid,
                        tenant_id=zone.tenant_id,
                    )
                )
                moved = device.append_simple(
                    current_dest.zone_id,
                    extent.length_blocks,
                    nsid=GC_OWNER_NSID,
                    tenant_id=GC_TENANT_ID,
                    generation=current_dest.generation,
                    data=payload,
                    complete=True,
                    data_nsid=extent.nsid,
                    data_tenant=extent.tenant_id,
                )
                if not moved.committed or not moved.extent_id:
                    report.paused_reason = "RELOCATION_NOT_COMMITTED"
                    report.skipped.append({"zone_id": zone_id, "reason": moved.state})
                    return report

                relocation = Relocation(
                    old_extent_id=extent.extent_id,
                    new_extent_id=moved.extent_id,
                    old_zone_id=zone_id,
                    new_zone_id=current_dest.zone_id,
                    old_offset_blocks=extent.offset_blocks,
                    new_offset_blocks=moved.offset_blocks,
                    length_blocks=extent.length_blocks,
                    nsid=extent.nsid,
                    tenant_id=extent.tenant_id,
                )
                report.relocations.append(relocation)
                report.extents_moved += 1
                report.blocks_moved += extent.length_blocks
                report.cost_ticks += extent.length_blocks * cost_per_block

                device.journal.append(
                    "gc_relocate",
                    old_extent_id=extent.extent_id,
                    new_extent_id=moved.extent_id,
                    old_zone_id=zone_id,
                    new_zone_id=current_dest.zone_id,
                    old_offset_blocks=extent.offset_blocks,
                    new_offset_blocks=moved.offset_blocks,
                    length_blocks=extent.length_blocks,
                )
                if host_map is not None:
                    host_map.relocate(
                        extent.extent_id,
                        current_dest.zone_id,
                        moved.offset_blocks,
                        moved.generation,
                        moved.extent_id,
                    )

                mid_available = device.available_zone_count()
                report.min_available_zones = min(
                    report.min_available_zones or mid_available, mid_available
                )

            # All live data is safely copied and mappings repointed; reclaim.
            device.reset_zone(
                zone_id,
                generation=zone.generation,
                nsid=zone.nsid,
                tenant_id=zone.tenant_id,
                policy="fence",
                reason="gc-compaction",
            )
            report.zones_reclaimed += 1
            report.reclaimed_zones.append(zone_id)
            report.cost_ticks += reset_cost
            after = device.available_zone_count()
            report.min_available_zones = min(report.min_available_zones or after, after)
            device._record(
                "gc_reclaimed",
                zone_id=zone_id,
                extents_moved=report.extents_moved,
                blocks_moved=report.blocks_moved,
                available_after=after,
            )
            return report

    # ------------------------------------------------------------------ #
    # Batch entry point
    # ------------------------------------------------------------------ #

    def run(
        self,
        *,
        max_tasks: Optional[int] = None,
        auto: bool = False,
        threshold: float = 0.6,
        max_zones: Optional[int] = None,
        cost_per_block: int = 1,
        reset_cost: int = 2,
        max_cost_ticks: Optional[int] = None,
        host_map: Any = None,
    ) -> GCReport:
        aggregate = GCReport(watermark=self.watermark)
        candidates: List[str] = []

        while True:
            task = self.device.pop_gc_task()
            if task is None:
                break
            candidates.append(task.zone_id)
            aggregate.tasks_processed += 1
            if max_tasks is not None and aggregate.tasks_processed >= max_tasks:
                break

        if auto and (max_tasks is None or aggregate.tasks_processed < max_tasks):
            for zone_id in self.select_victims(threshold=threshold, max_zones=max_zones):
                if zone_id not in candidates:
                    candidates.append(zone_id)

        processed = 0
        for zone_id in candidates:
            if max_tasks is not None and processed >= max_tasks:
                break
            if max_cost_ticks is not None and aggregate.cost_ticks >= max_cost_ticks:
                aggregate.paused_reason = "BUDGET"
                break
            outcome = self.reclaim_zone(
                zone_id,
                cost_per_block=cost_per_block,
                reset_cost=reset_cost,
                host_map=host_map,
            )
            aggregate.add(outcome)
            processed += 1
            if outcome.paused_reason in ("WATERMARK", "NO_DESTINATION"):
                aggregate.paused_reason = outcome.paused_reason
                break
        return aggregate
