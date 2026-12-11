"""GC relocation, mapping repointing and the safe watermark."""

import unittest

from tests.factories import expect_code, make_device
from zns_validator import (
    GCQueueLimitExceededError,
    HostMappingTable,
    Limits,
    GC_OWNER_NSID,
    GC_TENANT_ID,
)
from zns_validator.workload import expected_payload


class TestGarbageCollection(unittest.TestCase):
    def _world(self, watermark=2, zone_count=6, capacity=8):
        device = make_device(block_bytes=4, watermark=watermark,
                             limits=Limits(max_zones=zone_count + 4, max_gc_queue=32))
        ids = ["v0", "v1", "d0", "d1", "s0", "s1"][:zone_count]
        for zone_id in ids:
            device.add_zone(zone_id, capacity)
        device.register_namespace(1, "tenant-a")
        device.claim_zone("v0", 1, "tenant-a")
        device.claim_zone("v1", 1, "tenant-a")
        device.register_namespace(GC_OWNER_NSID, GC_TENANT_ID)
        device.claim_zone("d0", GC_OWNER_NSID, GC_TENANT_ID)
        device.claim_zone("d1", GC_OWNER_NSID, GC_TENANT_ID)
        return device

    def test_live_extents_relocated_mappings_repointed_and_data_preserved(self):
        device = self._world()
        host = HostMappingTable()
        payload0 = expected_payload(1, 0, 4, 4)
        payload1 = expected_payload(1, 1, 4, 4)
        r0 = device.append_simple("v0", 4, 1, "tenant-a", data=payload0, io_id="e0")
        r1 = device.append_simple("v0", 4, 1, "tenant-a", data=payload1, io_id="e1")
        host.bind_append(1, 0, "tenant-a", r0)
        host.bind_append(1, 1, "tenant-a", r1)
        # Invalidate the first extent (dead), keep the second live.
        device.invalidate_extent(r0.extent_id)
        host.mark_dead(1, 0)

        report = device.gc.reclaim_zone("v0", host_map=host)
        self.assertEqual(report.zones_reclaimed, 1)
        self.assertEqual(report.extents_moved, 1)
        self.assertEqual(report.blocks_moved, 4)
        self.assertGreaterEqual(report.min_available_zones, 2)  # watermark floor
        self.assertTrue(report.to_dict()["watermark_ok"])

        # Victim is reset to a fresh empty epoch.
        victim = device.get_zone("v0")
        self.assertEqual((victim.write_pointer, victim.state.value, len(victim.extents)),
                         (0, "empty", 0))
        self.assertEqual(victim.generation, 2)

        # Mapping for the live LBA now points at the GC destination and reads
        # back the exact original payload.
        entry = host.get(1, 1)
        self.assertEqual(entry.zone_id, report.relocations[0].new_zone_id)
        actual = device.read_zone(entry.zone_id, entry.offset_blocks, entry.length_blocks,
                                  generation=entry.generation)
        self.assertEqual(actual, payload1)
        self.assertTrue(device.verify_extent(entry.extent_id))
        self.assertTrue(device.invariant_report()["ok"])

    def test_all_dead_zone_is_reclaimed_without_relocation(self):
        device = self._world()
        device.append_simple("v1", 4, 1, "tenant-a", io_id="dead")
        extent_id = device.get_zone("v1").extents[0].extent_id
        device.invalidate_extent(extent_id)
        report = device.gc.reclaim_zone("v1")
        self.assertEqual(report.zones_reclaimed, 1)
        self.assertEqual(report.extents_moved, 0)
        self.assertEqual(device.get_zone("v1").write_pointer, 0)

    def test_watermark_blocks_reclaim_before_any_mutation(self):
        device = make_device(
            block_bytes=4, watermark=9,
            limits=Limits(max_zones=16, max_gc_queue=32),
        )
        zone_ids = ["v0", "v1", "z00", "z01", "z02", "z03", "z04", "z05", "e0", "e1"]
        for zone_id in zone_ids:
            device.add_zone(zone_id, 8)
        device.register_namespace(1, "tenant-a")
        filled = ["v0", "v1", "z00", "z01", "z02", "z03", "z04", "z05"]
        for zone_id in filled:
            device.claim_zone(zone_id, 1, "tenant-a")
        # Fill eight zones completely (each 8 blocks via two 4-block appends).
        for zone_id in filled:
            device.append_simple(zone_id, 4, 1, "tenant-a", io_id="f-%s-a" % zone_id)
            device.append_simple(zone_id, 4, 1, "tenant-a", io_id="f-%s-b" % zone_id)
        # e0/e1 stay unowned and EMPTY: exactly two available zones.
        available_before = device.available_zone_count()
        self.assertEqual(available_before, 2)  # e0, e1
        v0_generation = device.get_zone("v0").generation

        report = device.gc.reclaim_zone("v0")
        self.assertEqual(report.paused_reason, "WATERMARK")
        self.assertEqual(report.zones_reclaimed, 0)
        # No mutation: victim intact, available count unchanged.
        victim = device.get_zone("v0")
        self.assertEqual(victim.generation, v0_generation)
        self.assertEqual(victim.write_pointer, 8)
        self.assertEqual(len(victim.extents), 2)
        self.assertEqual(device.available_zone_count(), 2)
        self.assertTrue(device.invariant_report()["ok"])

    def test_gc_queue_has_real_cap(self):
        device = make_device(limits=Limits(max_gc_queue=2, max_zones=8))
        for zone_id in ("a", "b", "c"):
            device.add_zone(zone_id, 4)
        device.enqueue_gc("a")
        device.enqueue_gc("b")
        self.assertEqual(device.gc_queue_depth(), 2)
        with expect_code(self, "GC_QUEUE_LIMIT_EXCEEDED"):
            device.enqueue_gc("c")

    def test_auto_victim_selection_picks_dead_low_live_zones(self):
        device = self._world()
        device.append_simple("v0", 4, 1, "tenant-a", io_id="a")
        device.append_simple("v0", 4, 1, "tenant-a", io_id="b")
        device.invalidate_extent(device.get_zone("v0").extents[0].extent_id)
        victims = device.gc.select_victims(threshold=0.75)
        self.assertIn("v0", victims)

    def test_gc_run_processes_queued_tasks_and_reports_watermark(self):
        device = self._world(watermark=2)
        device.append_simple("v0", 4, 1, "tenant-a", io_id="x")
        device.enqueue_gc("v0")
        report = device.gc.run(host_map=HostMappingTable())
        self.assertEqual(report.tasks_processed, 1)
        self.assertEqual(report.zones_reclaimed, 1)
        self.assertTrue(report.to_dict()["watermark_ok"])


if __name__ == "__main__":
    unittest.main()
