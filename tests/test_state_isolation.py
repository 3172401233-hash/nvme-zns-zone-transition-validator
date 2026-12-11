"""Explicit failure for illegal states and cross-namespace/tenant isolation."""

import unittest

from tests.factories import add_owned_zone, expect_code, make_device
from zns_validator import (
    HostMappingTable,
    MappingNotFoundError,
    CrossTenantAccessError,
    ZoneBoundaryError,
    ZoneNotFoundError,
)


class TestIllegalStateWrites(unittest.TestCase):
    def setUp(self):
        self.device = make_device(block_bytes=2)
        add_owned_zone(self.device, "z0", capacity=8)

    def test_unknown_zone_fails_explicitly(self):
        with expect_code(self, "ZONE_NOT_FOUND"):
            self.device.append_simple("ghost", 1, 1, "tenant-a")

    def test_read_only_zone_rejects_append(self):
        self.device.transition_state("z0", "read_only")
        with expect_code(self, "ZONE_READ_ONLY"):
            self.device.append_simple("z0", 1, 1, "tenant-a", generation=1)
        self.assertEqual(self.device.get_zone("z0").write_pointer, 0)

    def test_offline_zone_rejects_append_and_reset(self):
        self.device.transition_state("z0", "offline")
        with expect_code(self, "ZONE_OFFLINE"):
            self.device.append_simple("z0", 1, 1, "tenant-a", generation=1)
        with expect_code(self, "ZONE_OFFLINE"):
            self.device.reset_zone("z0", generation=1)

    def test_closed_zone_rejects_append_until_reopened(self):
        self.device.close_zone("z0")
        with expect_code(self, "ZONE_NOT_WRITABLE"):
            self.device.append_simple("z0", 1, 1, "tenant-a", generation=1)
        self.device.open_zone("z0", explicit=True)
        result = self.device.append_simple("z0", 1, 1, "tenant-a", generation=1)
        self.assertTrue(result.committed)

    def test_boundary_crossing_fails_without_partial_write(self):
        self.device.append_simple("z0", 6, 1, "tenant-a")  # WP=6 of 8
        with expect_code(self, "ZONE_BOUNDARY_EXCEEDED"):
            self.device.append_simple("z0", 4, 1, "tenant-a")  # 6+4 > 8
        zone = self.device.get_zone("z0")
        self.assertEqual(zone.write_pointer, 6)
        self.assertEqual(len(zone.extents), 1)

    def test_length_larger_than_capacity_fails(self):
        with expect_code(self, "ZONE_BOUNDARY_EXCEEDED"):
            self.device.append_simple("z0", 9, 1, "tenant-a")

    def test_invalid_length_rejected(self):
        with expect_code(self, "INVALID_ARGUMENT"):
            self.device.append_simple("z0", 0, 1, "tenant-a")


class TestTenantNamespaceIsolation(unittest.TestCase):
    def test_mapping_spaces_are_isolated_per_namespace(self):
        device = make_device(block_bytes=4)
        add_owned_zone(device, "za", capacity=16, nsid=1, tenant="a")
        add_owned_zone(device, "zb", capacity=16, nsid=2, tenant="b")
        device.append_simple("za", 2, 1, "a", data=b"A" * 8, io_id="a1")
        device.append_simple("zb", 2, 2, "b", data=b"B" * 8, io_id="b1")
        host = HostMappingTable()
        host.bind(1, 10, "a", "za", 0, 2, 1, "ext-a")
        host.bind(2, 10, "b", "zb", 0, 2, 1, "ext-b")
        # Same LBA number in different namespaces maps to different data.
        entry_a = host.get(1, 10)
        entry_b = host.get(2, 10)
        self.assertEqual(entry_a.zone_id, "za")
        self.assertEqual(entry_b.zone_id, "zb")
        with self.assertRaises(CrossTenantAccessError):
            host.get(1, 10, tenant_id="b")
        with self.assertRaises(MappingNotFoundError):
            host.get(3, 10)
        self.assertEqual(device.read_zone("za", 0, 2, generation=1, nsid=1, tenant_id="a"), b"A" * 8)
        self.assertEqual(device.read_zone("zb", 0, 2, generation=1, nsid=2, tenant_id="b"), b"B" * 8)

    def test_unaffected_namespace_keeps_writing_during_other_zone_turmoil(self):
        device = make_device(block_bytes=4)
        add_owned_zone(device, "bad", capacity=8, nsid=1, tenant="a")
        add_owned_zone(device, "good", capacity=16, nsid=2, tenant="b")
        # Troubled zone: stale events and resets.
        device.append_simple("bad", 2, 1, "a", io_id="x", complete=False)
        device.reset_zone("bad", generation=1, policy="fence")
        with expect_code(self, "STALE_GENERATION"):
            device.append_simple("bad", 1, 1, "a", generation=1)
        # Healthy namespace keeps appending throughout.
        ok = []
        for index in range(4):
            result = device.append_simple(
                "good", 2, 2, "b", io_id="good-%d" % index
            )
            self.assertTrue(result.committed)
            ok.append(result)
        self.assertEqual([r.offset_blocks for r in ok], [0, 2, 4, 6])
        zone = device.get_zone("good")
        self.assertEqual(zone.write_pointer, 8)
        self.assertEqual(len(zone.extents), 4)
        self.assertTrue(device.invariant_report()["ok"])


if __name__ == "__main__":
    unittest.main()
