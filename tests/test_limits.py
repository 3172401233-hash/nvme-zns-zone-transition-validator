"""Every bounded structure has a real, enforced cap."""

import unittest

from tests.factories import expect_code, make_device
from zns_validator import Limits


class TestHardLimits(unittest.TestCase):
    def test_zone_descriptor_cap(self):
        device = make_device(limits=Limits(max_zones=2))
        device.add_zone("z0", 4)
        device.add_zone("z1", 4)
        with expect_code(self, "ZONE_LIMIT_EXCEEDED"):
            device.add_zone("z2", 4)

    def test_zone_capacity_cap(self):
        device = make_device(limits=Limits(max_zone_capacity_blocks=8))
        with expect_code(self, "ZONE_LIMIT_EXCEEDED"):
            device.add_zone("big", 9)

    def test_namespace_cap(self):
        device = make_device(limits=Limits(max_namespaces=1, max_tenants=8))
        device.register_namespace(1, "a")
        with expect_code(self, "NAMESPACE_LIMIT_EXCEEDED"):
            device.register_namespace(2, "b")

    def test_tenant_cap(self):
        device = make_device(limits=Limits(max_namespaces=8, max_tenants=1))
        device.register_namespace(1, "a")
        with expect_code(self, "TENANT_LIMIT_EXCEEDED"):
            device.register_namespace(2, "b")

    def test_outstanding_io_cap(self):
        device = make_device(limits=Limits(max_inflight=2))
        device.add_zone("z0", 64)
        device.register_namespace(1, "a")
        device.claim_zone("z0", 1, "a")
        device.append_simple("z0", 1, 1, "a", io_id="p1", complete=False)
        device.append_simple("z0", 1, 1, "a", io_id="p2", complete=False)
        self.assertEqual(device.pending_count(), 2)
        with expect_code(self, "IO_LIMIT_EXCEEDED"):
            device.append_simple("z0", 1, 1, "a", io_id="p3", complete=False)
        # Completing one slot frees capacity.
        device.complete_io("p1")
        device.append_simple("z0", 1, 1, "a", io_id="p3", complete=False)
        self.assertEqual(device.pending_count(), 2)

    def test_write_pointer_is_bounded_by_zone_capacity(self):
        device = make_device()
        device.add_zone("z0", 4)
        device.register_namespace(1, "a")
        device.claim_zone("z0", 1, "a")
        device.append_simple("z0", 4, 1, "a")
        zone = device.get_zone("z0")
        self.assertLessEqual(zone.write_pointer, zone.capacity_blocks)
        with expect_code(self, "ZONE_FULL"):
            device.append_simple("z0", 1, 1, "a")

    def test_invalid_limits_rejected(self):
        with self.assertRaises(ValueError):
            Limits(max_zones=0)
        with self.assertRaises(ValueError):
            Limits(max_inflight=-1)

    def test_event_log_is_bounded(self):
        device = make_device(limits=Limits(max_events=10))
        for index in range(50):
            device._record("tick", index=index)
        self.assertLessEqual(len(device.events), 10)


if __name__ == "__main__":
    unittest.main()
