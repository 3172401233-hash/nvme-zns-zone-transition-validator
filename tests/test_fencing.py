"""Requirement: one valid owner, write pointer and generation per zone."""

import unittest

from tests.factories import add_owned_zone, expect_code, make_device
from zns_validator import (
    OwnerMismatchError,
    ResetInFlightError,
    StaleGenerationError,
    ZoneBusyError,
    ZoneFullError,
)


class TestSingleOwnerPointerGeneration(unittest.TestCase):
    def test_fresh_claim_has_exactly_one_owner_epoch_and_zero_pointer(self):
        device = make_device()
        token = add_owned_zone(device, "z0", capacity=8, nsid=1, tenant="a")
        self.assertEqual(token.generation, 1)
        zone = device.get_zone("z0")
        self.assertEqual((zone.nsid, zone.tenant_id, zone.generation, zone.write_pointer),
                         (1, "a", 1, 0))
        self.assertEqual(len(zone.extents), 0)

    def test_append_advances_write_pointer_exactly_once_per_range(self):
        device = make_device()
        add_owned_zone(device, "z0", capacity=16)
        first = device.append_simple("z0", 4, 1, "tenant-a", io_id="a1")
        second = device.append_simple("z0", 2, 1, "tenant-a", io_id="a2")
        self.assertEqual((first.offset_blocks, first.write_pointer), (0, 4))
        self.assertEqual((second.offset_blocks, second.write_pointer), (4, 6))
        zone = device.get_zone("z0")
        self.assertEqual(zone.write_pointer, 6)
        self.assertEqual([e.offset_blocks for e in zone.extents], [0, 4])

    def test_stale_generation_append_is_rejected_without_mutation(self):
        device = make_device()
        add_owned_zone(device, "z0", capacity=16)
        device.append_simple("z0", 4, 1, "tenant-a", io_id="good")
        with expect_code(self, "STALE_GENERATION"):
            device.append_simple("z0", 4, 1, "tenant-a", generation=0)
        zone = device.get_zone("z0")
        self.assertEqual(zone.generation, 1)
        self.assertEqual(zone.write_pointer, 4)
        self.assertEqual(len(zone.extents), 1)
        self.assertEqual(device.pending_count(), 0)
        self.assertEqual(device.counters["appends_accepted"], 1)

    def test_wrong_tenant_with_current_generation_is_owner_mismatch(self):
        device = make_device()
        add_owned_zone(device, "z0", capacity=16, nsid=1, tenant="a")
        with expect_code(self, "OWNER_MISMATCH"):
            device.append_simple("z0", 1, 1, "intruder", generation=1)
        zone = device.get_zone("z0")
        self.assertEqual(zone.write_pointer, 0)
        self.assertEqual(zone.tenant_id, "a")

    def test_wrong_namespace_owner_is_rejected(self):
        device = make_device()
        add_owned_zone(device, "z0", capacity=16, nsid=1, tenant="a")
        with expect_code(self, "OWNER_MISMATCH"):
            device.append_simple("z0", 1, 2, "a", generation=1)

    def test_stale_reset_cannot_change_generation_or_pointer(self):
        device = make_device()
        add_owned_zone(device, "z0", capacity=16)
        device.append_simple("z0", 4, 1, "tenant-a")
        with expect_code(self, "STALE_GENERATION"):
            device.reset_zone("z0", generation=99, nsid=1, tenant_id="tenant-a")
        zone = device.get_zone("z0")
        self.assertEqual(zone.generation, 1)
        self.assertEqual(zone.write_pointer, 4)
        self.assertEqual(zone.state.value, "implicit_opened")

    def test_reset_opens_new_generation_and_clears_pointer(self):
        device = make_device()
        add_owned_zone(device, "z0", capacity=16)
        device.append_simple("z0", 4, 1, "tenant-a")
        result = device.reset_zone("z0", generation=1, nsid=1, tenant_id="tenant-a")
        self.assertEqual((result.old_generation, result.new_generation), (1, 2))
        zone = device.get_zone("z0")
        self.assertEqual((zone.generation, zone.write_pointer, zone.state.value), (2, 0, "empty"))
        self.assertEqual(zone.extents, [])
        with expect_code(self, "STALE_GENERATION"):
            device.append_simple("z0", 1, 1, "tenant-a", generation=1)
        current = device.append_simple("z0", 1, 1, "tenant-a", generation=2)
        self.assertEqual(current.offset_blocks, 0)
        self.assertEqual(current.generation, 2)

    def test_reassigning_non_empty_zone_requires_explicit_reclaim(self):
        device = make_device()
        add_owned_zone(device, "z0", capacity=16, nsid=1, tenant="a")
        device.append_simple("z0", 2, 1, "a")
        device.register_namespace(2, "b")
        with expect_code(self, "ZONE_NOT_EMPTY"):
            device.claim_zone("z0", 2, "b")
        claim = device.claim_zone("z0", 2, "b", force_reset=True)
        self.assertTrue(claim.changed)
        # reset bumps 1->2, owner claim bumps 2->3.
        self.assertEqual(claim.generation, 3)
        zone = device.get_zone("z0")
        self.assertEqual((zone.nsid, zone.tenant_id, zone.generation, zone.write_pointer),
                         (2, "b", 3, 0))

    def test_same_owner_claim_is_idempotent(self):
        device = make_device()
        first = add_owned_zone(device, "z0", capacity=16, nsid=1, tenant="a")
        second = device.claim_zone("z0", 1, "a")
        self.assertFalse(second.changed)
        self.assertEqual(second.generation, first.generation)

    def test_append_to_full_zone_fails_and_pointer_stays_at_capacity(self):
        device = make_device()
        add_owned_zone(device, "z0", capacity=4)
        device.append_simple("z0", 4, 1, "tenant-a")
        with expect_code(self, "ZONE_FULL"):
            device.append_simple("z0", 1, 1, "tenant-a")
        zone = device.get_zone("z0")
        self.assertEqual(zone.write_pointer, 4)
        self.assertEqual(zone.state.value, "full")


if __name__ == "__main__":
    unittest.main()
