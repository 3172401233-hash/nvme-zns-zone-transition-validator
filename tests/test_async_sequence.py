"""The exact failure narrative from the task, neutralized by fencing."""

import unittest

from tests.factories import expect_code, make_device
from zns_validator import ResetPolicy, hot_reset


class TestAsyncResetCompletionSequence(unittest.TestCase):
    def _build_shared_world(self):
        device = make_device(block_bytes=4)
        device.add_zone("z0", 16)
        device.register_namespace(1, "tenant-a")
        device.claim_zone("z0", 1, "tenant-a")
        return device

    def test_strict_reset_blocks_before_io_completes(self):
        device = self._build_shared_world()
        device.append_simple("z0", 4, 1, "tenant-a", io_id="a1", complete=False)
        device.append_simple("z0", 4, 1, "tenant-a", io_id="a2", complete=False)
        self.assertEqual(device.pending_count(), 2)
        with expect_code(self, "RESET_IO_IN_FLIGHT"):
            device.reset_zone("z0", generation=1, nsid=1, tenant_id="tenant-a",
                              policy=ResetPolicy.STRICT)
        # Nothing committed: I/O still pending, epoch unchanged.
        self.assertEqual(device.pending_count(), 2)
        zone = device.get_zone("z0")
        self.assertEqual(zone.generation, 1)
        self.assertEqual(zone.write_pointer, 8)

    def test_fenced_reset_then_late_completions_cannot_release_new_state(self):
        device = self._build_shared_world()
        device.append_simple("z0", 4, 1, "tenant-a", io_id="a1", complete=False)
        device.append_simple("z0", 4, 1, "tenant-a", io_id="a2", complete=False)

        reset = device.reset_zone(
            "z0", generation=1, nsid=1, tenant_id="tenant-a", policy=ResetPolicy.FENCE
        )
        self.assertEqual(sorted(reset.fenced_io_ids), ["a1", "a2"])
        self.assertEqual(reset.new_generation, 2)
        self.assertEqual(device.pending_count(), 0)

        # New owner takes the zone.
        claim = device.claim_zone("z0", 3, "tenant-c")
        self.assertEqual(claim.generation, 3)

        # Old completion events arrive after the transition.
        for io_id in ("a1", "a2", "a1"):
            outcome = device.complete_io(io_id)
            self.assertTrue(outcome.stale, io_id)
            self.assertFalse(outcome.applied, io_id)
            self.assertEqual(outcome.status, "stale_fenced")

        # Old-generation appends (including the immediate pre-transfer epoch)
        # and an old-tenant request with the current generation all fail.
        for generation in (0, 1, 2):
            with expect_code(self, "STALE_GENERATION"):
                device.append_simple("z0", 4, 1, "tenant-a", generation=generation)
        with expect_code(self, "OWNER_MISMATCH"):
            device.append_simple("z0", 4, 1, "tenant-a", generation=3)

        # The valid new owner writes exactly one range at offset zero.
        new_write = device.append_simple("z0", 4, 3, "tenant-c", io_id="c1")
        self.assertTrue(new_write.committed)
        self.assertEqual((new_write.offset_blocks, new_write.write_pointer,
                          new_write.generation), (0, 4, 3))

        # Another old completion must still be a no-op.
        late = device.complete_io("a2")
        self.assertTrue(late.stale and not late.applied)

        zone = device.get_zone("z0")
        self.assertEqual(zone.generation, 3)
        self.assertEqual(zone.nsid, 3)
        self.assertEqual(zone.tenant_id, "tenant-c")
        self.assertEqual(zone.write_pointer, 4)
        self.assertEqual(len(zone.extents), 1)
        extent = zone.extents[0]
        self.assertEqual((extent.extent_id, extent.tenant_id, extent.nsid,
                          extent.offset_blocks, extent.length_blocks),
                         (new_write.extent_id, "tenant-c", 3, 0, 4))
        # The new owner's bytes are readable and untouched by stale events.
        payload = device.read_zone("z0", 0, 4, generation=3, nsid=3, tenant_id="tenant-c")
        self.assertEqual(len(payload), 16)
        self.assertTrue(device.verify_extent(new_write.extent_id))
        report = device.invariant_report()
        self.assertTrue(report["ok"], report["violations"])
        self.assertGreaterEqual(device.counters["stale_completions"], 4)

    def test_completion_unknown_after_hot_reset_is_safe_noop(self):
        device = self._build_shared_world()
        device.append_simple("z0", 2, 1, "tenant-a", io_id="orphan", complete=False)
        hot_reset(device)
        outcome = device.complete_io("orphan")
        self.assertEqual(outcome.status, "unknown")
        self.assertTrue(outcome.stale)
        self.assertFalse(outcome.applied)
        self.assertTrue(device.invariant_report()["ok"])

    def test_duplicate_completion_applies_extent_once(self):
        device = self._build_shared_world()
        result = device.append_simple("z0", 2, 1, "tenant-a", io_id="once", complete=False)
        first = device.complete_io("once")
        second = device.complete_io("once")
        self.assertTrue(first.applied)
        self.assertTrue(second.duplicate)
        self.assertEqual(len(device.get_zone("z0").extents), 1)


if __name__ == "__main__":
    unittest.main()
