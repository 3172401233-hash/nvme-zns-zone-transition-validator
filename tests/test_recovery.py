"""Hot reset recovery and host/controller reconciliation."""

import json
import unittest

from tests.factories import make_device
from zns_validator import (
    HostMappingTable,
    HostZoneRecord,
    MediaJournal,
    ZnsDevice,
    hot_reset,
    reconcile,
    run_scenario,
    BUILTIN_BUG_SEQUENCE,
)


class TestJournalPersistence(unittest.TestCase):
    def test_journal_json_roundtrip_replays_identical_state(self):
        device = make_device(block_bytes=4)
        device.add_zone("z0", 8)
        device.register_namespace(1, "a")
        device.claim_zone("z0", 1, "a")
        device.append_simple("z0", 2, 1, "a", data=b"01234567", io_id="d1")
        text = device.media_json()
        restored = ZnsDevice.from_journal(MediaJournal.from_json(text), block_bytes=4)
        zone = restored.get_zone("z0")
        self.assertEqual(zone.generation, 1)
        self.assertEqual(zone.write_pointer, 2)
        self.assertEqual(bytes(zone.backing[:8]), b"01234567")
        self.assertEqual(zone.extents[0].sha256, device.get_zone("z0").extents[0].sha256)


class TestHotResetReconciliation(unittest.TestCase):
    def test_host_ahead_pointer_mapping_is_discarded_and_write_continues_at_device_wp(self):
        device = make_device(block_bytes=4)
        device.add_zone("z0", 16)
        device.register_namespace(1, "a")
        device.claim_zone("z0", 1, "a")
        device.append_simple("z0", 4, 1, "a", io_id="committed")
        device.append_simple("z0", 4, 1, "a", io_id="reserved", complete=False)

        host = HostMappingTable()
        committed = device.get_zone("z0").extents[0]
        host.bind(1, 100, "a", "z0", 0, 4, 1, committed.extent_id)
        host.bind(1, 101, "a", "z0", 4, 4, 1, "phantom-extent")
        host_zones = {
            "z0": HostZoneRecord("z0", 1, "a", generation=1, write_pointer=8, capacity_blocks=16)
        }

        reset_info = hot_reset(device)
        self.assertEqual(reset_info["zones_recovered"], 1)
        recovered = device.get_zone("z0")
        self.assertEqual(recovered.write_pointer, 4)
        self.assertEqual(len(recovered.extents), 1)

        report = reconcile(device, host, host_zones)
        self.assertEqual(report.verdict, "RECONCILED")
        codes = {div["code"] for zone in report.zones for div in zone.divergences}
        self.assertIn("HOST_WRITE_POINTER_AHEAD", codes)
        discarded_lbas = [m["lba"] for zone in report.zones for m in zone.discarded_mappings]
        self.assertEqual(discarded_lbas, [101])
        self.assertIsNotNone(host.get(1, 100))  # durable mapping kept
        with self.assertRaises(Exception):
            host.get(1, 101)

        # The next append follows the recovered pointer (offset 4), never the
        # host's stale 8, so valid data at [0,4) is not overwritten.
        follow = device.append_simple("z0", 4, 1, "a", generation=1, io_id="after")
        self.assertEqual(follow.offset_blocks, 4)
        self.assertEqual(follow.write_pointer, 8)
        self.assertTrue(device.verify_extent(committed.extent_id))
        self.assertTrue(device.invariant_report()["ok"])

    def test_generation_and_owner_mismatch_are_classified(self):
        device = make_device(block_bytes=4)
        device.add_zone("z0", 8)
        device.register_namespace(1, "a")
        device.claim_zone("z0", 1, "a")
        device.reset_zone("z0", generation=1)  # gen 2, owner still a
        device.claim_zone("z0", 2, "b")        # gen 3, owner b
        host_zones = {
            "z0": HostZoneRecord("z0", 1, "a", generation=1, write_pointer=0, capacity_blocks=8)
        }
        hot_reset(device)
        report = reconcile(device, HostMappingTable(), host_zones)
        codes = {div["code"] for zone in report.zones for div in zone.divergences}
        self.assertEqual(codes, {"GENERATION_MISMATCH", "OWNER_MISMATCH"})
        actions = {action["action"] for zone in report.zones for action in zone.actions}
        self.assertIn("ADOPT_DEVICE_GENERATION", actions)
        self.assertIn("ADOPT_DEVICE_OWNER", actions)

    def test_consistent_host_produces_consistent_verdict(self):
        device = make_device(block_bytes=4)
        device.add_zone("z0", 8)
        device.register_namespace(1, "a")
        device.claim_zone("z0", 1, "a")
        device.append_simple("z0", 2, 1, "a")
        host_zones = {
            "z0": HostZoneRecord("z0", 1, "a", generation=1, write_pointer=2, capacity_blocks=8)
        }
        hot_reset(device)
        report = reconcile(device, HostMappingTable(), host_zones)
        self.assertEqual(report.verdict, "CONSISTENT")
        self.assertEqual(report.divergence_count, 0)

    def test_capacity_and_valid_data_are_explainable(self):
        device = make_device(block_bytes=4)
        device.add_zone("z0", 12)
        device.register_namespace(1, "a")
        device.claim_zone("z0", 1, "a")
        device.append_simple("z0", 3, 1, "a")
        hot_reset(device)
        report = reconcile(device, HostMappingTable(), None)
        zone_report = report.zones[0].to_dict()
        self.assertEqual(zone_report["device"]["capacity_blocks"], 12)
        self.assertIn("append_commit journal records", zone_report["explanation"][0])
        self.assertTrue(zone_report["data_verified"])
        # Report is JSON serializable (the CLI/grader consume JSON).
        json.dumps(report.to_dict(), ensure_ascii=False)

    def test_builtin_scenario_includes_recovery_reconciliation(self):
        report = run_scenario(BUILTIN_BUG_SEQUENCE)
        self.assertTrue(report["passed"], report["summary"])
        self.assertEqual(report["recovery"]["verdict"], "RECONCILED")
        z0 = next(z for z in report["recovery"]["zones"] if z["zone_id"] == "z0")
        codes = {d["code"] for d in z0["divergences"]}
        self.assertEqual(
            codes,
            {"GENERATION_MISMATCH", "OWNER_MISMATCH", "HOST_WRITE_POINTER_AHEAD"},
        )


if __name__ == "__main__":
    unittest.main()
