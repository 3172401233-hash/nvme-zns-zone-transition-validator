"""Real-thread interleaving stress: the lock and generation fencing must hold."""

import random
import threading
import unittest

from tests.factories import make_device
from zns_validator import Limits, ResetPolicy, ZnsError


class TestThreadedInterleaving(unittest.TestCase):
    def test_mixed_tenants_appends_resets_and_gc_keep_invariants(self):
        device = make_device(
            block_bytes=2,
            watermark=2,
            limits=Limits(max_zones=8, max_namespaces=8, max_tenants=8,
                          max_inflight=512, max_gc_queue=64, max_events=20000),
        )
        zone_ids = ["z%d" % i for i in range(6)]
        for zone_id in zone_ids:
            device.add_zone(zone_id, 32)
        owners = [(1, "tenant-a"), (2, "tenant-b"), (3, "tenant-c")]
        for index, zone_id in enumerate(zone_ids):
            nsid, tenant = owners[index % len(owners)]
            device.register_namespace(nsid, tenant)
            device.claim_zone(zone_id, nsid, tenant)

        rng = random.Random(20261212)
        errors = []
        stop = threading.Event()

        def worker(worker_id: int) -> None:
            try:
                for step in range(100):
                    if stop.is_set():
                        return
                    zone_id = zone_ids[rng.randrange(len(zone_ids))]
                    zone = device.get_zone(zone_id)
                    generation = zone.generation if rng.random() < 0.8 else max(0, zone.generation - 1)
                    nsid, tenant = zone.nsid, zone.tenant_id
                    action = rng.random()
                    try:
                        if action < 0.55:
                            result = device.append_simple(
                                zone_id,
                                rng.choice([1, 2, 4]),
                                nsid=nsid,
                                tenant_id=tenant,
                                generation=generation,
                                io_id="w%d-%d" % (worker_id, step),
                                complete=False,
                            )
                            if rng.random() < 0.85:
                                device.complete_io(result.io_id)
                        elif action < 0.82:
                            device.reset_zone(
                                zone_id,
                                generation=generation,
                                nsid=nsid,
                                tenant_id=tenant,
                                policy=ResetPolicy.FENCE,
                            )
                        else:
                            device.enqueue_gc(zone_id, reason="stress")
                    except ZnsError:
                        # Explicit fencing/state/cap rejections are the expected,
                        # safe outcome of racy interleavings.
                        pass
            except Exception as exc:  # pragma: no cover - recorded for assertion
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(worker_id,)) for worker_id in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=60)
        stop.set()
        for thread in threads:
            self.assertFalse(thread.is_alive(), "worker thread did not finish")
        self.assertEqual(errors, [])

        report = device.invariant_report()
        self.assertTrue(report["ok"], msg=report["violations"])
        self.assertLessEqual(device.gc_queue_depth(), device.limits.max_gc_queue)
        self.assertLessEqual(device.pending_count(), device.limits.max_inflight)
        # Every zone still has exactly one owner/generation/WP by construction.
        for zone in device.list_zones():
            self.assertIsNotNone(zone.tenant_id)
            self.assertGreaterEqual(zone.generation, 1)
            self.assertLessEqual(zone.write_pointer, zone.capacity_blocks)


if __name__ == "__main__":
    unittest.main()
