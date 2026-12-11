"""Deterministic multi-namespace workload and GC throughput benchmark.

The benchmark drives the real :class:`ZnsDevice` and :class:`GarbageCollector`
data paths (real bytes, fencing, mapping updates and watermark checks) while
accounting service time on a virtual clock with a stated cost model.  GC work
is scheduled under a service quota so foreground writes retain at least the
required share of baseline throughput.  Everything is deterministic and runs
in milliseconds with no external dependencies.
"""

from __future__ import annotations

from dataclasses import dataclass, asdict
from typing import Any, Dict, List, Optional, Tuple

from .device import ZnsDevice
from .gc import GCReport
from .host import HostMappingTable
from .model import GC_OWNER_NSID, GC_TENANT_ID, Limits, sha256_hex

THROUGHPUT_THRESHOLD = 0.75


@dataclass
class BenchmarkConfig:
    seed: int = 20261212
    block_bytes: int = 4
    zone_count: int = 32
    zone_capacity_blocks: int = 32
    troubled_nsid: int = 1
    steady_nsids: Tuple[int, ...] = (2, 3, 4)
    rounds: int = 24
    ops_per_round_per_ns: int = 3
    write_blocks: int = 2
    setup_ops: int = 48
    setup_write_blocks: int = 4
    delete_modulus: int = 10
    delete_remainder_limit: int = 6
    watermark: int = 4
    gc_quota: float = 0.20
    cost_per_block: int = 1
    reset_cost: int = 2

    def validate(self) -> None:
        if self.zone_count < 20:
            raise ValueError("zone_count too small for the benchmark layout")
        if not 0.0 < self.gc_quota < 1.0:
            raise ValueError("gc_quota must be within (0, 1)")
        if self.watermark < 0:
            raise ValueError("watermark must be non-negative")


def expected_payload(nsid: int, lba: int, length_blocks: int, block_bytes: int) -> bytes:
    """Stable content tied to the namespace/LBA so relocation is verifiable."""
    total = length_blocks * block_bytes
    if total <= 0:
        return b""
    base = sha256_hex(("zns-bench:%s:%s:%s" % (nsid, lba, length_blocks)).encode("ascii")).encode("ascii")
    pattern = bytes((b ^ (nsid & 0xFF) ^ (lba & 0xFF)) for b in base)
    repeats = (total + len(pattern) - 1) // len(pattern)
    return (pattern * repeats)[:total]


class NamespaceWriter:
    """Rotates appends across a fixed assigned list of zones."""

    def __init__(self, device: ZnsDevice, host: HostMappingTable, nsid: int,
                 tenant_id: str, zone_ids: List[str], block_bytes: int):
        self.device = device
        self.host = host
        self.nsid = nsid
        self.tenant_id = tenant_id
        self.zone_ids = list(zone_ids)
        self.block_bytes = block_bytes
        self.cursor = 0
        self.current = None
        self.lba = 0
        self.writes = 0
        self.verified = 0

    def _ensure_zone(self, length_blocks: int):
        if self.current is not None and self.current.free_blocks >= length_blocks:
            return self.current
        while self.cursor < len(self.zone_ids):
            zone = self.device.get_zone(self.zone_ids[self.cursor])
            if zone.free_blocks >= length_blocks:
                self.current = zone
                return zone
            self.cursor += 1
        raise RuntimeError("namespace %s ran out of assigned zones" % self.nsid)

    def write(self, length_blocks: int) -> Tuple[Any, bytes]:
        zone = self._ensure_zone(length_blocks)
        payload = expected_payload(self.nsid, self.lba, length_blocks, self.block_bytes)
        result = self.device.append_simple(
            zone.zone_id,
            length_blocks,
            nsid=self.nsid,
            tenant_id=self.tenant_id,
            data=payload,
            complete=True,
        )
        self.host.bind_append(
            self.nsid, self.lba, self.tenant_id, result, sha256=sha256_hex(payload)
        )
        self.writes += 1
        lba = self.lba
        self.lba += 1
        return result, payload, lba


def _verify_mappings(device: ZnsDevice, host: HostMappingTable, block_bytes: int) -> Dict[int, int]:
    verified_by_ns: Dict[int, int] = {}
    for entry in host.all_entries():
        if entry.dead:
            continue
        actual = device.read_zone(
            entry.zone_id,
            entry.offset_blocks,
            entry.length_blocks,
            generation=entry.generation,
        )
        expected = expected_payload(entry.nsid, entry.lba, entry.length_blocks, block_bytes)
        if actual != expected:
            raise AssertionError(
                "data mismatch for nsid=%s lba=%s after GC" % (entry.nsid, entry.lba)
            )
        verified_by_ns[entry.nsid] = verified_by_ns.get(entry.nsid, 0) + 1
    return verified_by_ns


def _build_world(config: BenchmarkConfig, gc_enabled: bool):
    config.validate()
    device = ZnsDevice(
        limits=Limits(
            max_zones=config.zone_count + 8,
            max_namespaces=16,
            max_tenants=16,
            max_inflight=1024,
            max_gc_queue=256,
            max_zone_capacity_blocks=config.zone_capacity_blocks,
        ),
        block_bytes=config.block_bytes,
        gc_watermark=config.watermark,
        name="benchmark-%s" % ("gc" if gc_enabled else "baseline"),
    )
    zone_ids = ["z-%02d" % i for i in range(config.zone_count)]
    for zone_id in zone_ids:
        device.add_zone(zone_id, config.zone_capacity_blocks)

    troubled_zones = zone_ids[0:11]
    steady_partition: Dict[int, List[str]] = {}
    cursor = 11
    tenants = {1: "tenant-a"}
    for index, nsid in enumerate(config.steady_nsids):
        steady_partition[nsid] = zone_ids[cursor:cursor + 5]
        cursor += 5
        tenants[nsid] = "tenant-%s" % chr(ord("b") + index)
    gc_reserve = zone_ids[cursor:cursor + 6]
    if len(gc_reserve) < 4:
        raise RuntimeError("not enough zones for GC reserve")

    device.register_namespace(config.troubled_nsid, tenants[config.troubled_nsid])
    for zone_id in troubled_zones:
        device.claim_zone(zone_id, config.troubled_nsid, tenants[config.troubled_nsid])
    writers: Dict[int, NamespaceWriter] = {
        config.troubled_nsid: NamespaceWriter(
            device, HostMappingTable(), config.troubled_nsid,
            tenants[config.troubled_nsid], troubled_zones, config.block_bytes,
        )
    }
    host = writers[config.troubled_nsid].host
    for nsid in config.steady_nsids:
        device.register_namespace(nsid, tenants[nsid])
        for zone_id in steady_partition[nsid]:
            device.claim_zone(zone_id, nsid, tenants[nsid])
        writer = NamespaceWriter(
            device, host, nsid, tenants[nsid], steady_partition[nsid], config.block_bytes
        )
        writers[nsid] = writer

    for zone_id in gc_reserve:
        device.claim_zone(zone_id, GC_OWNER_NSID, GC_TENANT_ID)

    # Precondition: the troubled namespace fills six zones with setup writes.
    for _ in range(config.setup_ops):
        writers[config.troubled_nsid].write(config.setup_write_blocks)

    deleted_lbas: List[int] = []
    for lba in range(config.setup_ops):
        if (lba * 7 + 3) % config.delete_modulus < config.delete_remainder_limit:
            entry = host.get(config.troubled_nsid, lba)
            host.mark_dead(config.troubled_nsid, lba)
            device.invalidate_extent(entry.extent_id)
            deleted_lbas.append(lba)

    pressure_zones = troubled_zones[:6]
    if gc_enabled:
        for zone_id in pressure_zones:
            device.enqueue_gc(zone_id, reason="benchmark-pressure")

    layout = {
        "tenants": tenants,
        "troubled_zones": troubled_zones,
        "pressure_zones": pressure_zones,
        "steady_partition": steady_partition,
        "gc_reserve": gc_reserve,
        "deleted_lbas": deleted_lbas,
    }
    return device, host, writers, layout


def _run_world(config: BenchmarkConfig, gc_enabled: bool) -> Dict[str, Any]:
    device, host, writers, layout = _build_world(config, gc_enabled)

    fg_blocks = 0
    fg_ticks = 0
    gc_total = GCReport(watermark=config.watermark)
    gc_cost = 0
    round_records: List[Dict[str, Any]] = []

    window_blocks = config.ops_per_round_per_ns * len([config.troubled_nsid] + list(config.steady_nsids)) * config.write_blocks
    window_ticks = window_blocks * config.cost_per_block
    gc_window_budget = int(window_ticks * config.gc_quota / (1.0 - config.gc_quota))

    for round_index in range(config.rounds):
        round_blocks = 0
        for nsid in [config.troubled_nsid] + list(config.steady_nsids):
            for _ in range(config.ops_per_round_per_ns):
                result, payload, lba = writers[nsid].write(config.write_blocks)
                if not result.committed:
                    raise AssertionError("foreground append not committed: %s" % result)
                round_blocks += config.write_blocks
        fg_blocks += round_blocks
        fg_ticks += round_blocks * config.cost_per_block

        gc_window_cost = 0
        if gc_enabled:
            spent = 0
            while True:
                task = device.pop_gc_task()
                if task is None:
                    break
                outcome = device.gc.reclaim_zone(
                    task.zone_id,
                    cost_per_block=config.cost_per_block,
                    reset_cost=config.reset_cost,
                    host_map=host,
                )
                gc_total.add(outcome)
                gc_cost += outcome.cost_ticks
                gc_window_cost += outcome.cost_ticks
                spent += outcome.cost_ticks
                if spent >= gc_window_budget:
                    break
        round_records.append({
            "round": round_index,
            "foreground_blocks": round_blocks,
            "gc_cost_ticks": gc_window_cost,
            "queue_depth": device.gc_queue_depth(),
            "available_zones": device.available_zone_count(),
        })

    if gc_enabled:
        while True:
            task = device.pop_gc_task()
            if task is None:
                break
            outcome = device.gc.reclaim_zone(
                task.zone_id,
                cost_per_block=config.cost_per_block,
                reset_cost=config.reset_cost,
                host_map=host,
            )
            gc_total.add(outcome)
            gc_cost += outcome.cost_ticks

    verified = _verify_mappings(device, host, config.block_bytes)
    invariants = device.invariant_report()

    baseline_throughput = fg_blocks / fg_ticks if fg_ticks else 0.0
    elapsed = fg_ticks + gc_cost
    gc_throughput = fg_blocks / elapsed if elapsed else 0.0
    ratio = gc_throughput / baseline_throughput if baseline_throughput else 0.0

    reclaimed = set(gc_total.reclaimed_zones)
    ns_stats = []
    unaffected_ok = True
    deleted_count = len(layout["deleted_lbas"])
    for nsid in [config.troubled_nsid] + list(config.steady_nsids):
        writer = writers[nsid]
        is_troubled = nsid == config.troubled_nsid
        victim_hit = sorted(set(layout["pressure_zones"]) & reclaimed) if is_troubled else []
        assigned = layout["troubled_zones"] if is_troubled else layout["steady_partition"][nsid]
        steady_victim = sorted(set(assigned) & reclaimed) if not is_troubled else []
        if not is_troubled and steady_victim:
            unaffected_ok = False
        expected_live = writer.writes - (deleted_count if is_troubled else 0)
        ns_stats.append({
            "nsid": nsid,
            "tenant": layout["tenants"][nsid],
            "writes": writer.writes,
            "mappings_verified": verified.get(nsid, 0),
            "gc_victim_zones": victim_hit if is_troubled else steady_victim,
            "unaffected": not is_troubled,
            "expected_live_mappings": expected_live,
            "all_data_verified": verified.get(nsid, 0) == expected_live,
        })

    return {
        "device": device,
        "host": host,
        "layout": layout,
        "fg_blocks": fg_blocks,
        "fg_ticks": fg_ticks,
        "gc_cost_ticks": gc_cost,
        "elapsed_ticks": elapsed,
        "baseline_throughput_blocks_per_tick": baseline_throughput,
        "gc_throughput_blocks_per_tick": gc_throughput,
        "ratio": ratio,
        "gc_report": gc_total.to_dict(),
        "invariants": invariants,
        "ns_stats": ns_stats,
        "unaffected_namespaces_ok": unaffected_ok,
        "verified_mappings": verified,
        "rounds": round_records,
        "deleted_lbas": layout["deleted_lbas"],
    }


def run_benchmark(config: Optional[BenchmarkConfig] = None) -> Dict[str, Any]:
    """Run baseline (GC off) and GC-on worlds and return the SLO report."""
    config = config or BenchmarkConfig()
    config.validate()
    baseline = _run_world(config, gc_enabled=False)
    gc_world = _run_world(config, gc_enabled=True)

    ratio = gc_world["ratio"]
    watermark_min = gc_world["gc_report"]["min_available_zones"]
    watermark_ok = bool(gc_world["gc_report"]["watermark_ok"])
    invariants_ok = gc_world["invariants"]["ok"] and baseline["invariants"]["ok"]
    isolation_ok = gc_world["unaffected_namespaces_ok"]
    data_ok = all(stat["all_data_verified"] for stat in gc_world["ns_stats"])
    passed = (
        ratio + 1e-12 >= THROUGHPUT_THRESHOLD
        and watermark_ok
        and invariants_ok
        and isolation_ok
        and data_ok
    )

    return {
        "benchmark": "zns-gc-throughput-watermark",
        "passed": passed,
        "threshold": THROUGHPUT_THRESHOLD,
        "config": asdict(config),
        "baseline": {
            "foreground_blocks": baseline["fg_blocks"],
            "service_ticks": baseline["fg_ticks"],
            "throughput_blocks_per_tick": baseline["baseline_throughput_blocks_per_tick"],
            "invariants_ok": baseline["invariants"]["ok"],
        },
        "gc_run": {
            "foreground_blocks": gc_world["fg_blocks"],
            "foreground_service_ticks": gc_world["fg_ticks"],
            "gc_service_ticks": gc_world["gc_cost_ticks"],
            "elapsed_ticks": gc_world["elapsed_ticks"],
            "throughput_blocks_per_tick": gc_world["gc_throughput_blocks_per_tick"],
            "ratio_vs_baseline": ratio,
            "watermark": config.watermark,
            "min_available_zones": watermark_min,
            "watermark_ok": watermark_ok,
            "gc": gc_world["gc_report"],
            "namespaces": gc_world["ns_stats"],
            "unaffected_namespaces_ok": isolation_ok,
            "data_verified": data_ok,
            "invariants_ok": invariants_ok,
            "invariant_violations": gc_world["invariants"]["violations"],
        },
        "note": (
            "Virtual block-service clock; GC is scheduled with a %.0f%% service "
            "quota. Ratio = foreground service ticks / (foreground + GC ticks)."
            % (config.gc_quota * 100)
        ),
    }
