"""Deterministic JSON scenario runner / validator.

A scenario is a declarative sequence of controller events (zone setup,
namespaces, fenced appends, asynchronous completions, resets, owner changes,
GC and hot reset/reconciliation).  Every event result is recorded; events may
declare ``expect_error`` with a stable code so the narrative failure sequences
can assert that stale/illegal operations fail explicitly.

The runner finishes with a global invariant check and a ``PASS``/``FAIL``
verdict suitable for CLI use and generated verification scripts.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, List, Optional

from .device import ZnsDevice
from .errors import ZnsError
from .host import HostMappingTable, HostZoneRecord
from .model import Limits, ResetPolicy
from .recovery import hot_reset, reconcile
from .workload import run_benchmark  # noqa: F401  (re-exported for convenience)


def _limits_from_payload(payload: Dict[str, Any]) -> Limits:
    raw = payload.get("limits") or {}
    known = {field for field in Limits.__dataclass_fields__}
    kwargs = {key: value for key, value in raw.items() if key in known}
    return Limits(**kwargs)


def _parse_policy(value: Any) -> ResetPolicy:
    if value is None:
        return ResetPolicy.STRICT
    if isinstance(value, ResetPolicy):
        return value
    return ResetPolicy(str(value))


class ScenarioRunner:
    def __init__(self, payload: Dict[str, Any]):
        self.payload = payload
        self.device = ZnsDevice(
            limits=_limits_from_payload(payload),
            block_bytes=int(payload.get("block_bytes", 4096)),
            name=str(payload.get("name", "scenario")),
            gc_watermark=int(payload.get("watermark", 2)),
        )
        self.host = HostMappingTable()
        self.recovery_report: Optional[Dict[str, Any]] = None
        self.expectation_failures: List[Dict[str, Any]] = []
        self.unexpected_errors: List[Dict[str, Any]] = []

        for ns in payload.get("namespaces", []) or []:
            self.device.register_namespace(
                int(ns["nsid"]), str(ns.get("tenant", "tenant-%s" % ns["nsid"])),
                str(ns.get("name", "")),
            )

        for zone in payload.get("zones", []) or []:
            owner = zone.get("owner") or {}
            nsid = zone.get("nsid", owner.get("nsid"))
            tenant = zone.get("tenant_id", zone.get("tenant", owner.get("tenant")))
            self.device.seed_zone(
                str(zone["id"]),
                int(zone["capacity"]),
                state=zone.get("state", "empty"),
                nsid=nsid,
                tenant_id=tenant,
                generation=int(zone.get("generation", 0) or 0),
                write_pointer=int(zone.get("write_pointer", 0) or 0),
            )

        for mapping in payload.get("host_mappings", []) or []:
            self.host.bind(
                nsid=int(mapping["nsid"]),
                lba=int(mapping["lba"]),
                tenant_id=str(mapping.get("tenant", "")),
                zone_id=str(mapping["zone_id"]),
                offset_blocks=int(mapping["offset_blocks"]),
                length_blocks=int(mapping["length_blocks"]),
                generation=int(mapping.get("generation", 0)),
                extent_id=str(mapping.get("extent_id", "seed-%s-%s" % (mapping["nsid"], mapping["lba"]))),
                sha256=str(mapping.get("sha256", "")),
            )
            if mapping.get("dead"):
                key = (int(mapping["nsid"]), int(mapping["lba"]))
                entry = self.host._entries.get(key)
                if entry is not None:
                    entry.dead = True

    # ------------------------------------------------------------------ #
    def _event_append(self, event: Dict[str, Any], force_async: bool = False) -> Dict[str, Any]:
        data = None
        if event.get("data_hex"):
            data = bytes.fromhex(str(event["data_hex"]))
        elif event.get("data_b64"):
            import base64

            data = base64.b64decode(str(event["data_b64"]))
        complete = bool(event.get("complete", True)) and not force_async
        result = self.device.append_simple(
            str(event["zone"]),
            int(event["length"]),
            nsid=int(event["nsid"]),
            tenant_id=str(event["tenant"]),
            generation=event.get("generation"),
            data=data,
            io_id=event.get("io_id"),
            complete=complete,
            data_nsid=event.get("data_nsid"),
            data_tenant=event.get("data_tenant"),
        )
        if event.get("lba") is not None and complete and result.committed:
            self.host.bind_append(
                int(event["nsid"]), int(event["lba"]), str(event["tenant"]), result
            )
        return result.to_dict()

    def _event_reconcile(self, event: Dict[str, Any]) -> Dict[str, Any]:
        host_zones: Dict[str, HostZoneRecord] = {}
        for zone_id, record in (event.get("host_zones") or {}).items():
            host_zones[zone_id] = HostZoneRecord(
                zone_id=str(zone_id),
                nsid=record.get("nsid"),
                tenant_id=record.get("tenant"),
                generation=int(record.get("generation", 0)),
                write_pointer=int(record.get("write_pointer", 0)),
                capacity_blocks=record.get("capacity"),
            )
        report = reconcile(self.device, self.host, host_zones)
        self.recovery_report = report.to_dict()
        return self.recovery_report

    def dispatch(self, event: Dict[str, Any]) -> Any:
        op = str(event.get("op", "")).strip()
        if op == "add_zone":
            zone = self.device.add_zone(
                str(event["id"]), int(event["capacity"]), state=event.get("state", "empty")
            )
            return zone.to_dict()
        if op == "seed_zone":
            owner = event.get("owner") or {}
            zone = self.device.seed_zone(
                str(event["id"]), int(event["capacity"]),
                state=event.get("state", "empty"),
                nsid=event.get("nsid", owner.get("nsid")),
                tenant_id=event.get("tenant", owner.get("tenant")),
                generation=int(event.get("generation", 0) or 0),
                write_pointer=int(event.get("write_pointer", 0) or 0),
            )
            return zone.to_dict()
        if op == "register_namespace":
            return self.device.register_namespace(
                int(event["nsid"]), str(event.get("tenant", "tenant-%s" % event["nsid"])),
                str(event.get("name", "")),
            ).to_dict()
        if op == "claim":
            return self.device.claim_zone(
                str(event["zone"]), int(event["nsid"]), str(event["tenant"]),
                generation=event.get("generation"),
                force_reset=bool(event.get("force_reset", False)),
                policy=_parse_policy(event.get("policy", "fence")),
            ).to_dict()
        if op == "append":
            return self._event_append(event)
        if op in ("append_async", "submit_append"):
            return self._event_append(event, force_async=True)
        if op == "complete":
            return self.device.complete_io(
                str(event["io_id"]), success=bool(event.get("success", True))
            ).to_dict()
        if op == "reset":
            return self.device.reset_zone(
                str(event["zone"]),
                generation=event.get("generation"),
                nsid=event.get("nsid"),
                tenant_id=event.get("tenant"),
                policy=_parse_policy(event.get("policy", "strict")),
                reason=str(event.get("reason", "")),
            ).to_dict()
        if op == "drain":
            return {"completed": self.device.drain_pending(event.get("zone"))}
        if op == "open":
            return self.device.open_zone(str(event["zone"]), explicit=bool(event.get("explicit", True))).to_dict()
        if op == "close":
            return self.device.close_zone(str(event["zone"])).to_dict()
        if op == "set_state":
            return self.device.transition_state(str(event["zone"]), event["state"]).to_dict()
        if op == "delete_lba":
            entry = self.host.get(int(event["nsid"]), int(event["lba"]))
            self.host.mark_dead(int(event["nsid"]), int(event["lba"]))
            self.device.invalidate_extent(entry.extent_id)
            return {"deleted": entry.to_dict()}
        if op == "invalidate_extent":
            return self.device.invalidate_extent(str(event["extent_id"])).to_dict()
        if op == "gc_enqueue":
            return self.device.enqueue_gc(
                str(event["zone"]), reason=str(event.get("reason", "scenario")),
                priority=int(event.get("priority", 0)),
            ).to_dict()
        if op == "gc_run":
            report = self.device.gc.run(
                max_tasks=event.get("max_tasks"),
                auto=bool(event.get("auto", False)),
                threshold=float(event.get("threshold", 0.6)),
                max_zones=event.get("max_zones"),
                cost_per_block=int(event.get("cost_per_block", 1)),
                reset_cost=int(event.get("reset_cost", 2)),
                max_cost_ticks=event.get("max_cost_ticks"),
                host_map=self.host,
            )
            return report.to_dict()
        if op == "gc_reclaim":
            return self.device.gc.reclaim_zone(
                str(event["zone"]),
                cost_per_block=int(event.get("cost_per_block", 1)),
                reset_cost=int(event.get("reset_cost", 2)),
                host_map=self.host,
            ).to_dict()
        if op == "hot_reset":
            return hot_reset(self.device)
        if op == "reconcile":
            return self._event_reconcile(event)
        if op == "invariants":
            return self.device.invariant_report()
        if op == "snapshot":
            return self.device.snapshot()
        raise ValueError("unknown event op: %r" % op)

    def run(self) -> Dict[str, Any]:
        event_reports: List[Dict[str, Any]] = []
        succeeded = 0
        failed = 0
        expected_matches = 0

        for index, event in enumerate(self.payload.get("events", []) or []):
            report: Dict[str, Any] = {"index": index, "op": str(event.get("op", ""))}
            expected_code = event.get("expect_error")
            expect_ok = event.get("expect_ok")
            try:
                result = self.dispatch(event)
                report["ok"] = True
                report["result"] = result
                succeeded += 1
                if expected_code:
                    report["expectation_matched"] = False
                    self.expectation_failures.append({
                        "index": index, "op": report["op"],
                        "expected": expected_code, "actual": None,
                    })
                elif expect_ok is False:
                    report["expectation_matched"] = False
                    self.expectation_failures.append({
                        "index": index, "op": report["op"], "expected": "error", "actual": "success",
                    })
                else:
                    report["expectation_matched"] = True
                    expected_matches += 1
            except ZnsError as exc:
                failed += 1
                error_dict = exc.to_dict()
                report["ok"] = False
                report["error"] = error_dict
                if expected_code == exc.code:
                    report["expectation_matched"] = True
                    expected_matches += 1
                else:
                    report["expectation_matched"] = False
                    self.expectation_failures.append({
                        "index": index, "op": report["op"],
                        "expected": expected_code or "success", "actual": exc.code,
                    })
            except Exception as exc:  # noqa: BLE001 - scenario must record and verdict-fail
                failed += 1
                report["ok"] = False
                report["error"] = {
                    "code": "INTERNAL_ERROR",
                    "message": "%s: %s" % (type(exc).__name__, exc),
                    "details": {},
                }
                self.unexpected_errors.append(report["error"])
                self.expectation_failures.append({
                    "index": index, "op": report["op"],
                    "expected": expected_code or "success", "actual": "INTERNAL_ERROR",
                })
            event_reports.append(report)

        invariants = self.device.invariant_report()
        passed = (
            not self.expectation_failures
            and not self.unexpected_errors
            and invariants["ok"]
        )
        return {
            "name": self.payload.get("name", ""),
            "description": self.payload.get("description", ""),
            "passed": passed,
            "verdict": "PASS" if passed else "FAIL",
            "summary": {
                "events": len(event_reports),
                "succeeded": succeeded,
                "failed": failed,
                "expectation_matches": expected_matches,
                "expectation_failures": len(self.expectation_failures),
                "unexpected_errors": len(self.unexpected_errors),
                "invariants_ok": invariants["ok"],
            },
            "events": event_reports,
            "invariants": invariants,
            "recovery": self.recovery_report,
            "snapshot": self.device.snapshot(),
            "expectation_failures": self.expectation_failures,
        }


def run_scenario(payload: Dict[str, Any]) -> Dict[str, Any]:
    return ScenarioRunner(payload).run()


def run_scenario_file(path: str) -> Dict[str, Any]:
    file_path = Path(path)
    payload = json.loads(file_path.read_text(encoding="utf-8"))
    return run_scenario(payload)


BUILTIN_BUG_SEQUENCE: Dict[str, Any] = {
    "name": "nvme-zns-generation-fencing-bug-sequence",
    "description": (
        "Reproduces the shared-zone stale-generation append/reset/completion "
        "sequence and proves every old event is fenced."
    ),
    "block_bytes": 4,
    "limits": {"max_zones": 16, "max_namespaces": 8, "max_tenants": 8,
               "max_inflight": 64, "max_gc_queue": 32},
    "namespaces": [
        {"nsid": 1, "tenant": "tenant-a", "name": "ns-a"},
        {"nsid": 2, "tenant": "tenant-b", "name": "ns-b"},
    ],
    "zones": [
        {"id": "z0", "capacity": 16, "nsid": 1, "tenant": "tenant-a", "generation": 1},
        {"id": "z1", "capacity": 16, "nsid": 2, "tenant": "tenant-b", "generation": 1},
    ],
    "events": [
        {"op": "append", "zone": "z0", "length": 4, "nsid": 1, "tenant": "tenant-a",
         "io_id": "a1", "complete": False, "lba": 100},
        {"op": "reset", "zone": "z0", "generation": 1, "nsid": 1, "tenant": "tenant-a",
         "policy": "fence", "expect_error": None},
        {"op": "claim", "zone": "z0", "nsid": 3, "tenant": "tenant-c",
         "force_reset": False},
        {"op": "complete", "io_id": "a1"},
        {"op": "append", "zone": "z0", "length": 4, "nsid": 1, "tenant": "tenant-a",
         "generation": 1, "expect_error": "STALE_GENERATION"},
        {"op": "reset", "zone": "z0", "generation": 2, "nsid": 1, "tenant": "tenant-a",
         "expect_error": "STALE_GENERATION"},
        {"op": "append", "zone": "z0", "length": 4, "nsid": 3, "tenant": "tenant-c",
         "lba": 200, "io_id": "c1"},
        {"op": "complete", "io_id": "a1"},
        {"op": "append", "zone": "z1", "length": 2, "nsid": 2, "tenant": "tenant-b",
         "lba": 300},
        {"op": "hot_reset"},
        {"op": "reconcile", "host_zones": {
            "z0": {"nsid": 1, "tenant": "tenant-a", "generation": 1,
                   "write_pointer": 8, "capacity": 16},
        }},
        {"op": "invariants"},
    ],
}
