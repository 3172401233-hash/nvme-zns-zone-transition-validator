"""Deterministic test builders shared by the unittest modules."""

from __future__ import annotations

import pathlib
import sys
from contextlib import contextmanager
from typing import Iterator

ROOT = pathlib.Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from zns_validator import (  # noqa: E402
    Limits,
    ResetPolicy,
    ZnsDevice,
    ZnsError,
)


def make_device(
    block_bytes: int = 4,
    limits: Limits | None = None,
    watermark: int = 2,
    name: str = "test-device",
) -> ZnsDevice:
    return ZnsDevice(
        limits=limits or Limits(),
        block_bytes=block_bytes,
        gc_watermark=watermark,
        name=name,
    )


def add_owned_zone(
    device: ZnsDevice,
    zone_id: str,
    capacity: int = 16,
    nsid: int = 1,
    tenant: str = "tenant-a",
) -> object:
    device.add_zone(zone_id, capacity)
    device.register_namespace(nsid, tenant)
    return device.claim_zone(zone_id, nsid, tenant)


@contextmanager
def expect_code(testcase, code: str) -> Iterator[ZnsError]:
    """Assert that the wrapped block raises ZnsError with ``code``."""
    with testcase.assertRaises(ZnsError) as context:
        yield context
    actual = context.exception.code
    testcase.assertEqual(
        actual,
        code,
        "expected error code %s but got %s (%s)"
        % (code, actual, getattr(context.exception, "message", "")),
    )


def fill_zone(device: ZnsDevice, zone_id: str, capacity: int, length: int = 4,
              nsid: int = 1, tenant: str = "tenant-a") -> list:
    """Fill a zone with synchronous appends of ``length`` blocks."""
    results = []
    written = 0
    while written + length <= capacity:
        results.append(
            device.append_simple(zone_id, length, nsid, tenant)
        )
        written += length
    return results


EXAMPLE_BUG_SCENARIO = ROOT / "examples" / "scenario_bug_sequence.json"
EXAMPLE_GC_SCENARIO = ROOT / "examples" / "scenario_gc_watermark.json"
