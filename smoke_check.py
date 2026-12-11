#!/usr/bin/env python3
"""Zero-dependency end-to-end smoke check for the ZNS validator.

Runs the built-in stale-generation sequence and the GC throughput benchmark,
then prints ``SMOKE_OK`` and exits non-zero if any guarantee fails.  This is
intended as a fast, copy-pasteable verification entry point.
"""

from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from zns_validator import BUILTIN_BUG_SEQUENCE, run_benchmark, run_scenario  # noqa: E402


def main() -> int:
    scenario = run_scenario(BUILTIN_BUG_SEQUENCE)
    if not scenario["passed"]:
        print("SMOKE_FAIL: scenario", scenario["summary"])
        for failure in scenario["expectation_failures"]:
            print("  expectation failure:", failure)
        for violation in scenario["invariants"]["violations"]:
            print("  invariant violation:", violation)
        return 1

    benchmark = run_benchmark()
    gc = benchmark["gc_run"]
    if not benchmark["passed"]:
        print("SMOKE_FAIL: benchmark", benchmark)
        return 1

    print(
        "SMOKE_OK scenario_events=%d ratio=%.4f min_available=%s watermark=%s"
        % (
            scenario["summary"]["events"],
            gc["ratio_vs_baseline"],
            gc["min_available_zones"],
            gc["watermark"],
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
