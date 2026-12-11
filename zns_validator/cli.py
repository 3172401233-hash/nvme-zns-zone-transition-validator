"""Command line interface for the ZNS zone-transition validator."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional

from .model import VERSION
from .scenario import BUILTIN_BUG_SEQUENCE, run_scenario, run_scenario_file
from .workload import BenchmarkConfig, run_benchmark


def _print_json(payload: Dict[str, Any], stream=None) -> None:
    json.dump(payload, stream or sys.stdout, ensure_ascii=False, indent=2, sort_keys=False)
    (stream or sys.stdout).write("\n")


def _repo_example(name: str) -> Optional[Path]:
    candidate = Path(__file__).resolve().parent.parent / "examples" / name
    return candidate if candidate.exists() else None


def _cmd_run(args: argparse.Namespace) -> int:
    path = Path(args.scenario)
    if not path.exists():
        print("scenario file not found: %s" % path, file=sys.stderr)
        return 2
    report = run_scenario_file(str(path))
    _print_json(report)
    return 0 if report["passed"] else 1


def _cmd_demo(args: argparse.Namespace) -> int:
    example = _repo_example("scenario_bug_sequence.json")
    if example is not None and not args.builtin:
        report = run_scenario_file(str(example))
        source = str(example)
    else:
        report = run_scenario(BUILTIN_BUG_SEQUENCE)
        source = "builtin"
    if not args.quiet:
        print("# demo scenario source: %s" % source, file=sys.stderr)
    _print_json(report)
    return 0 if report["passed"] else 1


def _cmd_benchmark(args: argparse.Namespace) -> int:
    config = BenchmarkConfig(seed=args.seed)
    if args.quick:
        config.rounds = 12
        config.setup_ops = 24
        config.delete_remainder_limit = 6
    report = run_benchmark(config)
    if args.text:
        gc = report["gc_run"]
        print("ZNS GC benchmark: %s" % ("PASS" if report["passed"] else "FAIL"))
        print("baseline throughput : %.4f blocks/tick"
              % report["baseline"]["throughput_blocks_per_tick"])
        print("GC-on throughput    : %.4f blocks/tick"
              % gc["throughput_blocks_per_tick"])
        print("ratio vs baseline   : %.4f (threshold %.2f)"
              % (gc["ratio_vs_baseline"], report["threshold"]))
        print("available zones min : %s (watermark %s, ok=%s)"
              % (gc["min_available_zones"], gc["watermark"], gc["watermark_ok"]))
        print("unaffected namespaces: %s" % gc["unaffected_namespaces_ok"])
        print("invariants          : %s" % gc["invariants_ok"])
        print("GC reclaimed zones  : %s" % gc["gc"]["reclaimed_zones"])
    else:
        _print_json(report)
    return 0 if report["passed"] else 1


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python3 -m zns_validator",
        description="NVMe ZNS zone transition, fencing, recovery and GC validator",
    )
    parser.add_argument("--version", action="version", version="zns_validator %s" % VERSION)
    sub = parser.add_subparsers(dest="command", required=True)

    run_parser = sub.add_parser("run", help="run a JSON scenario file and print the report")
    run_parser.add_argument("scenario", help="path to scenario JSON")
    run_parser.set_defaults(func=_cmd_run)

    demo_parser = sub.add_parser("demo", help="run the built-in stale-generation sequence")
    demo_parser.add_argument("--builtin", action="store_true", help="use embedded scenario")
    demo_parser.add_argument("--quiet", action="store_true", help="suppress status line")
    demo_parser.set_defaults(func=_cmd_demo)

    bench_parser = sub.add_parser("benchmark", help="run GC watermark/75%% throughput benchmark")
    bench_parser.add_argument("--seed", type=int, default=20261212)
    bench_parser.add_argument("--quick", action="store_true", help="smaller fast run")
    bench_parser.add_argument("--text", action="store_true", help="human-readable summary")
    bench_parser.set_defaults(func=_cmd_benchmark)

    return parser


def main(argv: Optional[List[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":
    raise SystemExit(main())
