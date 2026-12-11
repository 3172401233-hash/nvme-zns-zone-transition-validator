#!/usr/bin/env bash
# One-command verification gate for the NVMe ZNS zone-transition validator.
# Uses only the Python 3.8+ standard library. Exits non-zero on any failure.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "${ROOT_DIR}"

PYTHON="${PYTHON:-python3}"

echo "== Python =="
"${PYTHON}" --version

echo "== Unit tests (unittest) =="
"${PYTHON}" -m unittest discover -s tests

echo "== Smoke check (fencing sequence + GC SLO) =="
"${PYTHON}" smoke_check.py

echo "== Scenario: bug sequence =="
"${PYTHON}" -m zns_validator run examples/scenario_bug_sequence.json >/dev/null

echo "== Scenario: GC watermark =="
"${PYTHON}" -m zns_validator run examples/scenario_gc_watermark.json >/dev/null

echo "== GC throughput benchmark =="
"${PYTHON}" -m zns_validator benchmark --text

echo "ALL_VERIFY_CHECKS_PASSED"
