"""Acceptance entry point.

Examples:
    python run_acceptance.py            # simulator + real multi-process run
    python run_acceptance.py --sim-only
    python run_acceptance.py --json report.json
"""

from __future__ import annotations

import argparse
import json
import sys

from alertvalidator.acceptance.multiprocess_runner import (
    run_multiprocess_acceptance,
)
from alertvalidator.acceptance.scoring import passes_slo
from alertvalidator.acceptance.sim_scenarios import ALL_SCENARIOS


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--sim-only", action="store_true")
    parser.add_argument("--mp-only", action="store_true")
    parser.add_argument("--json", dest="json_path")
    args = parser.parse_args(argv)

    reports = []
    if not args.mp_only:
        for scenario in ALL_SCENARIOS:
            result = scenario()
            reports.append(result.evaluate())
    if not args.sim_only:
        result = run_multiprocess_acceptance()
        reports.append(result.evaluate())

    width = max(len(item["name"]) for item in reports)
    all_pass = True
    for report in reports:
        ok, failures = passes_slo(report)
        all_pass &= ok
        status = "PASS" if ok else "FAIL"
        print(f"[{status}] {report['name'].ljust(width)} "
              f"mode={report['mode']:<9} "
              f"stale_healthy={report['stale_as_healthy']} "
              f"missed={report['missed_faults']} "
              f"wrong_ep={report['wrong_episode_ratio']:.4f} "
              f"detect={report['max_fault_detection_seconds']:.2f}s "
              f"stale_detect={report['max_stale_detection_seconds']:.2f}s "
              f"converge={report['max_failover_convergence_seconds']:.2f}s "
              f"peaks=e{report['peak_entities']}/l{report['peak_lanes']}"
              f"/{report['peak_rss_kb']}kb")
        for failure in failures:
            print(f"        violation: {failure}")

    if args.json_path:
        with open(args.json_path, "w", encoding="utf-8") as handle:
            json.dump(reports, handle, indent=2)
    print("OVERALL:", "PASS" if all_pass else "FAIL")
    return 0 if all_pass else 1


if __name__ == "__main__":
    raise SystemExit(main())
