"""retry-storm command line interface."""
from __future__ import annotations

import argparse
import json
import sys

from . import __version__
from .core import ConfigError, SEVERITIES, normalize_config, run_scenario, scan_code
from .render import render_html, render_markdown, render_scan_table, render_table

GOOD_PRESET = {
    "name": "checkout chain, retries owned by one layer",
    "seed": 42,
    "traffic": {"requests_per_second": 100, "duration_seconds": 35,
                "fault_start_seconds": 10, "fault_duration_seconds": 5,
                "fault_capacity_factor": 0.05, "fault_error_rate": 0.5},
    "dependency": {"name": "ledger-db", "capacity_rps": 200,
                   "base_latency_ms": 50, "queue_limit": 400},
    "layers": [
        {"name": "mobile-app", "attempts": 1, "timeout_ms": 6000, "deadline_ms": 8000},
        {"name": "api-gateway", "attempts": 1, "timeout_ms": 5500, "deadline_ms": 7000},
        {"name": "checkout-service", "attempts": 1, "timeout_ms": 5000, "deadline_ms": 6000},
        {"name": "ledger-client", "attempts": 3, "backoff": "exponential",
         "base_delay_ms": 100, "max_delay_ms": 2000, "jitter": "full",
         "timeout_ms": 1000, "deadline_ms": 4000, "idempotent": True,
         "idempotency_key": True, "retry_budget_percent": 10,
         "circuit_breaker": {"failure_threshold": 20, "open_seconds": 5, "half_open_probes": 1}},
    ],
}

BAD_PRESET = {
    "name": "checkout chain, every layer retries",
    "seed": 42,
    "traffic": {"requests_per_second": 100, "duration_seconds": 35,
                "fault_start_seconds": 10, "fault_duration_seconds": 5,
                "fault_capacity_factor": 0.05, "fault_error_rate": 0.5},
    "dependency": {"name": "ledger-db", "capacity_rps": 150,
                   "base_latency_ms": 50, "queue_limit": None},
    "layers": [
        {"name": "mobile-app", "attempts": 3, "backoff": "fixed", "base_delay_ms": 100,
         "jitter": "none", "timeout_ms": 1000},
        {"name": "api-gateway", "attempts": 3, "backoff": "exponential", "base_delay_ms": 100,
         "jitter": "none", "timeout_ms": 800},
        {"name": "checkout-service", "attempts": 3, "backoff": "exponential", "base_delay_ms": 100,
         "jitter": "none", "timeout_ms": 800, "idempotent": False},
        {"name": "ledger-client", "attempts": 3, "backoff": "exponential", "base_delay_ms": 100,
         "jitter": "none", "timeout_ms": 500},
    ],
}


def _exit_code(findings, score, fail_on, min_score):
    if min_score is not None and score < min_score:
        return 1
    threshold = SEVERITIES.index(fail_on)
    if any(SEVERITIES.index(f["severity"]) >= threshold for f in findings):
        return 1
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(
        prog="retry-storm",
        description="Simulate a retry storm through your whole call chain before production does. "
                    "Deterministic, offline, zero dependencies.")
    parser.add_argument("--version", action="version", version=f"retry-storm-lab {__version__}")
    sub = parser.add_subparsers(dest="command")

    sim = sub.add_parser("simulate", help="simulate a scenario JSON file")
    sim.add_argument("config", help="scenario JSON (see examples/)")
    sim.add_argument("--seed", type=int, default=None)
    sim.add_argument("--format", choices=["table", "json", "markdown", "html"], default="table")
    sim.add_argument("--no-what-if", action="store_true", help="skip what-if fix simulations")
    sim.add_argument("--sweep", action="store_true", help="also sweep traffic 0.5x-2x to find collapse point")
    sim.add_argument("--fail-on", choices=SEVERITIES, default="high")
    sim.add_argument("--min-score", type=int, default=None)

    scan = sub.add_parser("scan", help="scan source code for risky retry shapes")
    scan.add_argument("path", nargs="?", default=".")
    scan.add_argument("--format", choices=["table", "json"], default="table")
    scan.add_argument("--fail-on", choices=SEVERITIES, default="high")

    preset = sub.add_parser("preset", help="print a good/bad example scenario")
    preset.add_argument("which", choices=["good", "bad"])

    sub.add_parser("init", help="print a starter scenario to edit")

    args = parser.parse_args(argv)
    if not args.command:
        parser.print_help()
        return 2

    try:
        if args.command == "preset":
            print(json.dumps(GOOD_PRESET if args.which == "good" else BAD_PRESET, indent=2))
            return 0
        if args.command == "init":
            print(json.dumps(GOOD_PRESET, indent=2))
            return 0
        if args.command == "scan":
            result = scan_code(args.path)
            if args.format == "json":
                print(json.dumps(result, indent=2))
            else:
                print(render_scan_table(result), end="")
            return _exit_code(result["findings"], 100, args.fail_on, None)
        # simulate
        with open(args.config, encoding="utf-8") as fh:
            raw = json.load(fh)
        cfg = normalize_config(raw)
        result = run_scenario(cfg, seed=args.seed,
                              include_what_if=not args.no_what_if,
                              include_sweep=args.sweep)
        if args.format == "json":
            print(json.dumps(result, indent=2))
        elif args.format == "markdown":
            print(render_markdown(result), end="")
        elif args.format == "html":
            print(render_html(result), end="")
        else:
            print(render_table(result), end="")
        return _exit_code(result["findings"], result["score"], args.fail_on, args.min_score)
    except FileNotFoundError as exc:
        print(f"error: {exc.filename} not found", file=sys.stderr)
        return 2
    except (json.JSONDecodeError, ConfigError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
