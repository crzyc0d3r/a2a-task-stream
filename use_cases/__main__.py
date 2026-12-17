"""CLI entrypoint for running all practical A2A task stream use cases offline."""
from __future__ import annotations

import argparse
import json
import sys

from . import USE_CASES_BY_SLUG, run_all


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m use_cases",
        description="Run practical offline A2A 1.0.1 task stream use cases.",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        dest="as_json",
        help="Emit structured JSON output.",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=42,
        help="Deterministic random seed (default: 42).",
    )
    parser.add_argument(
        "--case",
        action="append",
        choices=sorted(USE_CASES_BY_SLUG),
        help="Run one or more specific use cases by slug (default: all).",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    slugs = list(dict.fromkeys(args.case)) if args.case else None
    payload = run_all(seed=args.seed, slugs=slugs)
    if args.as_json:
        print(json.dumps(payload, indent=2, sort_keys=True))
        return 0

    for entry in payload["use_cases"]:
        print(f"=== {entry['title']} ({entry['slug']}) ===")
        print(f"Summary: {entry['summary']}")
        for key, value in entry["metrics"].items():
            print(f"  {key}: {value}")
        print()
    return 0


if __name__ == "__main__":
    sys.exit(main())
