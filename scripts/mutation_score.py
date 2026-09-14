"""Summarize a mutmut run and enforce a minimum mutation score.

``mutmut results`` lists only the mutants that were *not* killed, which makes a
healthy run look like a total failure. This reads the machine-readable stats
instead and reports the score, failing when it drops below the floor.

Usage::

    uv run mutmut export-cicd-stats
    uv run python scripts/mutation_score.py --min-score 95
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

STATS_PATH = Path("mutants") / "mutmut-cicd-stats.json"


def score(stats: dict[str, int]) -> tuple[float, int, int]:
    """Return ``(percentage, killed, survived)`` for a mutmut stats mapping.

    Timeouts count as kills: the mutant failed to terminate, so it did not
    slip past the suite unnoticed.
    """
    killed = stats.get("killed", 0) + stats.get("timeout", 0)
    survived = stats.get("survived", 0)
    considered = killed + survived
    if not considered:
        return 0.0, killed, survived
    return 100.0 * killed / considered, killed, survived


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--min-score",
        type=float,
        default=100.0,
        help="Minimum acceptable mutation score, as a percentage.",
    )
    parser.add_argument(
        "--stats",
        type=Path,
        default=STATS_PATH,
        help="Path to the JSON written by `mutmut export-cicd-stats`.",
    )
    args = parser.parse_args(argv)

    if not args.stats.is_file():
        print(
            f"No mutation stats at {args.stats}. "
            "Run `make mutation` then `uv run mutmut export-cicd-stats`.",
            file=sys.stderr,
        )
        return 2

    stats = json.loads(args.stats.read_text("utf-8"))
    percentage, killed, survived = score(stats)

    print(
        f"Mutation score: {percentage:.1f}% "
        f"({killed} killed, {survived} survived, {stats.get('total', 0)} total)"
    )

    if survived:
        print(
            "Survivors must be killed or justified in docs/testing.md. "
            "Inspect them with `uv run mutmut results` and `uv run mutmut show <id>`.",
            file=sys.stderr,
        )

    if percentage < args.min_score:
        print(
            f"Mutation score {percentage:.1f}% is below the {args.min_score:.1f}% floor.",
            file=sys.stderr,
        )
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
