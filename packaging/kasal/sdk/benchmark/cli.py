"""``python -m kasal.sdk.benchmark``: record a benchmark result, or gate one.

::

    python -m kasal.sdk.benchmark record out --model example_sales \\
        --results benchmarks/results
    python -m kasal.sdk.benchmark compare <new run folder> <previous run folder>

``record`` reads what ``kasal run`` wrote under ``out`` and writes
``<results>/<date>_<commit>/<model>.json`` and ``summary.md``. ``compare``
exits 1 when the new result is worse than the previous one.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path
from typing import Sequence

from kasal.sdk.benchmark.gate import DEFAULT_MARGIN_POINTS, compare_runs
from kasal.sdk.benchmark.record import DEFAULT_BAR_PCT, RecordError
from kasal.sdk.benchmark.recording import (
    current_commit,
    load_inventory,
    record_from_folders,
    run_folder,
    write_run_record,
)
from kasal.sdk.benchmark.report import load_run
from kasal.sdk.benchmark.sources import SourceError

__all__ = ["main"]

EXIT_OK = 0
EXIT_REGRESSION = 1
EXIT_USAGE = 2


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m kasal.sdk.benchmark",
        description="Record the result of a benchmark run, or compare two results.",
    )
    commands = parser.add_subparsers(dest="command", required=True)

    record = commands.add_parser(
        "record",
        help="write <results>/<date>_<commit>/<model>.json from a run's output",
    )
    record.add_argument("out_dir", type=Path, help="the output_dir of `kasal run`")
    record.add_argument("--model", required=True, help="the benchmark model's name")
    record.add_argument(
        "--results", type=Path, required=True, help="the results folder"
    )
    record.add_argument(
        "--generate-run", default="generate", help="run that generated the views"
    )
    record.add_argument("--deploy-run", help="run that deployed them")
    record.add_argument(
        "--check-run", help="run that called the deployer in mode check"
    )
    record.add_argument("--reconcile-run", help="run that compared with Power BI")
    record.add_argument("--inventory", type=Path, help="the model's inventory.json")
    record.add_argument(
        "--date", help="day of the run, YYYY-MM-DD (default: today, UTC)"
    )
    record.add_argument("--commit", help="Kasal commit (default: `git rev-parse` here)")
    record.add_argument(
        "--llm-endpoint", help="endpoint that translated DAX, when one was used"
    )
    record.add_argument(
        "--bar", type=float, default=DEFAULT_BAR_PCT, help="the bar in percent"
    )

    compare = commands.add_parser(
        "compare", help="fail when the new results are worse than the previous ones"
    )
    compare.add_argument("new", type=Path, help="run folder with the new results")
    compare.add_argument(
        "previous", type=Path, help="run folder with the previous results"
    )
    compare.add_argument(
        "--margin",
        type=float,
        default=DEFAULT_MARGIN_POINTS,
        help="points the share at the bar may fall",
    )
    return parser


def _record(args: argparse.Namespace) -> int:
    def folder(run: str | None) -> Path | None:
        return run_folder(args.out_dir, run, args.model) if run else None

    record = record_from_folders(
        model=args.model,
        generate=run_folder(args.out_dir, args.generate_run, args.model),
        deploy=folder(args.deploy_run),
        check=folder(args.check_run),
        reconcile=folder(args.reconcile_run),
        inventory=load_inventory(args.inventory),
        date=args.date,
        kasal_commit=args.commit or current_commit(),
        llm_endpoint=args.llm_endpoint,
        bar_pct=args.bar,
    )
    path, summary = write_run_record(args.results, record)
    print(f"{record.model}: {record.label}")
    print(
        f"  {record.measures_in_scope} measures in scope, {record.translated} "
        f"translated, {record.untranslated} untranslated"
    )
    print(f"  {path}")
    print(f"  {summary}")
    return EXIT_OK


def _compare(args: argparse.Namespace) -> int:
    result = compare_runs(
        load_run(args.new), load_run(args.previous), margin_points=args.margin
    )
    for note in result.notes:
        print(f"note: {note}")
    if result.passed:
        print("benchmark gate: passed")
        return EXIT_OK
    for regression in result.regressions:
        print(f"REGRESSION [{regression.rule}] {regression.message}", file=sys.stderr)
    print(
        f"benchmark gate: FAILED ({len(result.regressions)} regressions)",
        file=sys.stderr,
    )
    return EXIT_REGRESSION


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        return _record(args) if args.command == "record" else _compare(args)
    except (SourceError, RecordError, ValueError) as error:
        print(f"error: {error}", file=sys.stderr)
        return EXIT_USAGE
