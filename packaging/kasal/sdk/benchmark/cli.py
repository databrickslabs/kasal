"""``python -m kasal.sdk.benchmark``: record a benchmark result, or gate one.

::

    python -m kasal.sdk.benchmark record out --model example_sales \\
        --results benchmarks/results
    python -m kasal.sdk.benchmark compare <new run folder> <previous run folder>
    python -m kasal.sdk.benchmark compare-reference out/benchmark \\
        --deploy-dir out/benchmark_deploy --spec reference_sql.yml \\
        --warehouse-id ID --profile DEFAULT --out comparison.json

``record`` reads what ``kasal run`` wrote under ``out`` and writes
``<results>/<date>_<commit>/<model>.json`` and ``summary.md``. ``compare``
exits 1 when the new result is worse than the previous one.
``compare-reference`` runs a model's reference SQL on its deployed views and
writes the comparison that ``record --reconciliation`` reads.
``compare-powerbi`` does the same against the model ``publish-powerbi`` published:
the Power BI side of each cell is the model's own measure (``executeQueries``).
``publish-powerbi`` and ``drop-powerbi`` create and delete a benchmark semantic
model (names prefixed ``kasal_benchmark_``) with the service principal in
``KASAL_SECRET_TENANT_ID``, ``KASAL_SECRET_CLIENT_ID`` and ``KASAL_SECRET_CLIENT_SECRET``.
``publish-powerbi`` can also create its workspace (``--create-workspace``, named
``kasal_benchmark...``, on ``--capacity-name``); a workspace that exists is never
changed. ``publish-report`` publishes a PBIR report folder bound to the model that
``publish-powerbi --out`` wrote.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Any, Sequence

from kasal.sdk.benchmark.gate import DEFAULT_MARGIN_POINTS, compare_runs
from kasal.sdk.benchmark.powerbi_api import ApiError, PowerBiApi
from kasal.sdk.benchmark.powerbi_compare import load_powerbi_spec, powerbi_answer
from kasal.sdk.benchmark.powerbi_publish import PublishError, drop_model, publish_model
from kasal.sdk.benchmark.powerbi_report import publish_report, read_published
from kasal.sdk.benchmark.powerbi_workspace import resolve_workspace
from kasal.sdk.benchmark.record import DEFAULT_BAR_PCT, RecordError
from kasal.sdk.benchmark.recording import (
    current_commit,
    load_answer,
    load_inventory,
    record_from_folders,
    run_folder,
    write_run_record,
)
from kasal.sdk.benchmark.reference import SqlError, load_reference
from kasal.sdk.benchmark.reference_compare import reference_answer
from kasal.sdk.benchmark.report import count_line, load_run
from kasal.sdk.benchmark.sources import (
    SourceError,
    is_deploy_answer,
    is_generator_answer,
    read_run_folder,
)
from kasal.sdk.benchmark.warehouse import WarehouseSql

__all__ = ["main"]

EXIT_OK = 0
EXIT_REGRESSION = 1
EXIT_USAGE = 2
EXIT_FAILED = 1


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
    comparison = record.add_mutually_exclusive_group()
    comparison.add_argument("--reconcile-run", help="run that compared with Power BI")
    comparison.add_argument(
        "--reconciliation",
        type=Path,
        metavar="FILE",
        help="a comparison answer file: from compare-reference, or a reconciliation",
    )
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

    reference = commands.add_parser(
        "compare-reference",
        help="compare the deployed views with the model's reference SQL",
    )
    reference.add_argument(
        "generate_dir",
        type=Path,
        help="output folder of the run that generated the views",
    )
    reference.add_argument(
        "--deploy-dir",
        type=Path,
        required=True,
        help="output folder of the run that deployed them (mode deploy)",
    )
    reference.add_argument(
        "--spec", type=Path, required=True, help="the model's reference_sql.yml"
    )
    reference.add_argument(
        "--warehouse-id", required=True, help="the SQL warehouse of the views"
    )
    reference.add_argument(
        "--profile",
        help="Databricks CLI profile to sign in with (default: the SDK's sign-in)",
    )
    reference.add_argument(
        "--out", type=Path, required=True, help="where the comparison is written"
    )

    powerbi = commands.add_parser(
        "compare-powerbi",
        help="compare the deployed views with the model published by publish-powerbi",
    )
    powerbi.add_argument(
        "generate_dir",
        type=Path,
        help="output folder of the run that generated the views",
    )
    powerbi.add_argument(
        "--deploy-dir",
        type=Path,
        required=True,
        help="output folder of the run that deployed them (mode deploy)",
    )
    powerbi.add_argument(
        "--spec", type=Path, required=True, help="the model's powerbi_reference.yml"
    )
    powerbi.add_argument(
        "--published",
        type=Path,
        required=True,
        help="the file publish-powerbi --out wrote: names the workspace and the model",
    )
    powerbi.add_argument(
        "--warehouse-id", required=True, help="the SQL warehouse of the views"
    )
    powerbi.add_argument(
        "--profile",
        help="Databricks CLI profile to sign in with (default: the SDK's sign-in)",
    )
    powerbi.add_argument(
        "--out", type=Path, required=True, help="where the comparison is written"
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

    publish = commands.add_parser(
        "publish-powerbi",
        help="publish a benchmark model's definition and rows as a Power BI semantic model",
    )
    publish.add_argument("model_dir", type=Path, help="the model's folder (JSON files)")
    publish.add_argument(
        "--name", required=True, help="display name, starts with kasal_benchmark_"
    )
    publish.add_argument("--workspace-id", help="the Power BI workspace, by id")
    publish.add_argument(
        "--workspace-name",
        help="the Power BI workspace, by display name (instead of --workspace-id)",
    )
    publish.add_argument(
        "--create-workspace",
        action="store_true",
        help="create the --workspace-name workspace when it is not there "
        "(off by default; the name must start with kasal_benchmark)",
    )
    publish.add_argument(
        "--capacity-name",
        help="the capacity display name a created workspace is assigned to "
        "(with --create-workspace)",
    )
    publish.add_argument(
        "--source-schema", required=True, help="catalog.schema of the source tables"
    )
    publish.add_argument(
        "--table-prefix", default="src_", help="prefix of the source table names"
    )
    publish.add_argument(
        "--warehouse-id", required=True, help="the SQL warehouse that reads the rows"
    )
    publish.add_argument(
        "--profile", help="Databricks CLI profile (default: the SDK's)"
    )
    publish.add_argument(
        "--out", type=Path, required=True, help="where the published ids are written"
    )

    report = commands.add_parser(
        "publish-report",
        help="publish a PBIR report folder bound to a model published by publish-powerbi",
    )
    report.add_argument(
        "report_dir", type=Path, help="the report folder (definition.pbir)"
    )
    report.add_argument(
        "--name", required=True, help="display name, starts with kasal_benchmark_"
    )
    report.add_argument(
        "--published",
        type=Path,
        required=True,
        help="the file publish-powerbi --out wrote: names the workspace and the model",
    )
    report.add_argument(
        "--out",
        type=Path,
        required=True,
        help="where the published report id is written",
    )

    drop = commands.add_parser(
        "drop-powerbi", help="delete a benchmark model published by publish-powerbi"
    )
    drop.add_argument(
        "--name", required=True, help="display name, starts with kasal_benchmark_"
    )
    drop.add_argument("--workspace-id", required=True, help="the Power BI workspace")
    return parser


def _powerbi_api() -> PowerBiApi:
    """The service principal, from KASAL_SECRET_TENANT_ID, _CLIENT_ID and _CLIENT_SECRET."""
    names = ("TENANT_ID", "CLIENT_ID", "CLIENT_SECRET")
    missing = [n for n in names if not os.environ.get(f"KASAL_SECRET_{n}")]
    if missing:
        raise ValueError(
            "set "
            + ", ".join(f"KASAL_SECRET_{n}" for n in missing)
            + " in the environment"
        )
    return PowerBiApi(
        tenant_id=os.environ["KASAL_SECRET_TENANT_ID"],
        client_id=os.environ["KASAL_SECRET_CLIENT_ID"],
        client_secret=os.environ["KASAL_SECRET_CLIENT_SECRET"],
    )


def _workspace_of(args: argparse.Namespace, api: PowerBiApi) -> str:
    """The workspace id: given, or found (and created only with --create-workspace)."""
    if bool(args.workspace_id) == bool(args.workspace_name):
        raise ValueError("give exactly one of --workspace-id and --workspace-name")
    if args.create_workspace and not args.workspace_name:
        raise ValueError("--create-workspace needs --workspace-name")
    if args.capacity_name and not args.create_workspace:
        raise ValueError("--capacity-name is used only with --create-workspace")
    if args.workspace_id:
        return str(args.workspace_id)
    workspace_id, _ = resolve_workspace(
        api,
        name=args.workspace_name,
        create=args.create_workspace,
        capacity_name=args.capacity_name,
    )
    return workspace_id


def _publish_powerbi(args: argparse.Namespace) -> int:
    api = _powerbi_api()
    published = publish_model(
        args.model_dir,
        api=api,
        executor=WarehouseSql(warehouse_id=args.warehouse_id, profile=args.profile),
        workspace_id=_workspace_of(args, api),
        model_name=args.name,
        source_schema=args.source_schema,
        table_prefix=args.table_prefix,
    )
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(
        json.dumps(published.as_json(), indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    print(f"published {published.name}: refresh {published.refresh_status}")
    for table, count in published.rows_per_table.items():
        print(f"  {table}: {count} rows")
    print(f"  {args.out}")
    return EXIT_OK


def _drop_powerbi(args: argparse.Namespace) -> int:
    dropped = drop_model(
        _powerbi_api(), workspace_id=args.workspace_id, model_name=args.name
    )
    print(f"{args.name}: {'deleted' if dropped else 'not in the workspace'}")
    return EXIT_OK


def _publish_report(args: argparse.Namespace) -> int:
    workspace_id, dataset_id = read_published(args.published)
    report_id = publish_report(
        _powerbi_api(),
        workspace_id=workspace_id,
        name=args.name,
        report_dir=args.report_dir,
        dataset_id=dataset_id,
    )
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(
        json.dumps(
            {
                "name": args.name,
                "workspace_id": workspace_id,
                "dataset_id": dataset_id,
                "report_id": report_id,
            },
            indent=2,
            sort_keys=True,
        )
        + "\n",
        encoding="utf-8",
    )
    print(f"published report {args.name}")
    print(f"  {args.out}")
    return EXIT_OK


def _record(args: argparse.Namespace) -> int:
    def folder(run: str | None) -> Path | None:
        return run_folder(args.out_dir, run, args.model) if run else None

    record = record_from_folders(
        model=args.model,
        generate=run_folder(args.out_dir, args.generate_run, args.model),
        deploy=folder(args.deploy_run),
        check=folder(args.check_run),
        reconcile=folder(args.reconcile_run),
        reconciliation=(
            load_answer(args.reconciliation) if args.reconciliation else None
        ),
        inventory=load_inventory(args.inventory),
        date=args.date,
        kasal_commit=args.commit or current_commit(),
        llm_endpoint=args.llm_endpoint,
        bar_pct=args.bar,
    )
    path, summary = write_run_record(args.results, record)
    print(f"{record.model}: {record.label}")
    print(f"  {count_line(record)}")
    print(f"  {path}")
    print(f"  {summary}")
    return EXIT_OK


def _print_reference(
    answer: dict[str, Any], path: Path, reference: str = "reference"
) -> None:
    for table, body in answer["views"].items():
        for measure, entry in body["measures"].items():
            if "error" in entry:
                print(f"{table}.{measure}: not compared: {entry['error']}")
            elif "not_compared" in entry:
                print(f"{table}.{measure}: not compared: {entry['not_compared']}")
            else:
                print(
                    f"{table}.{measure}: {entry['cells_aligned']} of "
                    f"{entry['cells_total']} compared cells agree with {_the(reference)} "
                    f"({entry['pct_aligned']:.1f} %), "
                    f"{entry['empty_on_both']} empty on both sides"
                )
    for skipped in answer.get("not_checked", []):
        print(f"{skipped['measure']}: not checked: {skipped['reason']}")
    overall = answer["overall"]
    print(
        f"{reference}: {overall['cells_aligned']} of {overall['cells_total']} compared "
        f"cells agree, {overall['empty_on_both']} empty on both sides"
    )
    print(f"  {path}")


def _compare_reference(args: argparse.Namespace) -> int:
    spec = load_reference(args.spec)
    generator = read_run_folder(args.generate_dir).required(
        is_generator_answer, "metric view generator answer"
    )
    deploy = read_run_folder(args.deploy_dir).required(
        is_deploy_answer, "deployer answer (mode deploy)"
    )
    answer = reference_answer(
        generator=generator,
        deploy=deploy,
        spec=spec,
        executor=WarehouseSql(warehouse_id=args.warehouse_id, profile=args.profile),
    )
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(
        json.dumps(answer, indent=2, sort_keys=True, default=str) + "\n",
        encoding="utf-8",
    )
    _print_reference(answer, args.out)
    return EXIT_OK


def _the(reference: str) -> str:
    return "the reference" if reference == "reference" else reference


def _compare_powerbi(args: argparse.Namespace) -> int:
    spec = load_powerbi_spec(args.spec)
    workspace_id, dataset_id = read_published(args.published)
    generator = read_run_folder(args.generate_dir).required(
        is_generator_answer, "metric view generator answer"
    )
    deploy = read_run_folder(args.deploy_dir).required(
        is_deploy_answer, "deployer answer (mode deploy)"
    )
    answer = powerbi_answer(
        generator=generator,
        deploy=deploy,
        spec=spec,
        executor=WarehouseSql(warehouse_id=args.warehouse_id, profile=args.profile),
        api=_powerbi_api(),
        workspace_id=workspace_id,
        dataset_id=dataset_id,
    )
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(
        json.dumps(answer, indent=2, sort_keys=True, default=str) + "\n",
        encoding="utf-8",
    )
    _print_reference(answer, args.out, "Power BI")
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
        if args.command == "record":
            return _record(args)
        if args.command == "compare-reference":
            return _compare_reference(args)
        if args.command == "compare-powerbi":
            return _compare_powerbi(args)
        if args.command == "publish-powerbi":
            return _publish_powerbi(args)
        if args.command == "drop-powerbi":
            return _drop_powerbi(args)
        if args.command == "publish-report":
            return _publish_report(args)
        return _compare(args)
    except (SourceError, RecordError, ValueError) as error:
        print(f"error: {error}", file=sys.stderr)
        return EXIT_USAGE
    except SqlError as error:
        print(f"error: {error}", file=sys.stderr)
        return EXIT_FAILED
    except (PublishError, ApiError) as error:
        print(f"error: {error}", file=sys.stderr)
        return EXIT_FAILED
