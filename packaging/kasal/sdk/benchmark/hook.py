"""``kasal run … --results DIR --compare-to DIR --margin N``: record a benchmark
run when its runs have returned, and gate the result.

The command line calls three things here:

- ``add_arguments`` puts the three flags on ``kasal run``;
- ``prepare`` checks them against the settings BEFORE anything starts, so that a
  flag that cannot work is a configuration error and not a run that was paid
  for and then not recorded;
- ``finish`` builds one record per model from ``<output_dir>/benchmark/`` (per
  model: ``<output_dir>/benchmark/<model>/``), writes them, prints where, and
  runs the gate.

A benchmark run is a run named ``benchmark``: the metric view generator, with
or without its comparison against Power BI. A run named ``benchmark_check``
(the deployer in mode ``check``) is read as well when it was among the runs.
"""

from __future__ import annotations

import argparse
import dataclasses
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Mapping, Sequence

from kasal.sdk.benchmark.gate import DEFAULT_MARGIN_POINTS, GateResult, compare_runs
from kasal.sdk.benchmark.record import BenchmarkRecord, RecordError
from kasal.sdk.benchmark.recording import (
    current_commit,
    load_inventory,
    record_runs,
    run_folder,
    today,
)
from kasal.sdk.benchmark.report import SUMMARY_FILE, load_run
from kasal.sdk.benchmark.sources import (
    SourceError,
    is_reconciliation_answer,
    read_run_folder,
)
from kasal.sdk.settings import Settings, SettingsError

__all__ = [
    "BENCHMARK_RUN",
    "CHECK_RUN",
    "INVENTORY_VARIABLE",
    "MODEL_VARIABLE",
    "Request",
    "add_arguments",
    "finish",
    "prepare",
    "translation_endpoint",
]

#: The run that generates the metric views of a benchmark model.
BENCHMARK_RUN = "benchmark"
#: The run that checks the deployed views (the deployer in mode ``check``).
CHECK_RUN = "benchmark_check"
#: Without a model list: the variable that names the benchmark model.
MODEL_VARIABLE = "benchmark_model"
#: The variable that names the model's ``inventory.json`` (the class of each
#: measure), relative to the settings file. Optional.
INVENTORY_VARIABLE = "benchmark_inventory"
#: Where the results go when only ``--compare-to`` is given, under ``output_dir``.
DEFAULT_RESULTS = "benchmark_results"

_GENERATOR = "UC Metric View Generator"
_FLAGS = "--results, --compare-to and --margin"

Say = Callable[[str], None]


@dataclass(frozen=True)
class Request:
    """What the command line asked for, checked.

    Attributes:
        results_dir: Where the result folder is written.
        previous: The results to gate against, read; ``None`` for no gate.
        compare_to: The folder ``previous`` was read from.
        margin_points: How far the share at the bar may fall, in points.
        models: The benchmark models, in order.
        inventories: ``{model: its inventory.json}``, for those that name one.
    """

    results_dir: Path
    previous: Mapping[str, BenchmarkRecord] | None
    compare_to: Path | None
    margin_points: float
    models: tuple[str, ...]
    inventories: Mapping[str, Mapping[str, Any]]


def add_arguments(parser: argparse.ArgumentParser) -> None:
    """The benchmark flags of ``kasal run``."""
    group = parser.add_argument_group(
        "benchmark",
        f"Only with a run named '{BENCHMARK_RUN}' among the runs: record what it "
        "translated, per model, and compare the result with an earlier one. "
        "See the Power BI migration benchmark in the documentation.",
    )
    group.add_argument(
        "--results",
        default="",
        metavar="DIR",
        help=(
            "Write the benchmark result of this command to DIR/<date>_<commit>/: "
            "one <model>.json per model and summary.md. Relative to the current "
            f"folder. With --compare-to alone: <output_dir>/{DEFAULT_RESULTS}"
        ),
    )
    group.add_argument(
        "--compare-to",
        default="",
        metavar="DIR",
        help=(
            "A result folder (DIR/<date>_<commit>/ of an earlier command) to "
            "gate against: each regression is printed and the command exits 1 "
            "when a model translates fewer measures, loses one, or agrees less "
            "with Power BI"
        ),
    )
    group.add_argument(
        "--margin",
        type=float,
        default=None,
        metavar="N",
        help=(
            "With --compare-to: points the share of measures at the 90 %% bar "
            f"may fall before the gate fails (default {DEFAULT_MARGIN_POINTS:g})"
        ),
    )


def _variables(settings: Settings, model: str) -> Mapping[str, Any]:
    """The variables as one model's runs see them (``models.model_settings``)."""
    for spec in settings.models:
        if spec.name == model:
            return {**settings.variables, **spec.variables, **settings.overrides}
    return settings.variables


def _models(settings: Settings) -> tuple[str, ...]:
    if settings.models:
        return tuple(model.name for model in settings.models)
    name = settings.variables.get(MODEL_VARIABLE)
    if not isinstance(name, str) or not name.strip():
        raise SettingsError(
            f"{settings.path}: a benchmark result is recorded per model — name "
            f"the model (--var {MODEL_VARIABLE}=NAME, or `{MODEL_VARIABLE}` "
            "under variables), or use a model list"
        )
    return (name.strip(),)


def _inventories(
    settings: Settings, models: Sequence[str]
) -> dict[str, Mapping[str, Any]]:
    found: dict[str, Mapping[str, Any]] = {}
    for model in models:
        named = _variables(settings, model).get(INVENTORY_VARIABLE)
        if not isinstance(named, str) or not named.strip():
            continue
        path = Path(named.strip()).expanduser()
        if not path.is_absolute():
            path = settings.path.parent / path
        try:
            inventory = load_inventory(path)
        except SourceError as error:
            raise SettingsError(f"{INVENTORY_VARIABLE}: {error}") from None
        if inventory is not None:
            found[model] = inventory
    return found


def prepare(
    args: argparse.Namespace, names: Sequence[str], settings: Settings
) -> Request | None:
    """The benchmark part of a ``kasal run`` command; ``None`` when it has none.

    Raises:
        SettingsError: a benchmark flag without a run named ``benchmark``,
            ``--margin`` without ``--compare-to``, a ``--compare-to`` folder
            that holds no readable result, or no model to record.
    """
    asked = [
        flag
        for flag, given in (
            ("--results", bool(args.results)),
            ("--compare-to", bool(args.compare_to)),
            ("--margin", args.margin is not None),
        )
        if given
    ]
    if not asked:
        return None
    if BENCHMARK_RUN not in names:
        raise SettingsError(
            f"{', '.join(asked)}: {_FLAGS} record and gate a benchmark run, and "
            f"no run named '{BENCHMARK_RUN}' is among the runs "
            f"({', '.join(names)}) — add it (kasal run … {BENCHMARK_RUN} "
            "--results DIR), or leave the flags out"
        )
    if args.margin is not None and not args.compare_to:
        raise SettingsError("--margin is the margin of the gate: it needs --compare-to")
    if args.margin is not None and args.margin < 0:
        raise SettingsError("--margin must be 0 or more")
    compare_to = (
        Path(args.compare_to).expanduser().resolve() if args.compare_to else None
    )
    previous = None
    if compare_to is not None:
        try:
            previous = load_run(compare_to)
        except RecordError as error:
            raise SettingsError(f"--compare-to: {error}") from None
    models = _models(settings)
    return Request(
        results_dir=(
            Path(args.results).expanduser().resolve()
            if args.results
            else settings.output_dir / DEFAULT_RESULTS
        ),
        previous=previous,
        compare_to=compare_to,
        margin_points=(
            DEFAULT_MARGIN_POINTS if args.margin is None else float(args.margin)
        ),
        models=models,
        inventories=_inventories(settings, models),
    )


def _generator_settings(settings: Settings, model: str) -> dict[str, Any]:
    """What the benchmark run sets on the generator: the crew file's settings
    with the settings file's over them, ``${var:…}`` filled in."""
    from kasal.sdk.definitions import DefinitionError, load_definition
    from kasal.sdk.secrets import ResolutionError, Resolver

    spec = settings.runs[BENCHMARK_RUN]
    merged: dict[str, Any] = {}
    try:
        raw = load_definition(spec.definition).raw
    except (DefinitionError, OSError):
        raw = {}
    for node in raw.get("nodes") or []:
        data = node.get("data") if isinstance(node, dict) else None
        configs = data.get("tool_configs") if isinstance(data, dict) else None
        config = configs.get(_GENERATOR) if isinstance(configs, dict) else None
        if isinstance(config, dict):
            merged.update(config)
    merged.update(spec.tool_configs.get(_GENERATOR) or {})
    resolver = Resolver(
        dataclasses.replace(settings, variables=dict(_variables(settings, model)))
    )
    wanted: dict[str, Any] = {}
    for option in ("use_llm_fallback", "llm_model"):
        try:
            wanted[option] = resolver.resolve(merged.get(option))
        except ResolutionError:
            wanted[option] = None
    return wanted


def translation_endpoint(settings: Settings, model: str = "") -> str | None:
    """The model endpoint the benchmark run's generator translates DAX with.

    ``None`` when its LLM fallback is off (the generator's default): the rules
    alone translated. With the fallback on it is the run's ``llm_model``, else
    the generator's default model. Read from the settings, not measured: a run
    whose rules translate every measure asks the endpoint nothing.
    """
    from kasal.sdk.tool_options import GENERATOR_DEFAULT_LLM_MODEL

    wanted = _generator_settings(settings, model)
    on = wanted.get("use_llm_fallback")
    if on is not True and str(on).strip().lower() != "true":
        return None
    named = wanted.get("llm_model")
    if isinstance(named, str) and named.strip():
        return named.strip()
    return GENERATOR_DEFAULT_LLM_MODEL


def _commit() -> str | None:
    """The commit of a source checkout, else the installed version."""
    import kasal

    package = Path(kasal.__file__).resolve().parent
    if (package.parents[1] / "src" / "backend").is_dir():
        return current_commit(package)
    version = getattr(kasal, "__version__", "")
    return f"v{version}" if version else None


def _succeeded(outcomes: Sequence[Any], run: str, model: str) -> bool:
    return any(
        outcome.name == run and outcome.ok and (outcome.model or "") == model
        for outcome in outcomes
    )


def _compared(folder: Path) -> bool:
    """Whether the run in ``folder`` holds a comparison with Power BI."""
    try:
        return read_run_folder(folder).answer(is_reconciliation_answer) is not None
    except SourceError:
        return False


def finish(
    request: Request,
    settings: Settings,
    names: Sequence[str],
    outcomes: Sequence[Any],
    *,
    say: Say,
    warn: Say,
) -> bool:
    """Record the benchmark models whose run succeeded, and gate the result.

    ``say`` receives what was written, ``warn`` what went wrong. Returns false
    when the gate failed, or when a model whose benchmark run succeeded could
    not be recorded; a model whose run did not succeed is named and skipped
    (the command already fails for it).
    """
    by_model = bool(settings.models)
    day, commit = today(), _commit()
    records: dict[str, BenchmarkRecord] = {}
    folder: Path | None = None
    failed = False
    for model in request.models:
        key = model if by_model else ""
        if not _succeeded(outcomes, BENCHMARK_RUN, key):
            warn(f"benchmark: {model} is not recorded: its run did not succeed")
            continue
        generated = run_folder(settings.output_dir, BENCHMARK_RUN, model)
        checked = CHECK_RUN in names and _succeeded(outcomes, CHECK_RUN, key)
        if CHECK_RUN in names and not checked:
            warn(
                f"benchmark: {model}: '{CHECK_RUN}' did not succeed; the result "
                "is recorded without it"
            )
        try:
            done = record_runs(
                out_dir=settings.output_dir,
                models=[model],
                results_dir=request.results_dir,
                generate_run=BENCHMARK_RUN,
                check_run=CHECK_RUN if checked else None,
                reconcile_run=BENCHMARK_RUN if _compared(generated) else None,
                inventories=request.inventories,
                date=day,
                kasal_commit=commit,
                llm_endpoint=translation_endpoint(settings, key),
            )
        except SourceError as error:
            warn(f"benchmark: {model} is not recorded: {error}")
            failed = True
            continue
        records.update(done.records)
        folder = done.folder
        record = done.records[model]
        say(
            f"benchmark: {model}: {record.translated} of "
            f"{record.measures_in_scope} measures translated, "
            f"{record.untranslated} untranslated ({record.label})"
        )
    if folder is None:
        warn("benchmark: nothing was recorded")
        return False
    say(f"Benchmark summary: {folder / SUMMARY_FILE}")
    if request.previous is None:
        return not failed
    gate = compare_runs(records, request.previous, margin_points=request.margin_points)
    return _report_gate(gate, request, say, warn) and not failed


def _report_gate(gate: GateResult, request: Request, say: Say, warn: Say) -> bool:
    for note in gate.notes:
        say(f"benchmark note: {note}")
    if gate.passed:
        say(f"Benchmark gate: passed (against {request.compare_to})")
        return True
    for regression in gate.regressions:
        warn(f"REGRESSION [{regression.rule}] {regression.message}")
    warn(
        f"Benchmark gate: FAILED ({len(gate.regressions)} regression(s) "
        f"against {request.compare_to})"
    )
    return False
