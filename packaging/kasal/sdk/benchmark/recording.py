"""From the output folders of a headless run to a benchmark record on disk."""

from __future__ import annotations

import importlib
import json
import shutil
import subprocess  # nosec B404 - runs `git rev-parse` with fixed arguments
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Mapping, Sequence

from kasal.sdk.benchmark.builder import build_record
from kasal.sdk.benchmark.gate import DEFAULT_MARGIN_POINTS, GateResult, compare_runs
from kasal.sdk.benchmark.record import (
    COMPARED_WITH_POWER_BI,
    DEFAULT_BAR_PCT,
    BenchmarkRecord,
)
from kasal.sdk.benchmark.report import load_run, write_record, write_summary
from kasal.sdk.benchmark.sources import (
    SourceError,
    is_check_answer,
    is_deploy_answer,
    is_generator_answer,
    is_reconciliation_answer,
    read_run_folder,
    total_run_time,
)

__all__ = [
    "BenchmarkRun",
    "build_commit",
    "current_commit",
    "running_commit",
    "load_answer",
    "load_inventory",
    "record_from_folders",
    "record_runs",
    "run_folder",
    "today",
    "write_run_record",
]

_GIT_TIMEOUT_SECONDS = 10


def today() -> str:
    """The current day in UTC, ``YYYY-MM-DD``."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


def _git(arguments: list[str], repository: Path | None) -> str | None:
    git = shutil.which("git")
    if git is None:
        return None
    try:
        done = subprocess.run(  # nosec B603 - fixed absolute git path, no shell
            [git, *arguments],
            cwd=repository,
            capture_output=True,
            text=True,
            timeout=_GIT_TIMEOUT_SECONDS,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    return done.stdout.strip() if done.returncode == 0 else None


def current_commit(repository: Path | None = None) -> str | None:
    """The short commit of the checkout at ``repository`` (default: here).

    ``-dirty`` is appended when a tracked file differs from that commit: the
    code that ran is then not exactly the commit named. ``None`` when this is
    not a git checkout.
    """
    commit = _git(["rev-parse", "--short=9", "HEAD"], repository)
    if not commit:
        return None
    changed = _git(["status", "--porcelain", "--untracked-files=no"], repository)
    return f"{commit}-dirty" if changed else commit


def build_commit() -> str | None:
    """The commit the installed wheel was built from (``kasal/_build_info.py``).

    None when the module is absent, as in a source checkout.
    """
    try:
        module = importlib.import_module("kasal._build_info")
    except ImportError:
        return None
    return getattr(module, "GIT_COMMIT", None) or None


def running_commit() -> str | None:
    """What identifies the Kasal that ran, for a result folder and its summary.

    The commit the wheel was built from; else the commit of the source checkout
    this package sits in; else the installed version as ``v<version>``. The
    summary tells a version from a commit by that ``v`` prefix. None when
    nothing is known.
    """
    import kasal

    built = build_commit()
    if built:
        return built
    package = Path(kasal.__file__).resolve().parent
    if (package.parents[1] / "src" / "backend").is_dir():
        commit = current_commit(package)
        if commit:
            return commit
    version = getattr(kasal, "__version__", "")
    return f"v{version}" if version else None


def load_inventory(path: Path | None) -> Mapping[str, Any] | None:
    """A model's ``inventory.json``; ``None`` when no path is given.

    Raises:
        SourceError: the file cannot be read or is not a JSON object.
    """
    if path is None:
        return None
    try:
        data = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError) as error:
        raise SourceError(f"{path} cannot be read ({type(error).__name__})") from None
    if not isinstance(data, dict):
        raise SourceError(f"{path} is not a JSON object")
    return data


def load_answer(path: Path) -> dict[str, Any]:
    """A comparison answer read from a JSON file: the reconciliation tool's answer
    or the one ``compare-reference`` writes.

    Raises:
        SourceError: the file cannot be read or is not a comparison answer.
    """
    try:
        data = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError) as error:
        raise SourceError(f"{path} cannot be read ({type(error).__name__})") from None
    if not isinstance(data, dict):
        raise SourceError(f"{path} is not a JSON object")
    _check_answer(data, is_reconciliation_answer, f"comparison answer in {path}")
    return data


def _check_answer(value: Mapping[str, Any], shape: Any, what: str) -> None:
    if not shape(value):
        raise SourceError(f"{what}: the answer does not have the shape of one")


def run_folder(out_dir: Path, run: str, model: str) -> Path:
    """Where one run wrote: ``<out_dir>/<run>/<model>/`` when the run was made per
    model, else ``<out_dir>/<run>/``."""
    per_model = Path(out_dir) / run / model
    return per_model if (per_model / "result.json").is_file() else Path(out_dir) / run


def record_from_folders(
    *,
    model: str,
    generate: Path,
    deploy: Path | None = None,
    check: Path | None = None,
    reconcile: Path | None = None,
    reconciliation: Mapping[str, Any] | None = None,
    inventory: Mapping[str, Any] | None = None,
    date: str | None = None,
    kasal_commit: str | None = None,
    llm_endpoint: str | None = None,
    bar_pct: float = DEFAULT_BAR_PCT,
) -> BenchmarkRecord:
    """Build one model's record from the output folders of its runs.

    Args:
        model: The benchmark model's name.
        generate: Output folder of the run that generated the metric views.
        deploy: Output folder of the deploy run, when there was one.
        check: Output folder of the run that called the deployer in mode
            ``check``, when there was one.
        reconcile: Output folder of the reconciliation run, when there was
            one. Without it the record is ``offline``.
        reconciliation: A comparison answer read from a file (see
            ``load_answer``), instead of ``reconcile``. Its ``comparison`` key
            says what the views were compared with.
        inventory: The model's ``inventory.json``, read.
        date: The day of the run; today (UTC) when ``None``.
        kasal_commit: The commit that ran; ``None`` when unknown.
        llm_endpoint: The endpoint that translated DAX, when one was used.
        bar_pct: Share of cells from which a measure counts as matching.

    Raises:
        SourceError: a folder that was named does not hold its tool's answer.
        ValueError: both ``reconcile`` and ``reconciliation`` were given.
    """
    if reconcile is not None and reconciliation is not None:
        raise ValueError("give the comparison as one folder or one answer, not both")
    folders = [read_run_folder(generate)]
    generator = folders[0].required(is_generator_answer, "metric view generator answer")
    answers: dict[str, dict[str, Any] | None] = {}
    for name, path, shape, what in (
        ("deploy", deploy, is_deploy_answer, "deployer answer (mode deploy)"),
        ("check", check, is_check_answer, "deployer answer (mode check)"),
        (
            "reconciliation",
            reconcile,
            is_reconciliation_answer,
            "reconciliation answer",
        ),
    ):
        if path is None:
            answers[name] = None
            continue
        # One run can hold several answers (a flow): read each folder once.
        folder = next((f for f in folders if f.path == Path(path)), None)
        if folder is None:
            folder = read_run_folder(path)
            folders.append(folder)
        answers[name] = folder.required(shape, what)
    comparison_answer = answers["reconciliation"]
    if reconciliation is not None:
        _check_answer(reconciliation, is_reconciliation_answer, "reconciliation answer")
        comparison_answer = dict(reconciliation)
    return build_record(
        model=model,
        date=date or today(),
        generator=generator,
        kasal_commit=kasal_commit,
        llm_endpoint=llm_endpoint,
        deploy=answers["deploy"],
        check=answers["check"],
        reconciliation=comparison_answer,
        comparison=str(
            (comparison_answer or {}).get("comparison") or COMPARED_WITH_POWER_BI
        ),
        inventory=inventory,
        run_time_seconds=total_run_time(folders),
        bar_pct=bar_pct,
    )


def write_run_record(results_dir: Path, record: BenchmarkRecord) -> tuple[Path, Path]:
    """Write the record and the summary of its run folder; return both paths."""
    path = write_record(results_dir, record)
    return path, write_summary(path.parent)


@dataclass(frozen=True)
class BenchmarkRun:
    """What ``record_runs`` wrote and what the gate said.

    Attributes:
        folder: The run folder, ``<results>/<date>_<commit>/``.
        records: The record of every model, by model.
        gate: The gate against the previous results; ``None`` when no previous
            results were given.
    """

    folder: Path
    records: Mapping[str, BenchmarkRecord]
    gate: GateResult | None


def record_runs(
    *,
    out_dir: Path,
    models: Sequence[str],
    results_dir: Path,
    generate_run: str,
    deploy_run: str | None = None,
    check_run: str | None = None,
    reconcile_run: str | None = None,
    inventories: Mapping[str, Mapping[str, Any]] | None = None,
    compare_to: Path | None = None,
    margin_points: float = DEFAULT_MARGIN_POINTS,
    date: str | None = None,
    kasal_commit: str | None = None,
    llm_endpoint: str | None = None,
    bar_pct: float = DEFAULT_BAR_PCT,
) -> BenchmarkRun:
    """Record every model of a finished ``kasal run`` and, when asked, gate the result.

    Args:
        out_dir: The ``output_dir`` the runs wrote to.
        models: The benchmark models; each is looked for in
            ``<out_dir>/<run>/<model>/``, else in ``<out_dir>/<run>/``.
        results_dir: Where the results go.
        generate_run: Name of the run that generated the metric views.
        deploy_run: Name of the deploy run, when there was one.
        check_run: Name of the run that called the deployer in mode ``check``.
        reconcile_run: Name of the run whose answer holds the comparison with
            Power BI. The same name as ``generate_run`` when the generator
            compared its views itself.
        inventories: ``{model: its inventory.json}`` for the measure classes.
        compare_to: A run folder of previous results to gate against.
        margin_points: How far the share at the bar may fall, in points.
        date: The day of the run; today (UTC) when ``None``.
        kasal_commit: The commit that ran; ``None`` when unknown.
        llm_endpoint: The endpoint that translated DAX, when one was used.
        bar_pct: Share of cells from which a measure counts as matching.

    Raises:
        SourceError: a run folder does not hold its tool's answer.
        RecordError: ``compare_to`` holds no readable result.
        ValueError: no model was named.
    """
    if not models:
        raise ValueError("name at least one benchmark model")

    def folder_of(run: str | None, model: str) -> Path | None:
        return run_folder(out_dir, run, model) if run else None

    day = date or today()
    records: dict[str, BenchmarkRecord] = {}
    for model in models:
        records[model] = record_from_folders(
            model=model,
            generate=run_folder(out_dir, generate_run, model),
            deploy=folder_of(deploy_run, model),
            check=folder_of(check_run, model),
            reconcile=folder_of(reconcile_run, model),
            inventory=(inventories or {}).get(model),
            date=day,
            kasal_commit=kasal_commit,
            llm_endpoint=llm_endpoint,
            bar_pct=bar_pct,
        )
    folder = Path(results_dir)
    for record in records.values():
        folder = write_record(results_dir, record).parent
    write_summary(folder)
    gate = None
    if compare_to is not None:
        gate = compare_runs(records, load_run(compare_to), margin_points=margin_points)
    return BenchmarkRun(folder, records, gate)
