"""A deploy that created only part of the metric views, and the dashboard built from them.

With ``dashboard: true`` the dashboard steps follow the deploy run
(``kasal.sdk.dashboard_chain``). When the deploy creates some views and fails on
others, the run is ``FAILED`` as before: its tools reported errors, the command
exits 1, and the deploy folder keeps the outputs of its last successful run
(``kasal.sdk.staging``). The views it did create exist all the same, so the
dashboard steps still run, built from those views:

- the failed deploy's ``.failed/deployed_views.json`` (the same structure as a
  successful deploy's ``deployed_views.json``: the views it created) is given to
  the dashboard steps of this command in place of ``deploy/deployed_views.json``
  (``Resolver.redirect_output``). Nothing is copied into the deploy folder: the
  next command, and ``--resume``, read its last good outputs as before;
- the progress names the views that were not created, and why;
- the dashboard's ``coverage.md`` gets a section listing them, and the
  command's dashboard line says "built from N of M metric view(s)" and names
  them (``DashboardInfo.views_not_deployed``).

The dashboard steps report their own status; a step that fails stops the
command as any run does. When the deploy left no list of created views (none
was created, or the run timed out or ended before the deployer answered) the
dashboard is skipped and
the command says why. A dry run never gets here: ``chained`` adds no dashboard
step to it.

The command still stops after a failure as before, except for these steps:
a run named after them is not started (see ``kasal.sdk.fanout``).
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Mapping, Sequence

from kasal.sdk.dashboard_chain import DASHBOARD_STEPS
from kasal.sdk.dashboard_files import (
    COVERAGE_FILE,
    DEPLOYED_VIEWS_FILE,
    deploy_answer,
    views_not_deployed,
)
from kasal.sdk.fanout import label
from kasal.sdk.outcomes import TIMED_OUT, RunOutcome
from kasal.sdk.run_folders import FAILED_FOLDER
from kasal.sdk.secrets import Resolver
from kasal.sdk.settings import ModelSpec, RunSpec
from kasal.sdk.tool_errors import trace_tool_answers

__all__ = ["PartialDashboards", "PartialDeploy", "read_partial"]

Emit = Callable[[str], None]

_RESULT_FILE = "result.json"
_TRACES_FILE = "traces.jsonl"
_NOTE_REASON = 160


@dataclass(frozen=True)
class PartialDeploy:
    """The views a failed deploy created, and those it did not.

    ``subset`` is the failed run's ``.failed/deployed_views.json``; ``missing``
    holds ``(view, reason)`` for every view of the deploy it did not create.
    """

    run: str
    model: str
    subset: Path
    deployed: tuple[str, ...]
    missing: tuple[tuple[str, str], ...]

    @property
    def total(self) -> int:
        return len(self.deployed) + len(self.missing)

    def note(self) -> str:
        """The progress line: the dashboard is built from part of the views."""
        names = "; ".join(
            f"{view} ({_one_line(reason, _NOTE_REASON)})"
            for view, reason in self.missing
        )
        return (
            f"{label(self.run, self.model)}: {len(self.deployed)} of {self.total} "
            "metric view(s) deployed — the dashboard steps still run, built from "
            f"those {len(self.deployed)}"
            + (f"; not deployed: {names}" if names else "")
            + f" (the list of deployed views is {self.subset})"
        )

    def coverage_section(self) -> str:
        """The section ``coverage.md`` gets: the views the dashboard lacks, and why."""
        lines = [
            "## Metric views not deployed",
            "",
            f"The deploy run `{self.run}` created {len(self.deployed)} of "
            f"{self.total} metric view(s) and did not succeed. This dashboard is "
            f"built from the {len(self.deployed)} it created; a visual that reads "
            "only the views below is listed above as not mapped. Fix them and run "
            f"`kasal run {self.run}` again to build the dashboard with every view.",
            "",
        ]
        lines += ["| Metric view | Reason |", "| --- | --- |"]
        lines += [
            f"| {_cell(view)} | {_cell(reason)} |" for view, reason in self.missing
        ]
        return "\n".join(lines) + "\n"


def _one_line(text: str, limit: int) -> str:
    line = " ".join(str(text).split())
    return line if len(line) <= limit else line[: limit - 1] + "…"


def _cell(text: str) -> str:
    return " ".join(str(text).split()).replace("|", "\\|")


def _read_json(path: Path) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, ValueError):
        return None


def _traces(path: Path) -> list[Mapping[str, Any]]:
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except (OSError, UnicodeDecodeError):
        return []
    found: list[Mapping[str, Any]] = []
    for line in lines:
        try:
            value = json.loads(line)
        except ValueError:
            continue
        if isinstance(value, Mapping):
            found.append(value)
    return found


def _missing(folder: Path) -> tuple[tuple[str, str], ...]:
    """The views the failed deploy did not create, read from its ``.failed/`` files."""
    record = _read_json(folder / _RESULT_FILE)
    result = record.get("result") if isinstance(record, Mapping) else None
    answer = deploy_answer(result)
    if answer is None:
        traces = _traces(folder / _TRACES_FILE)
        answer = deploy_answer(None, trace_tool_answers(traces)[0]) if traces else None
    return tuple(views_not_deployed(answer)) if answer is not None else ()


def _no_list_reason(outcome: RunOutcome) -> str:
    if outcome.status == TIMED_OUT:
        return (
            "the deploy timed out before it said which metric views it created, "
            "so there is nothing known to draw it from"
        )
    if outcome.status == "FAILED":
        return "no metric view was deployed, so there is nothing to draw it from"
    return (
        f"the deploy ended {outcome.status} without a list of the metric views it "
        "created, so there is nothing known to draw it from"
    )


def read_partial(outcome: RunOutcome) -> PartialDeploy | str:
    """The views a deploy that did not succeed created, or why the dashboard is skipped.

    Reads the failed run's own files (``outcome.files``, under ``.failed/``):
    ``deployed_views.json`` exists only when at least one view was created.
    Returns the reason as text when there is no such list.
    """
    subset = next(
        (
            path
            for path in outcome.files
            if path.name == DEPLOYED_VIEWS_FILE and path.parent.name == FAILED_FOLDER
        ),
        None,
    )
    created = _read_json(subset) if subset is not None else None
    results = (
        created.get("deployment_results") if isinstance(created, Mapping) else None
    )
    if subset is None or not isinstance(results, Mapping) or not results:
        return _no_list_reason(outcome)
    return PartialDeploy(
        run=outcome.name,
        model=outcome.model,
        subset=subset,
        deployed=tuple(str(key) for key in results),
        missing=_missing(subset.parent),
    )


class PartialDashboards:
    """The runner's side of a partial deploy: which dashboard steps may still run.

    ``rescue`` is called by ``fan_out`` for a run that did not succeed and
    returns the names of the later runs that still start; ``finished`` adds
    the views that are missing to the dashboard step's report.
    ``resolver_of`` gives the resolver of a model ("" for a plain command).
    """

    def __init__(self, emit: Emit, resolver_of: Callable[[str], Resolver]) -> None:
        self._emit = emit
        self._resolver_of = resolver_of
        self._partials: dict[str, PartialDeploy] = {}

    async def rescue(
        self,
        model: ModelSpec | None,
        spec: RunSpec,
        outcome: RunOutcome,
        later: Sequence[RunSpec],
    ) -> frozenset[str]:
        steps = frozenset(run.name for run in later if run.name in DASHBOARD_STEPS)
        if not spec.dashboard or not steps:
            return frozenset()
        name = model.name if model is not None else ""
        found = await asyncio.to_thread(
            read_partial, dataclasses.replace(outcome, model=name)
        )
        if isinstance(found, str):
            self._emit(f"{label(spec.name, name)}: no dashboard — {found}")
            return frozenset()
        self._resolver_of(name).redirect_output(
            spec.name, DEPLOYED_VIEWS_FILE, found.subset
        )
        self._partials[name] = found
        self._emit(found.note())
        return steps

    async def finished(self, outcome: RunOutcome) -> RunOutcome:
        """The outcome of a run, with the views missing from its dashboard named."""
        found = self._partials.get(outcome.model)
        made = outcome.dashboard
        if (
            found is None
            or not found.missing
            or made is None
            or outcome.name != DASHBOARD_STEPS[-1]
        ):
            # Every view exists (a deploy that failed only on, say, grants): the
            # dashboard lacks nothing, and the deploy's own error says what failed.
            return outcome
        if made.coverage_file is not None and made.coverage_file.name == COVERAGE_FILE:
            await asyncio.to_thread(
                _append, made.coverage_file, found.coverage_section()
            )
        made = dataclasses.replace(
            made, views_deployed=len(found.deployed), views_not_deployed=found.missing
        )
        return dataclasses.replace(outcome, dashboard=made)


def _append(path: Path, section: str) -> None:
    try:
        text = path.read_text(encoding="utf-8")
        path.write_text(text.rstrip("\n") + "\n\n" + section, encoding="utf-8")
    except (OSError, UnicodeDecodeError):
        return  # the report stays as the creator wrote it; the command line still names them
