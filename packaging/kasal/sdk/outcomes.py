"""How a run ended, and the numbers its tools reported.

``RunOutcome`` is what ``kasal.sdk.run`` returns per run (and, for a model
list, per run and model). ``ModelResult`` gathers the outcomes of one model
across the runs of a command; ``model_results`` builds them.

**Where each number comes from.** ``RunMetrics`` holds only what a tool's
answer states under a named field. The answers are looked for in the run's
result and in the tool calls its trace records (a flow's result is its last
crew's answer only). A field that is absent, or not a number, is ``None``:
nothing is estimated or counted from other data.

==========================  ====================================================
``measures_translated``     UC Metric View Generator answer (the one with
                            ``yaml`` and ``sql``): the sum of
                            ``stats.<table>.translated``
``measures_untranslated``   the same answer: the sum of
                            ``stats.<table>.untranslatable``
``measures_approximated``   the same answer: ``limitations.approximations
                            .count``, the translated measures that are an
                            approximation (part of ``measures_translated``)
``metric_views_deployed``   Metric View Deployer answer (the one with
                            ``deployment_results``): ``summary.deployed``.
                            A dry run deploys nothing and reports 0
``measures_compared``       reconciliation answer (the one with ``views`` and
                            ``overall``): ``overall.total_measures``
``matching_share``          the same answer: ``overall.cells_aligned`` as a
                            percentage of ``overall.cells_total``; ``None``
                            when no cell was compared
==========================  ====================================================
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping, Sequence

from kasal.sdk.tool_errors import as_json_object, unwrapped

__all__ = [
    "COMPLETED",
    "DashboardInfo",
    "ERROR",
    "FAILED",
    "NOT_STARTED",
    "REFUSED",
    "SKIPPED",
    "TIMED_OUT",
    "WAITING_FOR_APPROVAL",
    "METRIC_FIELDS",
    "ModelResult",
    "RunMetrics",
    "RunOutcome",
    "model_results",
    "run_metrics",
]

COMPLETED = "COMPLETED"
FAILED = "FAILED"
WAITING_FOR_APPROVAL = "WAITING_FOR_APPROVAL"
TIMED_OUT = "TIMED_OUT"
NOT_STARTED = "NOT_STARTED"
# Not started because this command declined to: the run would have replaced
# something on a server, enabled a tool there, or done what only a trusted file
# may. Nothing was changed anywhere; the command line decides (exit code 2).
REFUSED = "REFUSED"
ERROR = "ERROR"
# Not started because it reads the output of a run that did not succeed in
# this command (only with keep-going; otherwise the command stops there).
SKIPPED = "SKIPPED"

_MAX_JSON_DEPTH = 6


@dataclass(frozen=True)
class RunMetrics:
    """What the tools of a run counted; see the module docstring for the fields."""

    measures_translated: int | None = None
    measures_untranslated: int | None = None
    measures_approximated: int | None = None
    measures_compared: int | None = None
    matching_share: float | None = None
    metric_views_deployed: int | None = None

    def as_dict(self) -> dict[str, Any]:
        return {name: getattr(self, name) for name in METRIC_FIELDS}

    def merged(self, other: "RunMetrics") -> "RunMetrics":
        """Each field from this one, else from ``other`` (a later run of the model)."""
        return RunMetrics(
            **{
                name: (
                    getattr(self, name)
                    if getattr(self, name) is not None
                    else getattr(other, name)
                )
                for name in METRIC_FIELDS
            }
        )


METRIC_FIELDS: tuple[str, ...] = (
    "measures_translated",
    "measures_untranslated",
    "measures_approximated",
    "measures_compared",
    "matching_share",
    "metric_views_deployed",
)


_SHORT_REASON = 120


def _short(text: str, limit: int = _SHORT_REASON) -> str:
    """A reason on one line, cut to ``limit`` characters."""
    line = " ".join(str(text).split())
    return line if len(line) <= limit else line[: limit - 1] + "…"


@dataclass(frozen=True)
class DashboardInfo:
    """The AI/BI dashboard a run created (``kasal.sdk.dashboard_files``).

    ``path`` is its workspace file; ``visuals`` and ``rebuilt_share`` are the
    creator's coverage (total visuals, the share rebuilt as widgets);
    ``by_status`` counts the visuals per outcome (``mapped``, ``unmapped``, …);
    ``coverage_file`` is the coverage report written for the run. A number the
    creator did not state is ``None``. ``views_not_deployed`` is set when the
    dashboard was built from a deploy that created only part of the metric views
    (``kasal.sdk.partial_deploy``): each view it did not create, with the reason;
    ``views_deployed`` is then the number it did create.
    """

    display_name: str
    path: str
    url: str
    status: str = ""
    published: bool = False
    visuals: int | None = None
    rebuilt_share: float | None = None
    by_status: tuple[tuple[str, int], ...] = ()
    coverage_file: Path | None = None
    views_deployed: int | None = None
    views_not_deployed: tuple[tuple[str, str], ...] = ()

    def as_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {
            "display_name": self.display_name,
            "path": self.path,
            "url": self.url,
            "status": self.status,
            "published": self.published,
            "visuals": self.visuals,
            "rebuilt_share": self.rebuilt_share,
            "by_status": dict(self.by_status),
            "coverage_file": str(self.coverage_file) if self.coverage_file else None,
        }
        # Only for a dashboard of a deploy that created part of the views.
        if self.views_not_deployed:
            data["views_deployed"] = self.views_deployed
            data["views_not_deployed"] = [
                {"view": view, "reason": reason}
                for view, reason in self.views_not_deployed
            ]
        return data

    def line(self) -> str:
        """One line for the command's output: name, path, link, how much was rebuilt."""
        where = f" at {self.path}" if self.path else ""
        link = f" — {self.url}" if self.url else ""
        text = f"Dashboard: {self.display_name!r}{where}{link}"
        if self.visuals is not None:
            share = (
                f", {self.rebuilt_share:g} % rebuilt"
                if self.rebuilt_share is not None
                else ""
            )
            counts = ", ".join(f"{count} {status}" for status, count in self.by_status)
            text += f" ({self.visuals} visual(s){share}" + (
                f": {counts})" if counts else ")"
            )
        if self.views_not_deployed:
            missing = len(self.views_not_deployed)
            total = (self.views_deployed or 0) + missing
            names = ", ".join(
                f"{view} ({_short(reason)})" for view, reason in self.views_not_deployed
            )
            text += (
                f"; built from {self.views_deployed} of {total} metric view(s), "
                f"not deployed: {names}"
            )
        if self.coverage_file is not None:
            text += f"; coverage: {self.coverage_file}"
        return text


@dataclass(frozen=True)
class RunOutcome:
    """How one run ended, and the files written for it.

    ``model`` is empty for a plain run. ``seconds`` is how long this command
    spent on the run; ``resumed`` marks an outcome carried over from an earlier
    command (``--resume``) instead of run again. ``warnings`` are what the run's
    tools flagged without failing, and ``degraded`` the inputs a tool could not
    read (``kasal.sdk.tool_flags``); a run with a degraded answer is ``FAILED``.
    ``dashboard`` is the dashboard the run created, when it created one.
    """

    name: str
    execution_id: str
    status: str
    error: str | None
    files: tuple[Path, ...]
    model: str = ""
    seconds: float | None = None
    metrics: RunMetrics | None = None
    resumed: bool = False
    warnings: tuple[str, ...] = ()
    degraded: tuple[str, ...] = ()
    dashboard: DashboardInfo | None = None

    @property
    def ok(self) -> bool:
        return self.status == COMPLETED

    def as_dict(self) -> dict[str, Any]:
        """The outcome as plain data (``kasal run --json``)."""
        data: dict[str, Any] = {
            "name": self.name,
            "execution_id": self.execution_id,
            "status": self.status,
            "ok": self.ok,
            "error": self.error,
            "files": [str(path) for path in self.files],
        }
        if self.model:
            data.update(
                model=self.model,
                seconds=self.seconds,
                resumed=self.resumed,
                metrics=(self.metrics or RunMetrics()).as_dict(),
            )
        # Only when a tool flagged something: a clean run reads as it always did.
        if self.warnings:
            data["warnings"] = list(self.warnings)
        if self.degraded:
            data["degraded"] = list(self.degraded)
        if self.dashboard is not None:
            data["dashboard"] = self.dashboard.as_dict()
        return data


@dataclass(frozen=True)
class ModelResult:
    """One model of a model list across the runs of a command.

    ``ok`` only when every run asked for has a successful outcome for this
    model: a run that was never reached (the command stopped before it) counts
    against it. ``metrics`` takes each number from the first run that reports
    it. ``error`` is the first failure, prefixed with its run.
    """

    model: str
    runs: tuple[RunOutcome, ...]
    ok: bool
    status: str
    error: str | None
    seconds: float | None
    metrics: RunMetrics

    def as_dict(self) -> dict[str, Any]:
        return {
            "model": self.model,
            "ok": self.ok,
            "status": self.status,
            "error": self.error,
            "seconds": self.seconds,
            **self.metrics.as_dict(),
            "runs": [outcome.as_dict() for outcome in self.runs],
        }


def model_results(
    outcomes: Sequence[RunOutcome], names: Sequence[str], models: Sequence[str]
) -> list[ModelResult]:
    """One ``ModelResult`` per name in ``models``, in that order.

    ``names`` are the runs the command was asked for. A model without an
    outcome for one of them (the command stopped first) is ``NOT_STARTED``.
    """
    results: list[ModelResult] = []
    for model in models:
        own = tuple(outcome for outcome in outcomes if outcome.model == model)
        done = {outcome.name for outcome in own if outcome.ok}
        failed = next((outcome for outcome in own if not outcome.ok), None)
        ok = all(name in done for name in names) and failed is None
        metrics = RunMetrics()
        for outcome in own:
            metrics = metrics.merged(outcome.metrics or RunMetrics())
        times = [outcome.seconds for outcome in own if outcome.seconds is not None]
        if failed is not None:
            status, error = failed.status, f"{failed.name}: {failed.error or 'failed'}"
        elif ok:
            status, error = COMPLETED, None
        else:
            missing = [name for name in names if name not in done]
            status = NOT_STARTED
            error = f"{', '.join(missing)}: not started, the command stopped first"
        results.append(
            ModelResult(
                model=model,
                runs=own,
                ok=ok,
                status=status,
                error=error,
                seconds=round(sum(times), 1) if times else None,
                metrics=metrics,
            )
        )
    return results


# --------------------------------------------------------------------------
# the numbers in the tools' answers
# --------------------------------------------------------------------------


def _find(
    value: Any, is_wanted: Callable[[Mapping[str, Any]], bool], depth: int = 0
) -> Mapping[str, Any] | None:
    """The first mapping inside ``value`` that ``is_wanted`` accepts."""
    if depth > _MAX_JSON_DEPTH:
        return None
    if isinstance(value, str):
        parsed = as_json_object(value)
        return _find(parsed, is_wanted, depth + 1) if parsed is not None else None
    if isinstance(value, Mapping):
        if is_wanted(value):
            return value
        children: Iterable[Any] = value.values()
    elif isinstance(value, (list, tuple)):
        children = value
    else:
        return None
    for child in children:
        found = _find(child, is_wanted, depth + 1)
        if found is not None:
            return found
    return None


def _answer(
    result: Any,
    answers: Sequence[Mapping[str, Any]],
    is_wanted: Callable[[Mapping[str, Any]], bool],
) -> Mapping[str, Any]:
    """The answer of that shape: in the result, else in the newest tool answer."""
    found = _find(unwrapped(result), is_wanted)
    for answer in reversed(list(answers)):
        if found is not None:
            break
        found = _find(answer, is_wanted)
    return found or {}


def _count(value: Any) -> int | None:
    """A whole number as the tool stated it; anything else is not a count."""
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        return None
    return int(value)


def _summed(stats: Any, field: str) -> int | None:
    """The sum of ``stats.<table>.<field>``; ``None`` when no table states it."""
    if not isinstance(stats, Mapping):
        return None
    counts = [
        _count(entry.get(field)) for entry in stats.values() if isinstance(entry, dict)
    ]
    stated = [count for count in counts if count is not None]
    return sum(stated) if stated else None


def _approximated(generator: Mapping[str, Any]) -> int | None:
    """``limitations.approximations.count``; ``None`` when the answer does not state it."""
    limitations = generator.get("limitations")
    found = (
        limitations.get("approximations") if isinstance(limitations, Mapping) else None
    )
    return _count(found.get("count")) if isinstance(found, Mapping) else None


def _is_generator(value: Mapping[str, Any]) -> bool:
    return isinstance(value.get("yaml"), dict) and isinstance(value.get("sql"), dict)


def _is_deployer(value: Mapping[str, Any]) -> bool:
    return isinstance(value.get("deployment_results"), dict) and isinstance(
        value.get("summary"), dict
    )


def _is_reconciliation(value: Mapping[str, Any]) -> bool:
    return isinstance(value.get("views"), dict) and isinstance(
        value.get("overall"), dict
    )


def run_metrics(result: Any, answers: Sequence[Mapping[str, Any]] = ()) -> RunMetrics:
    """The numbers the tools of a run reported.

    Args:
        result: The run record's ``result``.
        answers: The tool answers of the run's trace
            (``tool_errors.trace_tool_answers``).
    """
    generator = _answer(result, answers, _is_generator)
    deployer = _answer(result, answers, _is_deployer)
    overall = _answer(result, answers, _is_reconciliation).get("overall")
    overall = overall if isinstance(overall, Mapping) else {}
    summary = deployer.get("summary")
    cells = _count(overall.get("cells_total"))
    aligned = _count(overall.get("cells_aligned"))
    share = (
        round(100.0 * aligned / cells, 2)
        if cells and aligned is not None and aligned <= cells
        else None
    )
    return RunMetrics(
        measures_translated=_summed(generator.get("stats"), "translated"),
        measures_untranslated=_summed(generator.get("stats"), "untranslatable"),
        measures_approximated=_approximated(generator),
        measures_compared=_count(overall.get("total_measures")),
        matching_share=share,
        metric_views_deployed=(
            _count(summary.get("deployed")) if isinstance(summary, Mapping) else None
        ),
    )
