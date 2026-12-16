"""In which order the runs of a command are started, and what a failure stops.

``fan_out`` is the loop of the one runner (``runner._run_all``): it decides
which run comes next and hands each to the runner's own ``_run_one``. It never
starts, imports or writes anything itself.

**A plain command** (no model list) runs its runs once, in the order named.
**A model list** runs them once per model, model by model: all runs of the
first model, then all runs of the second. A hand-off between runs
(``${output:RUN/FILE}``) therefore always reads what the same model wrote.

**After a failure.** Without ``keep_going`` the command stops: nothing more is
started, for this model or any other. That is the default of a plain command.
With ``keep_going`` (the default of a model list) the command carries on, with
one exception: a run that reads the output of a run that did not succeed in
this command is not started (``SKIPPED``). Its input would be missing, or
worse, left over from an earlier command.

**What still runs after a failure.** ``rescue`` (when given) is asked about
each run that did not succeed and names the later runs that start all the
same: the dashboard steps after a deploy that created part of the views
(``kasal.sdk.partial_deploy``). They run, even without ``keep_going``, and may
read the failed run's output; then the command stops as it would have. Every
other later run is not started, and the failed run is still a failure.

**Side by side.** ``parallel`` models run at once, each with its runs in
order. In-process there is one data folder and one run at a time, so
``models.plan`` refuses more than one there. A run that is in flight when
another model fails without ``keep_going`` finishes; no new one starts.

**Resume.** A model's run that succeeded in the last command is not started
again and keeps its row in the summary. Once one run of a model does run
again, the runs after it run too: they read what it writes.
"""

from __future__ import annotations

import asyncio
from typing import Awaitable, Callable, Sequence

from kasal.sdk.models import Plan, reads_from
from kasal.sdk.outcomes import SKIPPED, RunOutcome
from kasal.sdk.settings import ModelSpec, RunSpec
from kasal.sdk.summary import Summary

__all__ = ["fan_out", "label"]

Emit = Callable[[str], None]
RunOne = Callable[[ModelSpec | None, RunSpec], Awaitable[RunOutcome]]
#: (model, the run that did not succeed, its outcome, the runs after it) -> the
#: names of those that start all the same.
Rescue = Callable[
    [ModelSpec | None, RunSpec, RunOutcome, Sequence[RunSpec]],
    Awaitable[frozenset[str]],
]


def label(run: str, model: str) -> str:
    """How a progress line names a run: ``config``, or ``config[sales]``."""
    return f"{run}[{model}]" if model else run


async def fan_out(
    specs: Sequence[RunSpec],
    plan: Plan,
    run_one: RunOne,
    summary: Summary,
    emit: Emit,
    rescue: Rescue | None = None,
) -> list[RunOutcome]:
    """Run ``specs`` once, or once per model of ``plan``; see the module docstring.

    Returns the outcomes model by model, in the order of the list. A run that
    was never reached (the command stopped first) has none.
    """
    targets: list[ModelSpec | None] = list(plan.models) or [None]
    stop = asyncio.Event()

    async def one_target(model: ModelSpec | None) -> list[RunOutcome]:
        name = model.name if model is not None else ""
        outcomes: list[RunOutcome] = []
        failed: set[str] = set()
        # Run -> the failed runs whose output it may read all the same.
        allowed: dict[str, set[str]] = {}
        # After a failure that lets some runs still start: only those, then stop.
        finishing: tuple[str, frozenset[str]] | None = None
        ran = False
        for index, spec in enumerate(specs):
            if finishing is not None and spec.name not in finishing[1]:
                later = [after.name for after in specs[index:]]
                emit(f"{finishing[0]}: did not succeed; skipping {', '.join(later)}")
                break
            if stop.is_set() and finishing is None:
                break
            here = label(spec.name, name)
            carried = (
                None if ran or not plan.resume else summary.succeeded(spec.name, name)
            )
            blocked = sorted(reads_from(spec) & failed - allowed.get(spec.name, set()))
            if carried is not None:
                emit(f"{here}: succeeded in the last command — not run again")
                outcome = carried
            elif blocked:
                reason = (
                    f"not started: it reads the output of {', '.join(blocked)}, "
                    "which did not succeed"
                )
                emit(f"{here}: skipped — {reason}")
                outcome = RunOutcome(spec.name, "", SKIPPED, reason, (), model=name)
            else:
                ran = True
                outcome = await run_one(model, spec)
            outcomes.append(outcome)
            await summary.record(outcome)
            if outcome.ok:
                continue
            failed.add(spec.name)
            rest = specs[index + 1 :]
            still = (
                await rescue(model, spec, outcome, rest)
                if rescue is not None and outcome.status != SKIPPED
                else frozenset()
            )
            if finishing is not None:
                still = still & finishing[1]
            for run in still:
                allowed.setdefault(run, set()).add(spec.name)
            if not plan.keep_going:
                stop.set()
                first = finishing is None
                later = [after.name for after in rest]
                if later and not still:
                    emit(f"{here}: did not succeed; skipping {', '.join(later)}")
                if model is not None and first:
                    emit(
                        f"{here}: did not succeed; no further model is started "
                        "(--keep-going carries on)"
                    )
                if not still:
                    break
                finishing = (finishing[0] if finishing else here, still)
        return outcomes

    if plan.parallel <= 1:
        return [outcome for model in targets for outcome in await one_target(model)]

    gate = asyncio.Semaphore(plan.parallel)

    async def gated(model: ModelSpec | None) -> list[RunOutcome]:
        async with gate:
            return await one_target(model)

    try:
        # A task group, not gather: when one model's task fails in a way
        # nobody foresaw, the others are cancelled (and their runs asked to
        # stop) instead of carrying on with nobody waiting for them.
        async with asyncio.TaskGroup() as group:
            tasks = [group.create_task(gated(model)) for model in targets]
    except BaseExceptionGroup as failures:
        raise failures.exceptions[0] from None
    return [outcome for task in tasks for outcome in task.result()]
