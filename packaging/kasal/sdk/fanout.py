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


def label(run: str, model: str) -> str:
    """How a progress line names a run: ``config``, or ``config[sales]``."""
    return f"{run}[{model}]" if model else run


async def fan_out(
    specs: Sequence[RunSpec],
    plan: Plan,
    run_one: RunOne,
    summary: Summary,
    emit: Emit,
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
        ran = False
        for index, spec in enumerate(specs):
            if stop.is_set():
                break
            here = label(spec.name, name)
            carried = (
                None if ran or not plan.resume else summary.succeeded(spec.name, name)
            )
            blocked = sorted(reads_from(spec) & failed)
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
            if not plan.keep_going:
                stop.set()
                later = [after.name for after in specs[index + 1 :]]
                if later:
                    emit(f"{here}: did not succeed; skipping {', '.join(later)}")
                if model is not None:
                    emit(
                        f"{here}: did not succeed; no further model is started "
                        "(--keep-going carries on)"
                    )
                break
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
