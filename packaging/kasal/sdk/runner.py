"""Run the named runs of a settings file, start to finish.

A run is one crew or flow definition plus the values put into its tools. For
each run, in the order asked for:

1. resolve the run's references and merge its ``tool_configs`` into the crew;
2. refuse what must not happen unasked, BEFORE anything is written anywhere:
   a file doing what only a trusted file may, a crew or flow of the same name
   already saved on a deployed server, a tool that is not enabled there;
3. make the tools available, import the definition, start it;
4. only now remove what an earlier run of that name left in the output folder,
   so a run that could not start (no sign-in, an unreadable secret) leaves the
   last result where it was;
5. wait for the run to end and write what it produced to
   ``<output_dir>/<run name>/``.

References are resolved just before each run starts, not all up front: a later
run reads a file an earlier run of the same invocation wrote
(``config_json: ${output:config/pipeline_config.json}``).

**A run succeeded when it completed AND its tools reported no error AND none of
them read its input only in part AND every file was written.** The tools answer
an error as text rather than failing the run, so "COMPLETED" alone would let a
deploy that created nothing pass as done. A tool's warnings are printed, one
``warning:`` line each, and change nothing else (``kasal.sdk.tool_flags``).

Resolved credentials exist in memory and in the request to the server. They are
never part of an event or an outcome, and the writer takes them out of every
file by value (``artifacts.scrub``); a metric view that contains one is not
written at all, and the run is reported as failed.

``validate`` (in ``kasal.sdk.validation``) is the same reading of the file
without starting anything.

**A model list** (``models:`` in the settings file, or ``run(models=...)``)
turns each run into one run per model: the same steps, with the model's
variables, its own crews on the server and its own folder,
``<output_dir>/<run>/<model>/``. ``kasal.sdk.models`` says what makes a run a
model's own, ``kasal.sdk.fanout`` in which order they start and what a failure
stops, and ``kasal.sdk.summary`` what is written at the end. There is one
runner: a plain command is the same loop with no model.
"""

import asyncio
import dataclasses
import os
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Awaitable, Callable, Mapping, Sequence

from kasal.sdk.artifacts import (
    OutputError,
    WrittenOutputs,
    environment_secrets,
    remove_previous_outputs,
    scrub,
    write_run_outputs,
)
from kasal.sdk.client import (
    ApprovalRequired,
    ExistsError,
    ImportedCrew,
    KasalClient,
    KasalError,
)
from kasal.sdk.definitions import (
    TOOL_TITLES,
    Definition,
    DefinitionError,
    load_definition,
    required_tool_ids,
    with_tool_configs,
)
from kasal.sdk.fanout import fan_out, label
from kasal.sdk.models import (
    ModelResolver,
    Plan,
    flow_links,
    for_model,
    model_settings,
    plan,
)
from kasal.sdk.outcomes import (
    COMPLETED,
    ERROR,
    FAILED,
    NOT_STARTED,
    REFUSED,
    SKIPPED,
    TIMED_OUT,
    WAITING_FOR_APPROVAL,
    RunOutcome,
    run_metrics,
)
from kasal.sdk.secrets import ResolutionError, Resolver
from kasal.sdk.session import open_client, terminate_cancels
from kasal.sdk.settings import (
    RUN_NAME,
    ModelSpec,
    RunSpec,
    Settings,
    SettingsError,
    is_secret_key,
)
from kasal.sdk.summary import Summary
from kasal.sdk.tool_errors import trace_tool_answers
from kasal.sdk.tool_flags import degraded_reason
from kasal.sdk.transport import TransportError
from kasal.sdk.validation import Problem, select_runs, trust_problems, validate

__all__ = [
    "COMPLETED",
    "ERROR",
    "FAILED",
    "NOT_STARTED",
    "REFUSED",
    "SKIPPED",
    "TIMED_OUT",
    "WAITING_FOR_APPROVAL",
    "Problem",
    "RunOutcome",
    "run",
    "select_runs",
    "validate",
]

_POLL_SECONDS = 2.0
# How a run is recorded that this command asked the server to stop.
STOPPED = "STOPPED"

Emit = Callable[[str], None]


@dataclass(frozen=True)
class _Context:
    """What every run of one invocation shares."""

    settings: Settings
    client: KasalClient
    resolver: Resolver
    emit: Emit
    replace: bool
    trust: bool
    enable_tools: bool
    # Credentials of the invocation itself, scrubbed from every text like a
    # run's own: Databricks credentials found in the environment, and the
    # sign-in used to reach Kasal. The second is a list that grows: a deployed
    # server's bearer token is only known once a request carried it.
    ambient: tuple[str, ...]
    sign_in: Sequence[str]
    # One run at a time looks at the server and imports its crews; the runs
    # themselves go side by side.
    preparing: asyncio.Lock
    # The model this context runs for; empty for a plain run.
    model: str = ""
    # Told about a run this command stopped waiting for (Ctrl-C, SIGTERM): its
    # files of the last command are gone, so its row of the summary must not
    # keep saying what they were.
    interrupted: Callable[[RunOutcome], Awaitable[None]] | None = None

    @property
    def remote(self) -> bool:
        return bool(self.settings.server.url)

    def for_model(self, model: ModelSpec) -> "_Context":
        """This context with the model's variables, hand-offs and name."""
        settings = model_settings(self.settings, model)
        return dataclasses.replace(
            self,
            settings=settings,
            resolver=ModelResolver(self.resolver, settings, model.name),
            model=model.name,
        )

    @property
    def secrets(self) -> tuple[str, ...]:
        return _needles((*self.ambient, *self.sign_in))


class _Refused(Exception):
    """This command declines to start the run; the text says what to pass."""


async def run(
    settings: Settings,
    names: Sequence[str],
    *,
    client: KasalClient | None = None,
    on_event: Emit | None = None,
    resolver: Resolver | None = None,
    quiet: bool = True,
    replace: bool | None = None,
    allow_hosts: Sequence[str] = (),
    trust: bool = False,
    enable_tools: bool = False,
    models: Sequence[ModelSpec] | None = None,
    keep_going: bool | None = None,
    parallel: int = 1,
    resume: bool = False,
) -> list[RunOutcome]:
    """Execute the named runs in order and stop at the first that does not succeed.

    With a model list (``models``, or ``models:`` of the settings when it is
    ``None``; an empty one is a plain command) every run is executed once per
    model, model by model, and each outcome names its model. ``keep_going``
    carries on after a failure instead of stopping; it defaults to true for a
    model list and false otherwise. ``parallel`` models run side by side, on a
    deployed server only (1 to ``models.MAX_PARALLEL``). ``resume`` does not
    run again what succeeded in the last command. A model list writes
    ``summary.json`` and ``summary.md`` into ``<output_dir>/<run>/``.

    With no ``client`` this opens Kasal itself: the deployed server of
    ``server.url``, or the app in-process on ``server.data_dir`` (no port, no
    UI). ``on_event`` receives one progress line at a time; ``quiet`` keeps the
    in-process app's own logging off the terminal.

    ``replace`` decides what happens to a crew or flow of the same name that is
    already there. In-process it defaults to true: the data folder is this
    project's own. On a deployed server it defaults to false, because the crew
    may be someone else's; the run then refuses to start and names it.
    ``allow_hosts`` names the hosts a deployed server may be on: everything
    the run sends, credentials included, goes to ``server.url``, so any host
    that is not this machine has to be listed here. ``trust`` allows what a
    file taken from someone else could misuse (see
    ``validation.trust_problems``); without it such a run is refused.
    ``enable_tools`` lets a run on a deployed server switch on, for the whole
    workspace, the tools its crews use; without it a missing tool refuses the
    run and names it. In-process the tools are always enabled: the database is
    this project's own.

    None of the four can be set in the settings file or the environment: a file
    taken from someone else must not be able to turn them on. A refused run has
    the status ``REFUSED`` and nothing was changed for it anywhere.

    Cancelling the task (Ctrl-C, or SIGTERM) asks the server to stop the run
    that is in flight before the cancellation is passed on.
    """
    if not names:
        raise SettingsError(f"{settings.path}: name at least one run to start")
    specs = select_runs(settings, names)
    spread = plan(
        settings, models=models, keep_going=keep_going, parallel=parallel, resume=resume
    )
    emit = on_event or (lambda _line: None)
    resolver = resolver or Resolver(settings, output_dir=settings.output_dir)
    overwrite = (not settings.server.url) if replace is None else replace
    # Databricks credentials this process was started with (a service principal
    # in CI): a server or tool error can quote them like any other.
    ambient = tuple(sorted(environment_secrets(os.environ)))

    def context(using: KasalClient, own: Sequence[str]) -> _Context:
        return _Context(
            settings=settings,
            client=using,
            resolver=resolver,
            emit=emit,
            replace=overwrite,
            trust=trust,
            enable_tools=enable_tools,
            ambient=ambient,
            sign_in=own,
            preparing=asyncio.Lock(),
        )

    with terminate_cancels():
        if client is not None:
            return await _run_all(context(client, ()), specs, spread)
        async with open_client(settings, emit, quiet, allow_hosts) as (opened, own):
            return await _run_all(context(opened, own), specs, spread)


def _needles(values: Sequence[str]) -> tuple[str, ...]:
    """Each credential once, as given and without surrounding blanks.

    A value read from an environment variable or a file often ends in a
    newline, and what a server echoes is the stripped form.
    """
    both = [form for value in values if value for form in (value, value.strip())]
    return tuple(dict.fromkeys(form for form in both if form))


async def _run_all(
    context: _Context, specs: Sequence[RunSpec], spread: Plan
) -> list[RunOutcome]:
    """Every run of the command: once, or once per model of the list."""
    emit = context.emit
    summary = Summary(
        context.settings.output_dir,
        [spec.name for spec in specs],
        [model.name for model in spread.models],
        secrets=lambda: context.secrets,
    )
    if spread.models:
        emit(
            f"{len(spread.models)} model(s), "
            + (
                f"{spread.parallel} at a time"
                if spread.parallel > 1
                else "one at a time"
            )
            + ("" if spread.keep_going else ", stopping at the first failure")
        )
    if spread.resume:
        for note in await asyncio.to_thread(summary.carry_over):
            emit(note)
    context = dataclasses.replace(context, interrupted=summary.record)
    contexts = {model.name: context.for_model(model) for model in spread.models}

    async def one(model: ModelSpec | None, spec: RunSpec) -> RunOutcome:
        return await _run_one(context if model is None else contexts[model.name], spec)

    outcomes = await fan_out(specs, spread, one, summary, emit)
    for problem in summary.problems:
        emit(problem)
    return outcomes


async def _run_one(context: _Context, spec: RunSpec) -> RunOutcome:
    """One run (of one model), with how long this command spent on it."""
    started = time.monotonic()
    outcome = await _attempt(context, spec)
    return dataclasses.replace(
        outcome, model=context.model, seconds=round(time.monotonic() - started, 1)
    )


async def _attempt(context: _Context, spec: RunSpec) -> RunOutcome:
    secrets: tuple[str, ...] = ()
    emit = context.emit
    name = label(spec.name, context.model)

    def hidden(text: str) -> str:
        return str(scrub(text, _needles((*context.secrets, *secrets))))

    try:
        folder = _output_folder(context.settings, spec, context.model)
        definition, crews = _definitions(spec, context.model)
        _refuse_untrusted(context, spec, crews)
        # Secret-scope reads and file reads: off the event loop.
        overlays, inputs, own = await asyncio.to_thread(
            _resolved, spec, context.resolver
        )
        secrets = own
        crews = [with_tool_configs(crew, overlays) for crew in crews]
        async with context.preparing:
            await _refuse_unasked_changes(context, definition, crews)
            execution_id = await _start(context, spec, definition, crews, inputs)
    except (_Refused, ExistsError) as refusal:
        message = hidden(_refusal_text(refusal))
        emit(f"{name}: refused — {message}")
        return RunOutcome(spec.name, "", REFUSED, message, ())
    except (
        SettingsError,
        DefinitionError,
        ResolutionError,
        KasalError,
        TransportError,
    ) as error:
        message = hidden(str(error))
        emit(f"{name}: not started — {message}")
        return RunOutcome(spec.name, "", NOT_STARTED, message, ())
    emit(f"{name}: started as {execution_id}")
    # Only now: a run that could not start leaves the last result in place.
    not_cleared: str | None = None
    try:
        await asyncio.to_thread(
            remove_previous_outputs, folder, root=context.settings.output_dir
        )
    except OutputError as refused:
        not_cleared = str(refused)
    return await _finish(
        context, spec, definition, execution_id, folder, secrets, not_cleared
    )


def _refusal_text(refusal: BaseException) -> str:
    if isinstance(refusal, ExistsError):
        # Found only when the import ran: another client saved it meanwhile.
        return (
            f"{refusal} — it was not replaced. Pass --replace to overwrite what "
            "is saved on the server under that name"
        )
    return str(refusal)


def _output_folder(settings: Settings, spec: RunSpec, model: str = "") -> Path:
    """Where the run writes, checked but not touched.

    ``<output_dir>/<run>/``, and for a model ``<output_dir>/<run>/<model>/``.
    Refused when a name is not a plain folder name, or when a folder is a
    symbolic link: the files would land, and the last run's files would be
    removed, somewhere else.
    """
    run_folder = settings.output_dir / spec.name
    if run_folder.parent != settings.output_dir:
        raise SettingsError(
            f"{settings.path}: the run name {spec.name!r} is not a plain folder name"
        )
    if model and not RUN_NAME.fullmatch(model):
        # Checked when the list is loaded; again here, where the folder is made.
        raise SettingsError(
            f"{settings.path}: the model name {model!r} is not a plain folder name"
        )
    folder = run_folder / model if model else run_folder
    if folder.is_symlink() or run_folder.is_symlink():
        raise SettingsError(
            f"{folder} is, or is below, a symbolic link — output is only written "
            "into a real folder; remove the link or choose another output_dir"
        )
    if folder.exists() and not folder.is_dir():
        raise SettingsError(f"{folder} is a file — the run needs it as a folder")
    return folder


def _definitions(spec: RunSpec, model: str = "") -> tuple[Definition, list[Definition]]:
    """The run's definition and the crews its tool settings go into.

    For a model, each under the model's own name (``models.for_model``): two
    models never share a saved crew or flow.
    """
    definition = load_definition(spec.definition)
    crews = (
        [definition]
        if definition.kind == "crew"
        else [load_definition(path) for path in spec.crews]
    )
    if not model:
        return definition, crews
    return for_model(definition, model), [for_model(crew, model) for crew in crews]


def _refuse_untrusted(
    context: _Context, spec: RunSpec, crews: Sequence[Definition]
) -> None:
    """Stop here, before a reference is read, what only a trusted file may do."""
    blocking = [
        problem.message
        for problem in trust_problems(
            spec, crews, context.resolver, trust=context.trust
        )
        if problem.blocking
    ]
    if blocking:
        raise _Refused("; ".join(blocking))


def _resolved(
    spec: RunSpec, resolver: Resolver
) -> tuple[dict[str, dict[str, Any]], dict[str, Any], tuple[str, ...]]:
    """The run's tool settings and inputs with every reference filled in, and
    the values among them that must never be shown or written."""
    overlays = resolver.resolve(spec.tool_configs)
    inputs = resolver.resolve(spec.inputs)
    # What came from ${secret:} and ${env:} (an environment variable is where a
    # CI job keeps its credentials), plus whatever sits under a key that names
    # a credential, however it got there.
    values: list[str] = sorted(resolver.sensitive_values())
    _under_secret_keys({"tool_configs": overlays, "inputs": inputs}, values)
    return overlays, inputs, _needles(values)


def _under_secret_keys(value: Any, found: list[str]) -> None:
    """Collect the texts stored under a key that names a credential, however
    they got there (typed in, a variable, a file)."""
    if isinstance(value, Mapping):
        for key, item in value.items():
            if isinstance(item, str) and is_secret_key(str(key)):
                found.append(item)
            else:
                _under_secret_keys(item, found)
    elif isinstance(value, (list, tuple)):
        for item in value:
            _under_secret_keys(item, found)


async def _refuse_unasked_changes(
    context: _Context, definition: Definition, crews: Sequence[Definition]
) -> None:
    """Everything that would change the server unasked, found before any write.

    All names are looked up in one go, and the tools are checked before the
    first crew is saved: a refusal halfway would leave the crews imported so far
    on the server with nothing to run them.
    """
    client = context.client
    if not context.replace:
        flow = definition.name if definition.kind == "flow" else None
        existing = await client.find_existing(
            crews=[crew.name for crew in crews], flow=flow
        )
        if existing:
            raise _Refused(
                f"{', '.join(existing)} already saved on the server — nothing "
                "was changed. Pass --replace to overwrite what is saved there "
                "under that name"
            )
    if context.remote and not context.enable_tools:
        missing = await client.missing_tools(_tool_ids(crews))
        if missing:
            raise _Refused(
                "the run needs tool(s) that are not enabled on the server: "
                f"{', '.join(_tool_label(tool) for tool in missing)} — nothing "
                "was changed. Pass --enable-tools to switch them on for the "
                "whole workspace (needs an admin), or enable them in the UI"
            )


def _tool_ids(crews: Sequence[Definition]) -> list[str]:
    needed: list[str] = []
    for crew in crews:
        needed.extend(tool for tool in required_tool_ids(crew) if tool not in needed)
    return needed


def _tool_label(tool: str) -> str:
    title = TOOL_TITLES.get(str(tool))
    return f"{title!r} ({tool})" if title else str(tool)


async def _start(
    context: _Context,
    spec: RunSpec,
    definition: Definition,
    crews: Sequence[Definition],
    inputs: Mapping[str, Any],
) -> str:
    """Import the run's definition with its values in place and start it."""
    client, emit = context.client, context.emit
    name = label(spec.name, context.model)
    model = spec.model or context.settings.model or None
    needed = _tool_ids(crews)
    if needed:
        enabled = await client.ensure_tools(needed)
        if enabled:
            emit(f"{name}: enabled tool(s) {', '.join(enabled)} for this workspace")
    imported_crews: list[ImportedCrew] = []
    for crew in crews:
        imported_crews.append(await client.import_crew(crew, replace=context.replace))
        emit(f"{name}: imported crew {imported_crews[-1].name!r}")
    if definition.kind == "crew":
        return await client.run_crew(
            imported_crews[0].crew_id, inputs=inputs, model=model
        )
    # The flow file names its crews without the model.
    links = flow_links(imported_crews, context.model) if context.model else None
    flow_id = await client.import_flow(
        definition, links or imported_crews, replace=context.replace
    )
    emit(f"{name}: imported flow {definition.name!r}")
    return await client.run_flow(flow_id, inputs=inputs, model=model)


async def _finish(
    context: _Context,
    spec: RunSpec,
    definition: Definition,
    execution_id: str,
    folder: Path,
    own: Sequence[str],
    not_cleared: str | None,
) -> RunOutcome:
    """Wait for the run, write its output, and say how it ended."""
    emit, client = context.emit, context.client
    name = label(spec.name, context.model)
    seen: list[str] = []

    def on_status(status: str) -> None:
        if not seen or seen[-1] != status:
            seen.append(status)
            emit(f"{name}: {status}")

    record: dict[str, Any] = {}
    status = ERROR
    error: str | None = None
    try:
        record = await client.wait(
            execution_id,
            poll_seconds=_POLL_SECONDS,
            timeout_seconds=spec.timeout_minutes * 60.0,
            auto_approve=spec.auto_approve,
            on_status=on_status,
        )
        status = str(record.get("status") or ERROR).upper()
        if status != COMPLETED:
            error = str(record.get("error") or "the run did not complete")
    except asyncio.CancelledError:
        outcome = await _stop_on_interrupt(context, spec, execution_id)
        if context.interrupted is not None:
            await context.interrupted(outcome)
        raise
    except ApprovalRequired:
        # The run is left as it is: on a deployed server it can be approved there.
        status = WAITING_FOR_APPROVAL
        error = "the flow reached an approval gate — " + (
            "approve it in the UI, or set auto_approve: true for this run"
            if context.remote
            else "set auto_approve: true for this run to pass gates unattended "
            "(an in-process run ends with this command)"
        )
    except (TimeoutError, asyncio.TimeoutError) as late:
        # The client asked the server to stop the run and says what came of it.
        status = TIMED_OUT
        detail = str(late).strip()
        error = (
            f"not finished after {spec.timeout_minutes} minutes"
            + (f" ({detail})" if detail else "")
            + " — raise timeout_minutes for this run"
        )
    except (KasalError, TransportError) as failure:
        error = f"lost contact with the run: {failure}"

    # The sign-in can have been renewed while waiting: read the list now.
    secrets = _needles((*context.secrets, *own))
    files: tuple[Path, ...] = ()
    # What this command could not read or write (ERROR), and what the run's own
    # tools reported (FAILED): either way a completed run is not a done one.
    own_failures: list[str] = []
    tool_failures: list[str] = []
    metrics = None
    flagged: tuple[tuple[str, ...], tuple[str, ...]] = ((), ())
    if not_cleared is not None:
        own_failures.append(
            "the output was not written: the files of the last run could not "
            f"be removed first ({not_cleared})"
        )
    else:
        read = await _read_run(client, execution_id, record)
        if read.failure:
            own_failures.append(read.failure)
        if read.record:
            metrics = run_metrics(
                read.record.get("result"), trace_tool_answers(read.traces)[0]
            )
            try:
                written = await asyncio.to_thread(
                    write_run_outputs,
                    folder,
                    execution=read.record,
                    history=read.history,
                    traces=read.traces,
                    secrets=secrets,
                )
            except OutputError as refused:
                own_failures.append(f"the output was not written: {refused}")
            else:
                files = tuple(written.files)
                flagged = (written.tool_warnings, written.degraded)
                for warning in written.tool_warnings:
                    emit(f"warning: {name}: {warning}")
                if written.tool_errors or written.skipped or written.degraded:
                    tool_failures.append(_why_not_done(written))
    if status == COMPLETED and (own_failures or tool_failures):
        status = ERROR if own_failures else FAILED
    problems = tool_failures + own_failures
    if problems:
        error = "; ".join(([error] if error else []) + problems)
    if error is not None:
        error = str(scrub(error, secrets)) + _log_hint(context.settings, definition)
        emit(f"{name}: {status} — {error}")
    else:
        emit(f"{name}: {status} — {len(files)} file(s) in {folder}")
    return RunOutcome(
        spec.name,
        execution_id,
        status,
        error,
        files,
        metrics=metrics,
        warnings=flagged[0],
        degraded=flagged[1],
    )


def _why_not_done(written: WrittenOutputs) -> str:
    """Why a run that completed still counts as failed."""
    reasons: list[str] = []
    if written.tool_errors:
        more = len(written.tool_errors) - 1
        reasons.append(
            f"the run completed but a tool reported an error: {written.tool_errors[0]}"
            + (f" (and {more} more, see result.json)" if more else "")
        )
    if written.skipped:
        reasons.append(
            f"{len(written.skipped)} file(s) were not written because they "
            f"contain a credential: {', '.join(written.skipped)} — a tool echoed "
            "a value it was given; do not use the remaining files as a complete "
            "result"
        )
    if written.degraded:
        reasons.append(
            degraded_reason(written.degraded, written.tool_warnings, written.withheld)
        )
    return "; ".join(reasons)


async def _stop_on_interrupt(
    context: _Context, spec: RunSpec, execution_id: str
) -> RunOutcome:
    """Ask the server to stop the run this command will no longer wait for.

    Returns how the run was left, for the summary of a model list: the files
    the last command wrote for it were removed when it started.
    """
    name = label(spec.name, context.model)
    context.emit(f"{name}: interrupted — asking Kasal to stop {execution_id}")

    def left(status: str, error: str) -> RunOutcome:
        return RunOutcome(
            spec.name, execution_id, status, error, (), model=context.model
        )

    try:
        answer = await context.client.stop(execution_id)
    except (KasalError, TransportError, OSError):
        context.emit(
            f"{name}: the stop request did not get through; if the run is on "
            f"a server, stop {execution_id} there"
        )
        return left(
            ERROR,
            "the command was interrupted and the stop request did not get "
            "through — the run may still be running; no output was written",
        )
    state = answer.get("status") if isinstance(answer, Mapping) else None
    context.emit(
        f"{name}: stop requested" + (f" (the run is {state})" if state else "")
    )
    return left(
        STOPPED,
        "the command was interrupted (Ctrl-C or SIGTERM) and the run was asked "
        "to stop; no output was written",
    )


@dataclass(frozen=True)
class _RunData:
    """What was read back about a run, and what could not be."""

    record: Mapping[str, Any]
    history: Sequence[Mapping[str, Any]]
    traces: Sequence[Mapping[str, Any]]
    failure: str | None


async def _read_run(
    client: KasalClient, execution_id: str, record: Mapping[str, Any]
) -> _RunData:
    """The run's record, stored results and traces, each read on its own.

    One that cannot be read is named: the files written from the rest are then
    incomplete (no stored result means no ``pipeline_config.json`` and no
    metric views), and the run must not be reported as done.
    """
    history: list[dict[str, Any]] = []
    traces: list[dict[str, Any]] = []
    unread: list[str] = []
    if not record:
        try:
            record = await client.execution(execution_id)
        except (KasalError, TransportError) as failure:
            unread.append(f"the run's record ({failure})")
    try:
        history = await client.history(execution_id)
    except (KasalError, TransportError) as failure:
        unread.append(f"its stored results ({failure})")
    try:
        traces = await client.traces(execution_id)
    except (KasalError, TransportError) as failure:
        unread.append(f"its traces ({failure})")
    failure_text = (
        "could not read back "
        + ", ".join(unread)
        + " — the files written for this run are incomplete"
        if unread
        else None
    )
    return _RunData(record, history, traces, failure_text)


def _log_hint(settings: Settings, definition: Definition) -> str:
    """Where the cause of a failed in-process run is written.

    The run's own error is often only "Failed to prepare crew"; the reason (no
    credentials for the model, a tool that could not be built) is in the log
    the app writes for that kind of run.
    """
    if settings.server.url:
        return ""
    log = "flow.log" if definition.kind == "flow" else "crew.log"
    return f" (details: {settings.server.data_dir / 'logs' / log})"
