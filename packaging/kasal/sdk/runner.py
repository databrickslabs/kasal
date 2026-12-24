"""Run the named runs of a settings file, start to finish.

A run is one crew or flow definition plus the values put into its tools. For
each run, in the order asked for:

1. resolve the run's references and merge its ``tool_configs`` into the crew;
2. refuse what must not happen unasked, BEFORE anything is written anywhere:
   a file doing what only a trusted file may, a crew or flow of the same name
   already saved on a deployed server, a tool that is not enabled there;
3. make the tools available, import the definition, start it;
4. wait for the run to end and write what it produced to a staging folder inside
   ``<output_dir>/<run name>/``;
5. only a run that succeeded (below) replaces the outputs of its folder with what
   it produced. Any other run leaves the last successful outputs in place and
   keeps its own files under ``<output_dir>/<run name>/.failed/``
   (``kasal.sdk.staging``). A run that could not start (no sign-in, an unreadable
   secret) changes nothing.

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
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Awaitable, Callable, Iterator, Mapping, Sequence

from kasal.sdk.answers import ImportedCrew
from kasal.sdk.artifacts import OutputError, write_run_outputs
from kasal.sdk.client import KasalClient
from kasal.sdk.dashboard_chain import DASHBOARD_STEPS, chained
from kasal.sdk.dashboard_files import dashboard_info, step_failures
from kasal.sdk.definitions import (
    TOOL_TITLES,
    Definition,
    DefinitionError,
    load_definition,
    required_tool_ids,
    with_tool_configs,
)
from kasal.sdk.errors import ApprovalRequired, ExistsError, KasalError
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
from kasal.sdk.partial_deploy import PartialDashboards
from kasal.sdk.readback import log_hint, read_run, why_not_done
from kasal.sdk.redaction import CREDENTIAL_VARIABLES, environment_secrets, scrub
from kasal.sdk.secrets import (
    ResolutionError,
    Resolver,
    over_redaction_note,
    warns_over_redaction,
)
from kasal.sdk.session import open_client, terminate_cancels
from kasal.sdk.settings import (
    MIN_SECRET_LENGTH,
    RUN_NAME,
    ModelSpec,
    RunSpec,
    Settings,
    SettingsError,
    is_plain_value,
    is_secret_key,
    is_short_secret,
)
from kasal.sdk.staging import (
    FAILED_FOLDER,
    keep_failed,
    prepare_staging,
    publish,
    rebased,
)
from kasal.sdk.summary import Summary
from kasal.sdk.tool_calls import no_tool_call
from kasal.sdk.tool_errors import trace_tool_answers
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
# Extra time the client waits past a run's limit, see _finish.
_WAIT_GRACE_SECONDS = 300.0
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
    # The crews and flows this command saved itself, as (kind, name): a crew and a
    # flow may share a name, and each is a different row on the server. Recorded
    # only after an import that succeeded, and only when the existence check ran
    # (not with --replace, which replaces everything anyway). A later run of the
    # command may reuse or replace them; one saved before the command needs --replace.
    saved_here: set[tuple[str, str]] = field(default_factory=set)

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
    # `dashboard: true` on a deploy run: the dashboard steps follow it.
    names, unchained = chained(settings, names)
    specs = select_runs(settings, names)
    spread = plan(
        settings, models=models, keep_going=keep_going, parallel=parallel, resume=resume
    )
    emit = on_event or (lambda _line: None)
    for note in unchained:
        emit(note)
    resolver = resolver or Resolver(settings, output_dir=settings.output_dir)
    overwrite = (not settings.server.url) if replace is None else replace
    # Databricks credentials this process was started with (a service principal
    # in CI): a server or tool error can quote them like any other.
    short = [
        name
        for name in CREDENTIAL_VARIABLES
        if is_short_secret(os.environ.get(name, ""))
    ]
    if short:
        raise SettingsError(
            f"{settings.path}: {', '.join(short)} is set to a value shorter than "
            f"{MIN_SECRET_LENGTH} characters — a credential that short is almost "
            "always a mistake; unset it or set the whole value"
        )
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

    # A deploy that created part of the views: its dashboard steps still run.
    partial = PartialDashboards(
        emit, lambda model: (contexts[model] if model else context).resolver
    )

    async def one(model: ModelSpec | None, spec: RunSpec) -> RunOutcome:
        own = context if model is None else contexts[model.name]
        return await partial.finished(await _run_one(own, spec))

    outcomes = await fan_out(specs, spread, one, summary, emit, partial.rescue)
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
        for note in _short_notes(context.resolver, overlays, inputs):
            emit(f"warning: {name}: {note}")
        # Outputs read here that are older than a failed run of their folder: told, not blocked.
        for note in context.resolver.take_stale_notes():
            emit(f"warning: {note}")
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
    return await _finish(
        context, spec, definition, execution_id, folder, secrets, crews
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
    credentials = list(_credentials({"tool_configs": overlays, "inputs": inputs}))
    short = [
        where
        for where, text in credentials
        if is_short_secret(text) and not is_plain_value(text)
    ]
    if short:
        raise ResolutionError(
            f"{', '.join(short)}: a credential shorter than {MIN_SECRET_LENGTH} "
            "characters — it could not be hidden in the output, and a value that "
            "short is almost always a mistake; write the whole value, or a "
            "${secret:NAME} reference"
        )
    values: list[str] = sorted(resolver.sensitive_values())
    values.extend(text for _, text in credentials)
    return overlays, inputs, _needles(values)


def _short_notes(resolver: Resolver, overlays: Any, inputs: Any) -> list[str]:
    """Warnings for the credentials of 4 to 7 characters this run uses (see ``validate``)."""
    known = resolver.sensitive_values()
    typed = [
        where
        for where, text in _credentials({"tool_configs": overlays, "inputs": inputs})
        if warns_over_redaction(text) and not is_plain_value(text) and text not in known
    ]
    labels = [*resolver.short_secrets(), *(f"{where} (typed in)" for where in typed)]
    return [over_redaction_note(label) for label in labels]


def _credentials(value: Any, where: str = "") -> Iterator[tuple[str, str]]:
    """Each text stored under a key that names a credential, with where it sits,
    however it got there (typed in, a variable, a file)."""
    if isinstance(value, Mapping):
        for key, item in value.items():
            path = f"{where}.{key}" if where else str(key)
            if isinstance(item, str) and is_secret_key(str(key)):
                yield path, item
            else:
                yield from _credentials(item, path)
    elif isinstance(value, (list, tuple)):
        for index, item in enumerate(value):
            yield from _credentials(item, f"{where}[{index}]")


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
        # What this command saved itself is not "already there": a later run may replace it.
        flow = None
        if (
            definition.kind == "flow"
            and ("flow", definition.name) not in context.saved_here
        ):
            flow = definition.name
        existing = await client.find_existing(
            crews=[
                crew.name
                for crew in crews
                if ("crew", crew.name) not in context.saved_here
            ],
            flow=flow,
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
        replace = context.replace or ("crew", crew.name) in context.saved_here
        imported_crews.append(await client.import_crew(crew, replace=replace))
        if not context.replace:
            context.saved_here.add(("crew", crew.name))
        emit(f"{name}: imported crew {imported_crews[-1].name!r}")
    # The server enforces the same limit the wait below does, so the run is
    # stopped by the server when it is due, not by this command giving up.
    run_timeout = spec.timeout_minutes * 60
    if definition.kind == "crew":
        return await client.run_crew(
            imported_crews[0].crew_id,
            inputs=inputs,
            model=model,
            run_timeout_seconds=run_timeout,
        )
    # The flow file names its crews without the model.
    links = flow_links(imported_crews, context.model) if context.model else None
    replace = context.replace or ("flow", definition.name) in context.saved_here
    flow_id = await client.import_flow(
        definition, links or imported_crews, replace=replace
    )
    if not context.replace:
        context.saved_here.add(("flow", definition.name))
    emit(f"{name}: imported flow {definition.name!r}")
    return await client.run_flow(
        flow_id, inputs=inputs, model=model, run_timeout_seconds=run_timeout
    )


async def _finish(
    context: _Context,
    spec: RunSpec,
    definition: Definition,
    execution_id: str,
    folder: Path,
    own: Sequence[str],
    crews: Sequence[Definition] = (),
) -> RunOutcome:
    """Wait for the run, write its output, and say how it ended.

    The output is first written to the folder's staging area; it replaces the
    last good output only when the run succeeded, else it is kept under
    ``.failed/`` and the last good output stays (``_settle``).
    """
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
            # Longer than the server's own limit: the queue and the build come
            # before the server's clock starts, and the server's timeout message
            # (not this command's) should be what reaches the user.
            timeout_seconds=spec.timeout_minutes * 60.0 + _WAIT_GRACE_SECONDS,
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
    # What this command could not read or write (ERROR), and what the run's own
    # tools reported (FAILED): either way a completed run is not a done one.
    own_failures: list[str] = []
    tool_failures: list[str] = []
    metrics = None
    answers: Sequence[Mapping[str, Any]] = ()
    flagged: tuple[tuple[str, ...], tuple[str, ...]] = ((), ())
    staging: Path | None = None
    written: tuple[Path, ...] = ()
    read = await read_run(client, execution_id, record)
    if read.failure:
        own_failures.append(read.failure)
    if read.record:
        answers = trace_tool_answers(read.traces)[0]
        metrics = run_metrics(read.record.get("result"), answers)
        try:
            staging = await asyncio.to_thread(
                prepare_staging, folder, context.settings.output_dir
            )
            result = await asyncio.to_thread(
                write_run_outputs,
                staging,
                execution=read.record,
                history=read.history,
                traces=read.traces,
                secrets=secrets,
            )
        except OutputError as refused:
            own_failures.append(f"the output was not written: {refused}")
        else:
            written = result.files
            silent, uncalled = no_tool_call(definition, crews, read.traces)
            flagged = ((*result.tool_warnings, *silent), result.degraded)
            for warning in flagged[0]:
                emit(f"warning: {name}: {warning}")
            if result.tool_errors or result.skipped or result.degraded:
                tool_failures.append(why_not_done(result))
            elif uncalled and status == COMPLETED:
                tool_failures.append(uncalled)
            elif spec.name in DASHBOARD_STEPS and status == COMPLETED:
                tool_failures += step_failures(
                    required_tool_ids(definition),
                    [path.name for path in written],
                    read.record.get("result"),
                )
    if status == COMPLETED and (own_failures or tool_failures):
        status = ERROR if own_failures else FAILED
    if status == COMPLETED and staging is None:
        status = ERROR
        own_failures.append("nothing was written for the run")
    files, settle_failure = _settle(
        staging,
        written,
        folder,
        context.settings.output_dir,
        succeeded=status == COMPLETED,
    )
    if settle_failure is not None:
        own_failures.append(settle_failure)
        status = ERROR
    problems = tool_failures + own_failures
    if problems:
        error = "; ".join(([error] if error else []) + problems)
    dashboard = None
    if read.record:
        dashboard = dashboard_info(read.record.get("result"), answers, files)
    if error is not None:
        error = str(scrub(error, secrets)) + log_hint(context.settings, definition)
        emit(f"{name}: {status} — {error}")
    else:
        emit(f"{name}: {status} — {len(files)} file(s) in {folder}")
    if status != COMPLETED:
        failed = folder / FAILED_FOLDER
        emit(
            f"{name}: {folder} keeps the outputs of its last successful run, if any"
            + (f"; this run's files are in {failed}" if files else "")
        )
    if dashboard is not None:
        emit(f"{name}: {dashboard.line()}")
    return RunOutcome(
        spec.name,
        execution_id,
        status,
        error,
        files,
        metrics=metrics,
        warnings=flagged[0],
        degraded=flagged[1],
        dashboard=dashboard,
    )


def _settle(
    staging: Path | None,
    written: Sequence[Path],
    folder: Path,
    root: Path,
    *,
    succeeded: bool,
) -> tuple[tuple[Path, ...], str | None]:
    """Make a run's files the outputs of its folder when it succeeded, else keep
    them under ``<folder>/.failed/`` and leave the last good outputs in place.

    Returns where the files are now, and what could not be done with them (an
    ``OutputError`` text; the files then stay in staging or in ``.failed/``).
    """
    failures: list[str] = []
    if succeeded and staging is not None:
        try:
            publish(staging, folder, root)
        except OutputError as refused:
            failures.append(f"the output was not written: {refused}")
        else:
            return rebased(written, staging, folder), None
    try:
        target = keep_failed(staging, folder)
    except OutputError as refused:
        return (), "; ".join([*failures, str(refused)])
    files = rebased(written, staging, target) if staging is not None else ()
    return files, ("; ".join(failures) if failures else None)


async def _stop_on_interrupt(
    context: _Context, spec: RunSpec, execution_id: str
) -> RunOutcome:
    """Ask the server to stop the run this command will no longer wait for.

    Returns how the run was left, for the summary of a model list. Nothing was
    written for the run: the outputs of the last successful run stay in place.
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
