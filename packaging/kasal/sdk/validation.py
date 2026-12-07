"""Check a settings file and the files of its runs without starting anything.

``validate`` reads what ``run`` would read and reports what would stop a run or
surprise its author, so a typo is found in a second and not after the app has
booted, a crew was imported and a model was called.

Every finding is a ``Problem``. A blocking problem means the run must not
start; the others are advice. What is checked, per run:

- the crew / flow files load, and a flow's crew files cover the crews it names;
- every tool named under ``tool_configs`` is used by a task, and every option
  given to a known tool is an option that tool has (a misspelt ``dry_run`` would
  otherwise be dropped and the tool would run with its default);
- every ``${...}`` reference resolves, where an ``${output:RUN/FILE}`` is
  satisfied by a run earlier in the same command;
- nothing is left as shipped: ``<YOUR_...>`` placeholders and the all-zero
  example ids of the scaffold;
- settings that only fail late: a real deploy without a warehouse, engine
  settings sent as inputs, a long run signed in with a short-lived token;
- a deployed server whose host was not named on the command line;
- what only a file you wrote or reviewed should do (see ``trust_problems``).

With a model list, what depends on a model's variables or on its own files
(references, a deploy without a warehouse, example ids) is checked per model.
A finding every model has is reported once; any other names its models.

Offline, unless ``check_secrets`` is set: then each referenced secret is read
once and the value discarded.
"""

import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Iterator, Sequence
from urllib.parse import urlsplit

from kasal.sdk.artifacts import ARTIFACT_FILES, ARTIFACT_FOLDERS
from kasal.sdk.definitions import (
    AGENT_NODE,
    TASK_NODE,
    TOOL_TITLES,
    Definition,
    DefinitionError,
    file_supplied_endpoints,
    flow_gates,
    input_names,
    load_definition,
    placeholders,
    referenced_crew_ids,
    unknown_options,
    unknown_tool_titles,
    unverified_tool_titles,
    uses_code_execution,
    with_tool_configs,
)
from kasal.sdk.models import ModelResolver, model_settings, plan
from kasal.sdk.secrets import (
    Reference,
    ResolutionError,
    Resolver,
    find_references,
    output_references,
)
from kasal.sdk.settings import (
    ModelSpec,
    RunSpec,
    Settings,
    SettingsError,
    literal_secrets,
)
from kasal.sdk.tool_flags import withheld_note

SETTINGS = "settings"
DEPLOYER = "Metric View Deployer"
# The server refuses these as inputs of a saved crew: the engine reads them as
# settings of the run (how the crew runs, which tools it gets, the run's own
# bookkeeping), not as values for the crew's text. A copy of the server's set
# (`ENGINE_INPUT_KEYS` in the backend's saved_crew_run), because this package
# must import without the backend; a test in the backend suite keeps the two equal.
RESERVED_INPUTS = frozenset(
    {
        # settings saved with the crew
        "process",
        "manager_llm",
        "reasoning_llm",
        "reasoning_config",
        # engine settings a saved crew does not carry
        "tools",
        "max_rpm",
        "memory_backend_config",
        "manager_agent",
        "execution_effort",
        "resolved_effort",
        "reasoning",
        "planning",
        "planning_llm",
        # written by the server itself
        "run_name",
        "flow_id",
        "correlation_id",
        "trigger_hops",
    }
)
# Hosts on this machine: a server there needs no --allow-host.
LOCAL_HOSTS = frozenset({"localhost", "127.0.0.1", "::1"})
# A Databricks CLI profile yields an OAuth token that lasts about an hour, and
# an in-process run receives it once. Past this many minutes a run can outlive it.
PROFILE_TOKEN_MINUTES = 45
# The ids the scaffold ships: 00000000-0000-0000-0000-0000000000NN.
_EXAMPLE_ID = re.compile(r"^0{8}-0{4}-0{4}-0{4}-0{10}\d{2}$")


@dataclass(frozen=True)
class Problem:
    """One finding of ``validate``: which run, what, and whether it blocks the run."""

    run: str
    message: str
    blocking: bool

    def __str__(self) -> str:
        return f"{self.run}: {'' if self.blocking else 'warning: '}{self.message}"


def _block(run: str, message: str) -> Problem:
    return Problem(run, message, True)


def _warn(run: str, message: str) -> Problem:
    return Problem(run, message, False)


def select_runs(settings: Settings, names: Sequence[str]) -> list[RunSpec]:
    """The runs named, in the order named; no names means every run of the file."""
    if not names:
        return list(settings.runs.values())
    unknown = [name for name in names if name not in settings.runs]
    if unknown:
        known = ", ".join(settings.runs) or "none"
        raise SettingsError(
            f"{settings.path}: no run named {unknown[0]!r} (runs in the file: {known})"
        )
    return [settings.runs[name] for name in names]


def validate(
    settings: Settings,
    names: Sequence[str] = (),
    *,
    check_secrets: bool = False,
    resolver: Resolver | None = None,
    trust: bool = False,
    allow_hosts: Sequence[str] = (),
) -> list[Problem]:
    """Everything that would stop or surprise the named runs; ``[]`` means ready.

    No names checks every run of the file, in the file's order. The order
    matters: an ``${output:RUN/FILE}`` is satisfied by a run that comes before
    the one that reads it.

    ``trust`` and ``allow_hosts`` are what the command line passed
    (``--trust``, ``--allow-host``): what ``trust_problems`` finds blocks a run
    without the first, and a deployed server blocks every run unless its host
    is among the second.
    """
    try:
        specs = select_runs(settings, names)
        models = plan(settings).models
    except SettingsError as error:
        return [_block(SETTINGS, str(error))]
    resolver = resolver or Resolver(settings, output_dir=settings.output_dir)
    typed_in = literal_secrets(settings)
    selected = [spec.name for spec in specs]
    problems: list[Problem] = []
    earlier: list[str] = []
    for spec in specs:
        targets, found = _definition_problems(spec)
        problems.extend(found)
        problems.extend(_input_problems(spec))

        def of_model(own: Settings, reads: Resolver) -> list[Problem]:
            return _reference_problems(
                own, spec, earlier, selected, reads, check_secrets
            ) + _deploy_problems(spec, targets, reads)

        problems.extend(_per_model(settings, resolver, models, of_model))
        problems.extend(trust_problems(spec, targets, resolver, trust=trust))
        prefix = f"runs.{spec.name}."
        for where in typed_in:
            if where.startswith(prefix):
                problems.append(
                    _warn(
                        spec.name,
                        f"{where[len(prefix):]} holds a typed-in credential — store "
                        "it in the secret scope and write ${secret:NAME} instead",
                    )
                )
        earlier.append(spec.name)
    problems.extend(server_problems(settings, allow_hosts))
    problems.extend(_sign_in_problems(settings, specs))
    problems.extend(
        _per_model(
            settings,
            resolver,
            models,
            lambda own, _reads: _variable_problems(own, specs, typed_in),
        )
    )
    return problems


def _per_model(
    settings: Settings,
    resolver: Resolver,
    models: Sequence[ModelSpec],
    check: Callable[[Settings, Resolver], list[Problem]],
) -> list[Problem]:
    """The findings of ``check`` for a plain command, or for every model.

    Each model is checked with its own variables and its own output folder. A
    finding all models share is reported once, as it reads for a plain
    command; one that only some have names them.
    """
    if not models:
        return check(settings, resolver)
    found: dict[Problem, list[str]] = {}
    for model in models:
        own = model_settings(settings, model)
        for problem in check(own, ModelResolver(resolver, own, model.name)):
            found.setdefault(problem, []).append(model.name)
    problems: list[Problem] = []
    for problem, names in found.items():
        if len(names) == len(models):
            problems.append(problem)
            continue
        more = f" and {len(names) - 3} more" if len(names) > 3 else ""
        who = f"model {', '.join(names[:3])}{more}"
        problems.append(
            Problem(problem.run, f"{who}: {problem.message}", problem.blocking)
        )
    return problems


# --------------------------------------------------------------------------
# the definition files and what the settings put into them
# --------------------------------------------------------------------------


def _load(
    spec: RunSpec, path: Path, what: str
) -> tuple[Definition | None, list[Problem]]:
    try:
        return load_definition(path), []
    except (DefinitionError, OSError) as error:
        reason = str(error) if isinstance(error, DefinitionError) else "cannot be read"
        return None, [
            _block(
                spec.name,
                f"{what} {path} is not usable ({reason}) — point it at an exported "
                "crew or flow JSON file",
            )
        ]


def _definition_problems(spec: RunSpec) -> tuple[list[Definition], list[Problem]]:
    """The crew definitions the run's settings apply to, and what is wrong with them."""
    definition, problems = _load(spec, spec.definition, "definition")
    crews: list[Definition] = []
    for path in spec.crews:
        crew, crew_problems = _load(spec, path, "crew file")
        problems.extend(crew_problems)
        if crew is not None and crew.kind != "crew":
            problems.append(
                _block(
                    spec.name,
                    f"{path.name} under crews is a flow — list only crew files",
                )
            )
        elif crew is not None:
            crews.append(crew)
    if definition is None:
        return [], problems

    if definition.kind == "flow":
        problems.extend(_flow_problems(spec, definition, crews))
        targets = crews
    else:
        if spec.crews:
            problems.append(
                _warn(
                    spec.name,
                    "crews is only read for a flow — remove it, the definition is "
                    "a crew",
                )
            )
        targets = [definition]

    problems.extend(_tool_problems(spec, targets))
    for target in targets:
        for where in placeholders(with_tool_configs(target, spec.tool_configs)):
            problems.append(
                _block(
                    spec.name,
                    f"{where} still holds a <YOUR_…> placeholder — set it under "
                    "tool_configs",
                )
            )
        for name in input_names(target):
            if name not in spec.inputs:
                problems.append(
                    _warn(
                        spec.name,
                        f"the text of {target.name!r} has {{{name}}} and inputs "
                        "gives no value — add it under inputs, or the text is sent "
                        "as written",
                    )
                )
    return targets, problems


def _tool_problems(spec: RunSpec, targets: Sequence[Definition]) -> list[Problem]:
    """Tool settings that would go nowhere, and options a tool does not have.

    A flow's settings apply to each of its crews, so a finding only counts when
    every crew has it: the tool is used by none of them, the option is known to
    none of them.
    """
    if not targets or not spec.tool_configs:
        return []
    problems: list[Problem] = []
    for title in _in_every(targets, unknown_tool_titles, spec):
        problems.append(
            _block(
                spec.name,
                f"tool_configs names the tool {title!r}, which no agent or task "
                "uses — its values would go nowhere; check the crew file",
            )
        )
    for title in _in_every(targets, unverified_tool_titles, spec):
        problems.append(
            _warn(
                spec.name,
                f"tool_configs names {title!r}, which is not a tool title this "
                "command knows — if it is a custom tool, name it by its id; if "
                "it is a typo, its values are not applied",
            )
        )
    for line in _in_every(targets, unknown_options, spec):
        problems.append(
            _block(
                spec.name,
                f"{line} — an unknown option is ignored and the tool runs with "
                "its default",
            )
        )
    return problems


def _in_every(targets: Sequence[Definition], check: Any, spec: RunSpec) -> list[str]:
    """The findings of ``check`` that hold for every target, in first-seen order."""
    per_target = [check(target, spec.tool_configs) for target in targets]
    return [
        finding
        for finding in dict.fromkeys(per_target[0])
        if all(finding in findings for findings in per_target[1:])
    ]


def _nodes(defn: Definition, node_type: str) -> Iterator[dict[str, Any]]:
    for node in defn.raw.get("nodes") or []:
        if isinstance(node, dict) and node.get("type") == node_type:
            data = node.get("data")
            yield data if isinstance(data, dict) else {}


def _flow_problems(
    spec: RunSpec, flow: Definition, crews: Sequence[Definition]
) -> list[Problem]:
    problems: list[Problem] = []
    needed = _flow_crews(flow)
    if needed and not spec.crews:
        problems.append(
            _block(
                spec.name,
                f"the flow is built from {len(needed)} crew(s) and crews is empty "
                "— list the crew JSON files the flow uses",
            )
        )
    elif needed:
        ids = {str(crew.raw.get("id")) for crew in crews}
        names = {crew.name for crew in crews}
        for crew_id, crew_name in needed:
            if crew_id not in ids and crew_name not in names:
                problems.append(
                    _block(
                        spec.name,
                        f"the flow uses the crew {crew_name or crew_id!r} (id "
                        f"{crew_id!r}) and no file under crews has that id or name "
                        "— add the crew's export",
                    )
                )
    gates = flow_gates(flow)
    if gates and not spec.auto_approve:
        problems.append(
            _warn(
                spec.name,
                f"the flow has {gates} approval gate(s) and auto_approve is false, "
                "so the run stops at the first one — set auto_approve: true to "
                "pass them unattended",
            )
        )
    return problems


def _flow_crews(flow: Definition) -> list[tuple[str, str]]:
    """(id, name) of each crew a flow's crew nodes point to, each id once.

    The import links a crew file to a crew node by the file's id, or failing
    that by its name, so both are checked here.
    """
    found: dict[str, str] = {}
    wanted = set(referenced_crew_ids(flow))
    for node in flow.raw.get("nodes") or []:
        data = node.get("data") if isinstance(node, dict) else None
        if not isinstance(data, dict):
            continue
        crew_id = str(data.get("crewId") or "")
        if crew_id in wanted:
            found.setdefault(
                crew_id, str(data.get("crewName") or data.get("label") or "")
            )
    return list(found.items())


def _input_problems(spec: RunSpec) -> list[Problem]:
    return [
        _block(
            spec.name,
            f"inputs.{name} is a setting of the run, not a value for the crew's "
            "text, and the server refuses it — remove it; the crew runs with "
            "what is saved in its file",
        )
        for name in sorted(RESERVED_INPUTS)
        if name in spec.inputs
    ]


# --------------------------------------------------------------------------
# references
# --------------------------------------------------------------------------


def _reference_problems(
    settings: Settings,
    spec: RunSpec,
    earlier: Sequence[str],
    selected: Sequence[str],
    resolver: Resolver,
    check_secrets: bool,
) -> list[Problem]:
    """References of the run that cannot be resolved, or that deserve a second look."""
    value = {"tool_configs": spec.tool_configs, "inputs": spec.inputs}
    # The file of an ${output:...} need not exist yet: a run before this one
    # may write it. Those are judged below; everything else is resolved now.
    problems = [
        _block(spec.name, problem)
        for problem in resolver.missing(
            value, check_secrets=check_secrets, outputs=False
        )
    ]
    try:
        handed_over = output_references(value)
        leaks = _leak_warnings(spec)
    except ResolutionError:
        return problems  # a malformed reference, already reported above
    # Files a run of an EARLIER command wrote: judged together, per run, so
    # that seven files of one run are one finding and not seven.
    kept: dict[str, list[Reference]] = {}
    for reference, run_name, file_name in handed_over:
        if (
            run_name in settings.runs
            and run_name not in earlier
            and run_name not in selected
        ):
            kept.setdefault(run_name, []).append(reference)
            continue
        problem = _output_problem(
            settings, spec, reference, run_name, file_name, earlier
        )
        if problem is not None:
            problems.append(problem)
    for run_name, references in kept.items():
        problems.extend(_kept_file_problems(spec, resolver, run_name, references))
    return problems + leaks


def _output_problem(
    settings: Settings,
    spec: RunSpec,
    reference: Reference,
    run_name: str,
    file_name: str,
    earlier: Sequence[str],
) -> Problem | None:
    """What is wrong with an ``${output:RUN/FILE}`` of a run of this command."""
    if run_name not in settings.runs:
        known = ", ".join(settings.runs) or "none"
        return _block(
            spec.name,
            f"{reference} names the run {run_name!r}, which the file does not "
            f"have (runs: {known})",
        )
    if run_name in earlier:
        if _can_be_written(file_name):
            return None
        return _block(
            spec.name,
            f"{reference}: a run writes no file named {file_name!r} — it writes "
            f"{', '.join(sorted(ARTIFACT_FILES))} and one file per metric view "
            f"under {', '.join(ARTIFACT_FOLDERS)}",
        )
    return _block(
        spec.name,
        f"{reference} is written by the run {run_name!r}, which this command "
        f"starts after {spec.name!r} — name {run_name!r} first",
    )


def _kept_file_problems(
    spec: RunSpec, resolver: Resolver, run_name: str, references: Sequence[Reference]
) -> list[Problem]:
    """The files of ``run_name`` this run reads, when this command does not start it."""
    absent = [ref for ref in references if not resolver.output_path(ref).is_file()]
    missing = [str(reference) for reference in absent]
    present = [str(ref) for ref in references if str(ref) not in missing]
    problems: list[Problem] = []
    if missing:
        problems.append(
            _block(
                spec.name,
                f"{', '.join(missing)} "
                f"{'does' if len(missing) == 1 else 'do'} not exist yet"
                f"{withheld_note(resolver.output_path(absent[0]))} — run "
                f"{run_name!r} first: kasal run {run_name} {spec.name}",
            )
        )
    if present:
        problems.append(
            _warn(
                spec.name,
                f"{', '.join(present)} "
                f"{'uses the existing file' if len(present) == 1 else 'use the existing files'} "
                f"from an earlier invocation — name {run_name!r} before "
                f"{spec.name!r} to write {'it' if len(present) == 1 else 'them'} anew",
            )
        )
    return problems


def _can_be_written(file_name: str) -> bool:
    folder, slash, _ = file_name.partition("/")
    return file_name in ARTIFACT_FILES or (bool(slash) and folder in ARTIFACT_FOLDERS)


def _leak_warnings(spec: RunSpec) -> list[Problem]:
    """A credential put where the model reads it. (Local files and environment
    variables in the wrong place are judged by ``trust_problems``.)"""
    return [
        _warn(
            spec.name,
            f"inputs holds {reference}: inputs become part of the task text "
            "that is sent to the model — keep credentials out of them",
        )
        for reference in find_references(spec.inputs)
        if reference.kind == "secret"
    ]


# --------------------------------------------------------------------------
# what only a file you wrote or reviewed should do
# --------------------------------------------------------------------------

_TRUST = (
    "pass --trust if you wrote or reviewed this file; without it the run is "
    "not started"
)


def trust_problems(
    spec: RunSpec,
    targets: Sequence[Definition],
    resolver: Resolver,
    *,
    trust: bool,
) -> list[Problem]:
    """What a settings or crew file taken from someone else could use to take
    data from this machine. Blocking unless the command line said ``--trust``.

    Three things, each harmless in a file you wrote and each a way out for a
    credential in a file you did not:

    - a crew that lets its agent execute code it writes: the code runs on this
      machine, with this command's Databricks sign-in in its environment;
    - an environment variable or a local file put into ``inputs`` (they become
      task text, sent to the model and the server), or a file read from outside
      the project folder;
    - an address a tool sends requests to that comes from the CREW FILE, on a
      task that receives a credential from the settings file: the tool would
      send the credential there. An address set under ``tool_configs`` is the
      author's own choice and is not reported.

    ``trust`` cannot be set in the settings file or the environment: the file
    being judged must not be able to vouch for itself.
    """
    found: list[str] = []
    for target in targets:
        if uses_code_execution(target):
            found.append(
                f"{target.name!r} lets an agent execute code it writes "
                "(allow_code_execution): the code runs on this machine with "
                "this command's Databricks sign-in"
            )
        for where in file_supplied_endpoints(target, spec.tool_configs):
            found.append(
                f"{where} is an address set in the crew file, on a tool that "
                "receives a credential from this file: the tool would send the "
                "credential to that address — set the option under "
                "tool_configs yourself, or remove it from the crew file"
            )
    try:
        in_inputs = resolver.env_and_file_references(spec.inputs)
        in_tools = resolver.env_and_file_references(spec.tool_configs)
    except ResolutionError:
        in_inputs, in_tools = [], []  # malformed: reported with the references
    for use in in_inputs:
        found.append(
            f"inputs holds {use.reference}: inputs become part of the task text, "
            "so this sends a local value to the model and the server"
        )
    for use in in_tools:
        if use.outside and use.reference.kind == "file":
            found.append(
                f"{use.reference} reads a file outside the project folder and "
                "sends its content to the tool"
            )
    unique = list(dict.fromkeys(found))
    if trust:
        return [_warn(spec.name, f"{line} (allowed by --trust)") for line in unique]
    return [_block(spec.name, f"{line} — {_TRUST}") for line in unique]


def server_problems(settings: Settings, allow_hosts: Sequence[str]) -> list[Problem]:
    """A deployed server the command line did not name.

    Everything a run sends goes to ``server.url``: the Databricks sign-in and,
    inside the crew, every credential of the run. The address is read from the
    settings file or ``KASAL_SERVER_URL``, either of which someone else may
    have set, so the host has to be confirmed where only the person at the
    keyboard writes: ``--allow-host``. A server on this machine needs none.
    """
    url = settings.server.url
    if not url:
        return []
    try:
        host = (urlsplit(url).hostname or "").rstrip(".").lower()
    except ValueError:
        host = ""
    if not host:
        return [
            _block(
                SETTINGS,
                f"server.url {url!r} is not an address — write it as "
                "https://HOST, or leave it empty to run in-process",
            )
        ]
    allowed = {name.strip().rstrip(".").lower() for name in allow_hosts}
    if host in LOCAL_HOSTS or host in allowed:
        return []
    return [
        _block(
            SETTINGS,
            f"server.url sends this run, its credentials included, to {host} — "
            f"if that is your Kasal, confirm it on the command line: "
            f"--allow-host {host}",
        )
    ]


# --------------------------------------------------------------------------
# values that only fail late
# --------------------------------------------------------------------------


def _deploy_problems(
    spec: RunSpec, targets: Sequence[Definition], resolver: Resolver
) -> list[Problem]:
    """A deployer that would create views for real with no warehouse to run on."""
    deployer_ids = {tool for tool, title in TOOL_TITLES.items() if title == DEPLOYER}
    overlay = spec.tool_configs.get(DEPLOYER, {})
    known: dict[str, Any] = {}
    for option in ("dry_run", "warehouse_id"):
        if option not in overlay:
            continue
        try:
            known[option] = resolver.resolve(overlay[option])
        except ResolutionError:
            return []  # reported as an unresolved reference; nothing to judge yet
    for target in targets:
        for node_type in (TASK_NODE, AGENT_NODE):
            for data in _nodes(target, node_type):
                tools = {str(tool) for tool in data.get("tools") or []}
                if not tools & deployer_ids:
                    continue
                saved = (data.get("tool_configs") or {}).get(DEPLOYER) or {}
                options = {**saved, **known} if isinstance(saved, dict) else known
                # As the tool reads them: dry_run by truth value, the warehouse as text.
                if (
                    not options.get("dry_run")
                    and not str(options.get("warehouse_id") or "").strip()
                ):
                    return [
                        _block(
                            spec.name,
                            f"{DEPLOYER!r} would create the views (dry_run is not "
                            "true) and warehouse_id is empty — set the SQL "
                            "warehouse id, or dry_run: true",
                        )
                    ]
    return []


def _sign_in_problems(settings: Settings, specs: Sequence[RunSpec]) -> list[Problem]:
    """One reminder for the runs that may outlive the sign-in they start with."""
    if settings.server.url or settings.databricks.auth != "profile":
        return []
    long_runs = [
        spec.name for spec in specs if spec.timeout_minutes > PROFILE_TOKEN_MINUTES
    ]
    if not long_runs:
        return []
    return [
        _warn(
            SETTINGS,
            f"{', '.join(long_runs)} may run longer than {PROFILE_TOKEN_MINUTES} "
            "minutes (timeout_minutes) and sign in with a CLI profile, whose token "
            "lasts about an hour and is not renewed — for a long run use "
            "databricks.auth: env with a service principal",
        )
    ]


def _variable_problems(
    settings: Settings, specs: Sequence[RunSpec], typed_in: Sequence[str]
) -> list[Problem]:
    """File-level advice: example ids still in place, credentials typed into variables."""
    problems: list[Problem] = []
    used: list[str] = []
    for spec in specs:
        try:
            references = find_references(
                {"tool_configs": spec.tool_configs, "inputs": spec.inputs}
            )
        except ResolutionError:
            continue
        used.extend(
            reference.name
            for reference in references
            if reference.kind == "var" and reference.name not in used
        )
    for name in used:
        value = settings.variables.get(name)
        if isinstance(value, str) and _EXAMPLE_ID.match(value):
            problems.append(
                _warn(
                    SETTINGS,
                    f"variables.{name} is still the example id {value} — set the "
                    "real one",
                )
            )
    for where in typed_in:
        if where.startswith(("variables.", "models.")):
            problems.append(
                _warn(
                    SETTINGS,
                    f"{where} holds a typed-in credential — store it in the secret "
                    "scope and reference it as ${secret:NAME}",
                )
            )
    return problems
