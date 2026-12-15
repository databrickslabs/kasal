"""The AI/BI dashboard as part of the migration: the runs that follow a deploy.

In the product, importing a Power BI report builds the metric views and the
dashboard in one action. Headless, the deploy run of ``kasal.yml`` says the
same with ``dashboard: true``: when the command deploys for real, the three
dashboard steps run right after it, in the same command::

    dashboard_report    tool 78: the report's pages and visuals
                        -> report_references.json
    dashboard_mapping   tool 94: each visual onto the views the deploy created
                        (deploy/deployed_views.json) -> visual_mappings.json
    dashboard_publish   tool 95: the Lakeview dashboard, created and published
                        -> dashboard.json, coverage.md

Each step is an ordinary run of the file: its crew, its ``tool_configs``, its
``${output:...}`` hand-over, its own folder. ``chained`` only decides that the
command names them; a step the command line already names is not added twice.

**A dry run builds no dashboard.** A deploy with ``dry_run: true`` creates no
view, so there is nothing to draw from: the steps are not added, and the
command says so in one line. That is the scaffold's default, so a fresh
project's ``kasal run config generate deploy`` changes nothing in Databricks.

**Approvals.** The steps are crews, which have no approval gate. Whoever wants
to review the report reading and the mapping before the dashboard is made sets
``dashboard: false`` and runs the ``dashboard`` flow, whose gates follow its
``auto_approve`` as for every flow (``false``: the run stops at the first gate).
A step whose ``definition`` is changed to a flow with gates follows its own
``auto_approve`` the same way: nothing is approved that the file did not say.
"""

from __future__ import annotations

from typing import Any, Sequence

from kasal.sdk.definitions import DefinitionError, load_definition
from kasal.sdk.problems import Problem, block, warn
from kasal.sdk.secrets import ResolutionError, Resolver
from kasal.sdk.settings import RunSpec, Settings

__all__ = [
    "CREATOR",
    "DASHBOARD_STEPS",
    "DEPLOYER",
    "chain_problems",
    "chained",
    "deploys_for_real",
]

#: The runs ``dashboard: true`` adds after the deploy, in this order.
DASHBOARD_STEPS: tuple[str, ...] = (
    "dashboard_report",
    "dashboard_mapping",
    "dashboard_publish",
)
DEPLOYER = "Metric View Deployer"
CREATOR = "Databricks Dashboard Creator"


def _saved_dry_run(spec: RunSpec) -> Any:
    """``dry_run`` as the crew file saves it for the deployer, when it does."""
    try:
        definition = load_definition(spec.definition)
    except (DefinitionError, OSError):
        return None
    for node in definition.raw.get("nodes") or []:
        data = node.get("data") if isinstance(node, dict) else None
        configs = data.get("tool_configs") if isinstance(data, dict) else None
        saved = configs.get(DEPLOYER) if isinstance(configs, dict) else None
        if isinstance(saved, dict) and "dry_run" in saved:
            return saved["dry_run"]
    return None


def deploys_for_real(spec: RunSpec, resolver: Resolver) -> bool:
    """Whether the run's deployer creates views (its ``dry_run`` is not true).

    Read as the tool reads it, by truth value; the run's setting wins over the
    crew file's. A reference that cannot be resolved yet counts as a real
    deploy: the run itself reports the reference.
    """
    overlay = spec.tool_configs.get(DEPLOYER) or {}
    value = overlay["dry_run"] if "dry_run" in overlay else _saved_dry_run(spec)
    if isinstance(value, str):
        try:
            value = resolver.resolve(value)
        except ResolutionError:
            return True
        if isinstance(value, str):
            value = value.strip().lower() not in ("", "false", "0", "no")
    return not bool(value)


def chained(
    settings: Settings, names: Sequence[str], resolver: Resolver | None = None
) -> tuple[list[str], list[str]]:
    """The runs a command executes, and a line for each dashboard left out.

    ``names`` as given, with the dashboard steps the file has inserted after
    each run that says ``dashboard: true`` and deploys for real. A step that
    is named later on the command line, or that the file does not have, is not
    added (``chain_problems`` reports the second). No names (``kasal validate``
    of every run) stays no names: every run of the file is checked anyway.
    """
    if not names:
        return [], []
    resolver = resolver or Resolver(settings, output_dir=settings.output_dir)
    result: list[str] = []
    notes: list[str] = []
    for index, name in enumerate(names):
        result.append(name)
        spec = settings.runs.get(name)
        if spec is None or not spec.dashboard:
            continue
        if not deploys_for_real(spec, resolver):
            notes.append(
                f"{name}: no dashboard — the deploy is a dry run (dry_run: true), "
                "so no view is created to draw it from; set dry_run: false to "
                "build the dashboard in the same command"
            )
            continue
        later = set(names[index + 1 :])
        result.extend(
            step
            for step in DASHBOARD_STEPS
            if step in settings.runs and step not in later and step not in result
        )
    return result, notes


def chain_problems(settings: Settings, specs: Sequence[RunSpec]) -> list[Problem]:
    """What keeps ``dashboard: true`` from working, found before anything starts."""
    problems: list[Problem] = []
    for spec in specs:
        if not spec.dashboard:
            continue
        if DEPLOYER not in spec.tool_configs:
            problems.append(
                block(
                    spec.name,
                    f"dashboard: true is read on the run that deploys the metric "
                    f"views, and this run sets nothing for the {DEPLOYER!r} — "
                    "move the setting to the deploy run",
                )
            )
        missing = [step for step in DASHBOARD_STEPS if step not in settings.runs]
        if missing:
            problems.append(
                block(
                    spec.name,
                    f"dashboard: true needs the runs {', '.join(DASHBOARD_STEPS)} "
                    f"and the file has no {', '.join(missing)} — copy them from "
                    "the kasal init template, or set dashboard: false",
                )
            )
    problems.extend(_shared_titles(settings, specs))
    return problems


def _shared_titles(settings: Settings, specs: Sequence[RunSpec]) -> list[Problem]:
    """A model list whose models would all write the dashboard of one name.

    The creator updates the dashboard of that name in its folder, so each model
    would replace the one before it.
    """
    from kasal.sdk.models import ModelResolver, model_settings

    step = settings.runs.get(DASHBOARD_STEPS[-1])
    if (
        len(settings.models) < 2
        or step is None
        or not any(spec.dashboard for spec in specs)
    ):
        return []
    options = step.tool_configs.get(CREATOR) or {}
    wanted = {key: options.get(key) for key in ("dashboard_title", "parent_path")}
    base = Resolver(settings, output_dir=settings.output_dir)
    seen: set[str] = set()
    for model in settings.models:
        own = model_settings(settings, model)
        try:
            resolved = ModelResolver(base, own, model.name).resolve(wanted)
        except ResolutionError:
            return []  # reported with the references
        seen.add(repr(sorted(resolved.items())))
    if len(seen) > 1:
        return []
    return [
        warn(
            step.name,
            "every model writes its dashboard under the same dashboard_title and "
            "parent_path, so each model replaces the dashboard of the one before "
            "it — set dashboard_title per model (a variable of the model list)",
        )
    ]
