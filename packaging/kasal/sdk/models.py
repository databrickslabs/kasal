"""One run for each model of a list: the list, and what makes a run a model's own.

A model list turns every run named on the command line into one run per
model. The definition is the same; three things are the model's own:

- **its variables**: the file's ``variables``, overridden by the model's, and
  those by ``--var``. ``${var:model_name}`` is the model's name unless a
  variable of that name is defined;
- **its output folder**: ``<output_dir>/<run>/<model>/``. A hand-off between
  runs stays inside the model: ``${output:config/pipeline_config.json}`` reads
  ``<output_dir>/config/<model>/pipeline_config.json``;
- **its crews on the server**. A run's values reach its tools through the
  crew as it is saved (the route that starts a saved crew takes no tool
  settings), so each model has a crew of its own, saved as
  ``<crew name> [<model>]`` (and ``<flow name> [<model>]``). Two models never
  share one: with ``--parallel`` the second would overwrite the first one's
  values while it runs.

The list comes from the settings file (``models:``) or from a file of its own
(``kasal run --models FILE``): YAML with the same entries, or CSV with a header
row, where the columns ``name``, ``workspace_id`` and ``dataset_id`` are those
fields and every other column is a variable of that name.
"""

from __future__ import annotations

import csv
import dataclasses
import io
import re
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, Sequence

from kasal.sdk.artifacts import ARTIFACT_FILES, ARTIFACT_FOLDERS
from kasal.sdk.secrets import (
    Reference,
    ResolutionError,
    Resolver,
    output_references,
    output_target,
)
from kasal.sdk.settings import (
    MAX_SETTINGS_BYTES,
    MODEL_IDS,
    RUN_NAME,
    ModelSpec,
    RunSpec,
    Settings,
    SettingsError,
    model_spec,
    model_specs,
    read_yaml,
)
from kasal.sdk.summary import SUMMARY_JSON, SUMMARY_MD

if TYPE_CHECKING:
    from kasal.sdk.answers import ImportedCrew
    from kasal.sdk.definitions import Definition

__all__ = [
    "MAX_PARALLEL",
    "MODEL_NAME_VARIABLE",
    "SUMMARY_FILES",
    "ModelResolver",
    "Plan",
    "flow_links",
    "for_model",
    "load_models",
    "model_settings",
    "plan",
    "reads_from",
    "scalar",
]

#: How many models may run at once on a deployed server. Each run calls Power
#: BI; its tools retry a throttled call themselves, and more runs at once only
#: earn more throttling.
MAX_PARALLEL = 8
#: The variable that holds the model's name in each of its runs.
MODEL_NAME_VARIABLE = "model_name"
#: What a model list leaves in ``<output_dir>/<run>/`` beside the model folders.
SUMMARY_FILES = (SUMMARY_JSON, SUMMARY_MD)

_NAME_COLUMN = "name"
_INTEGER = re.compile(r"-?(0|[1-9]\d*)")
_DECIMAL = re.compile(r"-?(0|[1-9]\d*)\.\d+")


@dataclass(frozen=True)
class Plan:
    """How the runs of one command are spread over models.

    ``models`` empty is a plain command: each run once, into
    ``<output_dir>/<run>/``.
    """

    models: tuple[ModelSpec, ...] = ()
    keep_going: bool = False
    parallel: int = 1
    resume: bool = False


def scalar(text: str) -> Any:
    """A value given as text (``--var``, a CSV cell): a boolean or a plain
    number where it is one, else the text.

    ``dry_run=false`` must be the boolean, not the text "false" (which a tool
    reads as true). Nothing else is converted: read as YAML, ``00123`` would
    become 83, ``2024_01`` 202401, ``1:30`` 90 and ``on`` true, and an id or a
    schema name would reach the tool as something else.
    """
    if text.lower() in ("true", "false"):
        return text.lower() == "true"
    if _INTEGER.fullmatch(text):
        return int(text)
    if _DECIMAL.fullmatch(text):
        return float(text)
    return text


# --------------------------------------------------------------------------
# the list
# --------------------------------------------------------------------------


def _from_csv(path: Path) -> tuple[ModelSpec, ...]:
    try:
        if path.stat().st_size > MAX_SETTINGS_BYTES:
            raise SettingsError(
                f"{path}: is larger than {MAX_SETTINGS_BYTES // 1000} kB; this "
                "is not a model list"
            )
        text = path.read_text(encoding="utf-8-sig")
    except (OSError, UnicodeDecodeError) as error:
        raise SettingsError(
            f"{path}: cannot be read ({type(error).__name__})"
        ) from None
    try:
        rows = list(csv.reader(io.StringIO(text, newline="")))
    except csv.Error:
        raise SettingsError(f"{path}: is not a readable CSV file") from None
    rows = [row for row in rows if any(cell.strip() for cell in row)]
    if not rows:
        return ()
    header = [cell.strip() for cell in rows[0]]
    if len(set(header)) != len(header) or not all(header):
        raise SettingsError(
            f"{path}: the first row names the columns, each once and none empty"
        )
    if _NAME_COLUMN not in header and "dataset_id" not in header:
        raise SettingsError(
            f"{path}: the first row must name a 'name' or a 'dataset_id' column"
        )
    specs: list[ModelSpec] = []
    for number, row in enumerate(rows[1:], start=2):
        if len(row) > len(header):
            raise SettingsError(
                f"{path}: line {number} has more values than the header has columns"
            )
        cells = {
            column: cell.strip() for column, cell in zip(header, row, strict=False)
        }
        entry: dict[str, Any] = {
            key: cells[key] for key in (_NAME_COLUMN, *MODEL_IDS) if cells.get(key)
        }
        # An empty cell sets nothing: the file's own value stays.
        entry["variables"] = {
            column: scalar(cell)
            for column, cell in cells.items()
            if cell and column not in (_NAME_COLUMN, *MODEL_IDS)
        }
        specs.append(model_spec(path, f"line {number}", entry))
    return tuple(specs)


def load_models(path: Path) -> tuple[ModelSpec, ...]:
    """Read a model list from a ``.csv``, ``.yaml`` or ``.yml`` file.

    YAML holds the list itself or a mapping with the one key ``models``; the
    entries are those of ``models:`` in the settings file.
    """
    path = Path(path).expanduser().resolve()
    suffix = path.suffix.lower()
    if suffix == ".csv":
        found = _from_csv(path)
    elif suffix in (".yaml", ".yml"):
        loaded = read_yaml(path)
        if isinstance(loaded, dict):
            if set(loaded) != {"models"}:
                raise SettingsError(
                    f"{path}: holds a list of models, or the one key 'models'"
                )
            loaded = loaded["models"]
        found = model_specs(path, "models", loaded)
    else:
        raise SettingsError(
            f"{path}: a model list is a .csv, .yaml or .yml file, not {suffix or 'this'}"
        )
    if not found:
        raise SettingsError(f"{path}: lists no model")
    return found


def _checked(source: Path, models: Sequence[ModelSpec]) -> tuple[ModelSpec, ...]:
    """The list, after checking every name can be a folder beside the others."""
    reserved = {
        name.lower() for name in (*ARTIFACT_FILES, *ARTIFACT_FOLDERS, *SUMMARY_FILES)
    }
    seen: set[str] = set()
    for model in models:
        name = model.name
        if not isinstance(name, str) or not RUN_NAME.fullmatch(name):
            # `../x` or `a/b` would write the model's files somewhere else.
            raise SettingsError(
                f"{source}: {name!r} is not a usable model name; a name starts "
                "with a letter or digit and holds only letters, digits, '.', "
                "'_' and '-'"
            )
        if name.lower() in reserved:
            raise SettingsError(
                f"{source}: a model cannot be called {name!r}: a run writes a "
                "file or folder of that name into the same folder"
            )
        if name.lower() in seen:
            # Also when only the case differs: one folder on many file systems.
            raise SettingsError(
                f"{source}: two models are called {name!r}; each needs a name "
                "of its own (it names the model's folder and its crews)"
            )
        seen.add(name.lower())
    return tuple(models)


def plan(
    settings: Settings,
    *,
    models: Sequence[ModelSpec] | None = None,
    keep_going: bool | None = None,
    parallel: int = 1,
    resume: bool = False,
) -> Plan:
    """What a command will do with its model list, or why it cannot.

    ``models`` ``None`` takes the settings' list; an empty one is a plain
    command. ``keep_going`` ``None`` is the default: carry on after a failed
    model for a list, stop at the first failure for a plain command.

    Raises:
        SettingsError: a model name that cannot be a folder or is taken,
            ``parallel`` outside 1..``MAX_PARALLEL``, more than one at a time
            without a deployed server, or ``parallel`` / ``resume`` without a
            model list.
    """
    chosen = _checked(settings.path, settings.models if models is None else models)
    if isinstance(parallel, bool) or not isinstance(parallel, int) or parallel < 1:
        raise SettingsError("--parallel must be a whole number of 1 or more")
    if parallel > MAX_PARALLEL:
        raise SettingsError(
            f"--parallel {parallel} is more than the {MAX_PARALLEL} models that "
            "may run at once: every run calls Power BI, which throttles callers"
        )
    if parallel > 1 and not chosen:
        raise SettingsError(
            "--parallel runs the models of a model list side by side; this "
            "command has no model list (models: in the settings file, or --models)"
        )
    if parallel > 1 and not settings.server.url:
        raise SettingsError(
            f"--parallel {parallel} needs a deployed Kasal (server.url): an "
            "in-process run uses the data folder, which one run at a time may "
            "use, so in-process the models run one after another — leave "
            "--parallel out, or name a server"
        )
    if resume and not chosen:
        raise SettingsError(
            "--resume skips the models of a model list that already succeeded; "
            "this command has no model list"
        )
    return Plan(
        models=chosen,
        keep_going=bool(chosen) if keep_going is None else bool(keep_going),
        parallel=parallel,
        resume=resume,
    )


# --------------------------------------------------------------------------
# what makes a run a model's own
# --------------------------------------------------------------------------


def model_settings(settings: Settings, model: ModelSpec) -> Settings:
    """The settings as one model's runs see them: its variables over the file's,
    and what the command line set over both."""
    variables = {
        MODEL_NAME_VARIABLE: model.name,
        **settings.variables,
        **model.variables,
        **settings.overrides,
    }
    return dataclasses.replace(settings, variables=variables)


class ModelResolver(Resolver):
    """The references of one model's runs.

    Variables are the model's, and ``${output:RUN/FILE}`` reads the file the
    same model's earlier run wrote. Secrets are shared with the resolver it is
    made from: each is read from the scope once, whatever the number of models.
    """

    def __init__(self, base: Resolver, settings: Settings, model: str) -> None:
        super().__init__(
            settings,
            env=base._env,
            secret_reader=base._reader,
            output_dir=base.output_dir,
        )
        self._secrets = base._secrets
        self._sensitive = base._sensitive
        self._stale_seen = base._stale_seen
        self._stale_pending = base._stale_pending
        self._redirects = base._redirects
        self._model = model

    def output_path(self, reference: Reference) -> Path:
        run, file = output_target(reference)
        return self.output_dir / run / self._model / file


def _suffix(model: str) -> str:
    return f" [{model}]"


def for_model(defn: "Definition", model: str) -> "Definition":
    """The crew or flow as this model saves it: ``<name> [<model>]``."""
    name = f"{defn.name}{_suffix(model)}"
    return dataclasses.replace(defn, name=name, raw={**defn.raw, "name": name})


def flow_links(crews: Sequence["ImportedCrew"], model: str) -> list["ImportedCrew"]:
    """The model's imported crews under the names the flow file knows them by.

    A flow names its crews by id and, failing that, by name; the name in the
    file is the crew's own, without the model.
    """
    return [
        dataclasses.replace(crew, name=crew.name.removesuffix(_suffix(model)))
        for crew in crews
    ]


def reads_from(spec: RunSpec) -> set[str]:
    """The runs whose output this run reads (``${output:RUN/FILE}``)."""
    try:
        found = output_references(
            {"tool_configs": spec.tool_configs, "inputs": spec.inputs}
        )
    except ResolutionError:
        return set()  # a malformed reference: the run itself reports it
    return {run for _reference, run, _file in found}
