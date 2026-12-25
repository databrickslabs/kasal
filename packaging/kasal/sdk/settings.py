"""The settings file of a headless run (``kasal.yml``).

One file describes everything a run needs that is not the crew or flow itself:
where Kasal runs (in-process or a deployed server), which Databricks profile
signs in, where secrets are read from, and the named runs with the values they
put into each tool's configuration. A ``models`` list turns each run into one
run per model, with that model's variables (``kasal.sdk.models``).

The file never holds a secret. Credentials are named (``${secret:NAME}``) and
resolved at run time by ``kasal.sdk.secrets``; ``literal_secrets`` reports a
value that was typed in instead, so ``kasal validate`` can warn about it.

Loading is strict: an unknown key is an error at every level. A typo such as
``tool_config:`` would otherwise be dropped without a word and the run would
start with an empty tool configuration.
"""

import os
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Mapping

import yaml

SETTINGS_VERSION = 1
DEFAULT_TIMEOUT_MINUTES = 120
#: The server's per-run ceiling (``schemas/run_timeout.MAX_RUN_TIMEOUT_SECONDS``).
#: The SDK cannot import the server; tests/unit/schemas/test_run_timeout_sdk_ceiling.py
#: fails when the two differ.
MAX_TIMEOUT_MINUTES = 720
AUTH_MODES = ("profile", "env")

# Environment variables that override single values of the file.
ENV_PROFILE = "DATABRICKS_CONFIG_PROFILE"
ENV_SECRET_SCOPE = "KASAL_SECRET_SCOPE"
ENV_SERVER_URL = "KASAL_SERVER_URL"

# A settings file is a page or two of text. The limits keep a file that is not
# one (a wrong path, a YAML built to expand without end) from being loaded.
MAX_SETTINGS_BYTES = 1_000_000
MAX_SETTINGS_NODES = 50_000

#: What a run may be called: the name is also the name of its output folder.
RUN_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]*")

# How ``is_secret_key`` recognises a credential by the name of its key. The
# backend has its own list (``services/export/secret_hints.py``); this one is
# declared here because ``kasal.sdk`` must be importable without the backend
# (``src``), and it is the ONE rule the SDK uses, for warnings and for redaction.
#
# Hints that match anywhere in the name:
_SECRET_FRAGMENTS = (
    "secret",
    "password",
    "passwd",
    "credential",
    "apikey",
    "api_key",
    "access_key",
    "account_key",
    "private_key",
    "connection_string",
    "authorization",
    "bearer",
)
# Hints that are too short to match inside another word (``pattern``,
# ``max_tokens``, ``databases``), so they must be a whole word of the name.
_SECRET_WORDS = ("token", "pat", "sas", "pwd")
# A key that ends in one of these words names where a credential is kept or
# what it is called (``secret_scope``, ``token_url``, ``client_secret_name``).
_NOT_A_VALUE = (
    "scope",
    "name",
    "id",
    "url",
    "uri",
    "path",
    "file",
    "env",
    "type",
    "method",
    "mode",
)
SECRET_KEY_HINTS = _SECRET_FRAGMENTS + _SECRET_WORDS

_CAMEL_BOUNDARY = re.compile(r"(?<=[a-z0-9])(?=[A-Z])")
# One reference, opened with an unescaped `${`. Used only to tell a typed-in
# value from a reference; `kasal.sdk.secrets` owns the real grammar.
_REFERENCE = re.compile(r"(?<!\$)\$\{[^}]*\}")


class SettingsError(ValueError):
    """The settings file cannot be used; the message names the file and the key."""


@dataclass(frozen=True)
class ServerSettings:
    """Where Kasal runs: ``url`` empty means in-process, on ``data_dir``."""

    url: str
    data_dir: Path


@dataclass(frozen=True)
class DatabricksSettings:
    """How the run signs in to Databricks: a CLI profile, or the environment as it is."""

    profile: str
    auth: str


@dataclass(frozen=True)
class SecretSettings:
    """The Databricks secret scope and, per logical name, the key inside it."""

    scope: str
    keys: dict[str, str]


@dataclass(frozen=True)
class RunSpec:
    """One named run: a crew or flow definition and what is put into it."""

    name: str
    definition: Path
    crews: tuple[Path, ...]
    tool_configs: dict[str, dict[str, Any]]
    inputs: dict[str, Any]
    model: str
    auto_approve: bool
    timeout_minutes: int
    # After a real deploy, run the dashboard steps in the same command
    # (``kasal.sdk.dashboard_chain``).
    dashboard: bool = False


@dataclass(frozen=True)
class ModelSpec:
    """One model of a model list: its name and the variables that are its own.

    The name is the name of the model's output folder (``<output_dir>/<run>/
    <name>/``) and part of the name its crews are saved under. ``variables``
    override the file's ``variables`` for this model's runs.
    """

    name: str
    variables: dict[str, Any]


@dataclass(frozen=True)
class Settings:
    """A loaded settings file. Paths are absolute, resolved against the file's folder.

    ``variables`` are the file's with ``overrides`` (``--var``) already applied.
    ``overrides`` is kept besides, because it also wins over a model's own
    variables.
    """

    path: Path
    server: ServerSettings
    databricks: DatabricksSettings
    secrets: SecretSettings
    variables: dict[str, Any]
    model: str
    output_dir: Path
    runs: dict[str, RunSpec]
    models: tuple[ModelSpec, ...] = ()
    overrides: dict[str, Any] = field(default_factory=dict)


def is_secret_key(key: str) -> bool:
    """Whether a key names a credential. The one rule of the SDK.

    Used for the typed-in-credential warning, for collecting the values to mask
    and for redacting output files, so the three cannot disagree.

    The name is split into words (``clientSecret`` and ``x-api-key`` read as
    ``client_secret`` and ``x_api_key``). Long hints match anywhere; ``token``,
    ``pat``, ``sas`` and ``pwd`` only as a whole word, so ``max_tokens``,
    ``parent_path`` and ``databases`` are not credentials. A key whose last word
    says it is a reference to one (``secret_scope``, ``token_url``,
    ``client_secret_name``) is not a credential either.
    """
    words = [
        word
        for word in re.split(r"[^a-z0-9]+", _CAMEL_BOUNDARY.sub("_", key).lower())
        if word
    ]
    if not words or words[-1] in _NOT_A_VALUE:
        return False
    name = "_".join(words)
    return any(hint in name for hint in _SECRET_FRAGMENTS) or any(
        hint in words for hint in _SECRET_WORDS
    )


#: The shortest credential the SDK accepts. A shorter one would match ordinary
#: words in every output it is searched for in, so a run that would use it is
#: refused, and the value is never searched for (``artifacts.scrub``).
MIN_SECRET_LENGTH = 4
# Values that read as a number, a boolean or a null: plain values, not credentials,
# even under a credential-named key (``password_length: 8``).
_PLAIN_VALUE = re.compile(r"^(?:-?\d+(?:\.\d+)?|true|false|null|none|yes|no)$", re.I)


def is_plain_value(value: str) -> bool:
    """Whether a text is a number, a boolean or a null, which no credential is."""
    return bool(_PLAIN_VALUE.match(value))


def is_short_secret(value: str) -> bool:
    """Whether a credential's text is too short to be one (blanks ignored).

    An empty text is not short: it is simply no value, and is handled as one.
    """
    return 0 < len(value.strip()) < MIN_SECRET_LENGTH


class _Section:
    """One mapping of the file, read key by key; leftover keys are an error."""

    def __init__(self, source: Path, dotted: str, raw: object) -> None:
        self.source = source
        self.dotted = dotted
        if raw is None:
            raw = {}
        if not isinstance(raw, dict):
            raise self.error("", f"must be a mapping, not {_kind(raw)}")
        for key in raw:
            if not isinstance(key, str):
                raise self.error("", f"has a key that is not text: {key!r}")
        self.raw: dict[str, Any] = dict(raw)
        self._read: set[str] = set()

    def key(self, name: str) -> str:
        return f"{self.dotted}.{name}" if self.dotted and name else self.dotted or name

    def error(self, name: str, problem: str) -> SettingsError:
        where = self.key(name) or "the file"
        return SettingsError(f"{self.source}: {where} {problem}")

    def take(self, name: str) -> Any:
        self._read.add(name)
        return self.raw.get(name)

    def text(self, name: str, default: str = "") -> str:
        value = self.take(name)
        if value is None:
            return default
        if not isinstance(value, str):
            raise self.error(name, f"must be text, not {_kind(value)}")
        return value.strip()

    def flag(self, name: str, default: bool) -> bool:
        value = self.take(name)
        if value is None:
            return default
        if not isinstance(value, bool):
            raise self.error(name, f"must be true or false, not {_kind(value)}")
        return value

    def whole_number(self, name: str, default: int) -> int:
        value = self.take(name)
        if value is None:
            return default
        if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
            raise self.error(name, "must be a whole number above zero")
        return int(value)

    def mapping(self, name: str) -> dict[str, Any]:
        return _Section(self.source, self.key(name), self.take(name)).raw

    def section(self, name: str) -> "_Section":
        return _Section(self.source, self.key(name), self.take(name))

    def done(self) -> None:
        unknown = sorted(set(self.raw) - self._read)
        if unknown:
            raise self.error(unknown[0], "is not a known setting")


def _kind(value: object) -> str:
    if isinstance(value, bool):
        return "true/false"
    if isinstance(value, dict):
        return "a mapping"
    if isinstance(value, list):
        return "a list"
    return f"a {type(value).__name__}"


def _path(base: Path, value: str) -> Path:
    path = Path(value).expanduser()
    return path if path.is_absolute() else (base / path).resolve()


def _within_budget(value: object, budget: int) -> int:
    """What is left of ``budget`` after counting the nodes of ``value``; below zero = too many.

    A YAML alias makes one object appear in many places. Loading it is cheap,
    walking it is not: every appearance is counted, which is what a reader of
    the settings would pay.
    """
    budget -= 1
    if budget < 0:
        return budget
    if isinstance(value, dict):
        items: list[object] = [*value.keys(), *value.values()]
    elif isinstance(value, list):
        items = value
    else:
        return budget
    for item in items:
        budget = _within_budget(item, budget)
        if budget < 0:
            break
    return budget


class _DuplicateKey(yaml.YAMLError):
    """A mapping key written twice; ``safe_load`` would keep the last one silently."""

    def __init__(self, key: object, line: int) -> None:
        super().__init__(f"duplicate key {key!r}")
        self.key = key
        self.line = line


class _StrictLoader(yaml.SafeLoader):
    """``safe_load`` that refuses a key written twice in one mapping."""

    def construct_mapping(self, node: yaml.MappingNode, deep: bool = False) -> Any:
        seen: set[Any] = set()
        for key_node, _value in node.value:
            key = self.construct_object(key_node, deep=True)
            try:
                if key in seen:
                    raise _DuplicateKey(key, key_node.start_mark.line + 1)
                seen.add(key)
            except TypeError:  # an unhashable key: the base loader refuses it
                continue
        return super().construct_mapping(node, deep=deep)


def read_yaml(path: Path) -> object:
    """A YAML file of this package (settings, a model list), within the size limits."""
    try:
        if path.stat().st_size > MAX_SETTINGS_BYTES:
            raise SettingsError(
                f"{path}: is larger than {MAX_SETTINGS_BYTES // 1000} kB; "
                "this is not a settings file"
            )
        text = path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as error:
        raise SettingsError(
            f"{path}: cannot be read ({type(error).__name__})"
        ) from None
    try:
        loaded = yaml.load(text, Loader=_StrictLoader)
    except _DuplicateKey as duplicate:
        raise SettingsError(
            f"{path}: the key {duplicate.key!r} is written twice (line "
            f"{duplicate.line}); keep one of them"
        ) from None
    except yaml.YAMLError as error:
        mark = getattr(error, "problem_mark", None)
        where = f" at line {mark.line + 1}" if mark is not None else ""
        raise SettingsError(f"{path}: is not valid YAML{where}") from None
    except RecursionError:
        raise SettingsError(f"{path}: is nested too deeply") from None
    try:
        too_large = _within_budget(loaded, MAX_SETTINGS_NODES) < 0
    except RecursionError:
        raise SettingsError(f"{path}: is nested too deeply") from None
    if too_large:
        raise SettingsError(
            f"{path}: expands to more than {MAX_SETTINGS_NODES} values "
            "(check its YAML anchors and aliases)"
        )
    return loaded


def _secrets(root: _Section, env: Mapping[str, str]) -> SecretSettings:
    section = root.section("secrets")
    scope = section.text("scope")
    raw_keys = section.mapping("keys")
    section.done()
    keys: dict[str, str] = {}
    for name, key in raw_keys.items():
        if not isinstance(key, str) or not key.strip():
            raise section.error(
                f"keys.{name}", "must be the name of a key in the scope"
            )
        keys[name] = key.strip()
    return SecretSettings(scope=env.get(ENV_SECRET_SCOPE) or scope, keys=keys)


def _run(root: _Section, name: str, raw: object, base: Path) -> RunSpec:
    if not RUN_NAME.fullmatch(name):
        # The name becomes a folder under output_dir: `../x` or `a/b` would
        # write a run's files somewhere else.
        raise SettingsError(
            f"{root.source}: runs.{name!r} is not a usable run name; a name "
            "starts with a letter or digit and holds only letters, digits, "
            "'.', '_' and '-'"
        )
    section = _Section(root.source, f"runs.{name}", raw)
    definition = section.text("definition")
    if not definition:
        raise section.error("definition", "is required: a crew or flow JSON file")
    crews = section.take("crews")
    if crews is None:
        crews = []
    if not isinstance(crews, list) or not all(
        isinstance(c, str) and c.strip() for c in crews
    ):
        raise section.error("crews", "must be a list of crew JSON files")
    tool_configs: dict[str, dict[str, Any]] = {}
    for title, config in section.mapping("tool_configs").items():
        tool_configs[title] = _Section(
            root.source, section.key(f"tool_configs.{title}"), config
        ).raw
    spec = RunSpec(
        name=name,
        definition=_path(base, definition),
        crews=tuple(_path(base, crew.strip()) for crew in crews),
        tool_configs=tool_configs,
        inputs=section.mapping("inputs"),
        model=section.text("model"),
        auto_approve=section.flag("auto_approve", False),
        timeout_minutes=_timeout_minutes(section),
        dashboard=section.flag("dashboard", False),
    )
    section.done()
    return spec


def _timeout_minutes(section: "_Section") -> int:
    """A run's limit in minutes. The server refuses more than MAX_TIMEOUT_MINUTES."""
    minutes = section.whole_number("timeout_minutes", DEFAULT_TIMEOUT_MINUTES)
    if minutes > MAX_TIMEOUT_MINUTES:
        raise section.error(
            "timeout_minutes",
            f"must be at most {MAX_TIMEOUT_MINUTES} (12 hours)",
        )
    return minutes


#: The two ids every Power BI model has; a model may give them beside its name.
MODEL_IDS = ("workspace_id", "dataset_id")


def model_spec(source: Path, where: str, raw: object) -> ModelSpec:
    """One entry of a model list: ``name``, ``workspace_id``, ``dataset_id``, ``variables``.

    The two ids are variables of those names, written at the top of the entry
    because every model has them. Without a ``name`` the model is called by its
    ``dataset_id``. The name follows the run-name rule: it becomes a folder.
    """
    section = _Section(source, where, raw)
    name = section.text("name")
    ids = {key: section.text(key) for key in MODEL_IDS}
    variables = section.mapping("variables")
    section.done()
    for key, value in ids.items():
        if value and key in variables:
            raise section.error(
                f"variables.{key}", f"is also set as {key} of the model — set it once"
            )
        if value:
            variables[key] = value
    name = name or ids["dataset_id"]
    if not name:
        raise section.error("name", "is required for a model without a dataset_id")
    if not RUN_NAME.fullmatch(name):
        # The name becomes a folder under <output_dir>/<run>/.
        raise SettingsError(
            f"{source}: {where} has the name {name!r}, which is not usable; a "
            "model name starts with a letter or digit and holds only letters, "
            "digits, '.', '_' and '-'"
        )
    return ModelSpec(name=name, variables=variables)


def model_specs(source: Path, where: str, raw: object) -> tuple[ModelSpec, ...]:
    """A model list as written in a file; ``None`` is no list."""
    if raw is None:
        return ()
    if not isinstance(raw, list):
        raise SettingsError(f"{source}: {where} must be a list, not {_kind(raw)}")
    return tuple(
        model_spec(source, f"{where}[{index}]", entry)
        for index, entry in enumerate(raw)
    )


def load_settings(
    path: Path,
    *,
    env: Mapping[str, str] | None = None,
    variables: Mapping[str, Any] | None = None,
) -> Settings:
    """Read and check a settings file.

    ``env`` (default: the process environment) overrides the profile, the secret
    scope and the server URL. ``variables`` (the CLI's ``--var k=v``) override
    and add to the file's ``variables``; a value keeps its type, so a caller
    that parsed ``dry_run=false`` passes the boolean, not the text.
    """
    path = Path(path).expanduser().resolve()
    env = os.environ if env is None else env
    base = path.parent
    root = _Section(path, "", read_yaml(path))

    version = root.take("version")
    if (
        not isinstance(version, int)
        or isinstance(version, bool)
        or version != SETTINGS_VERSION
    ):
        raise root.error("version", f"must be {SETTINGS_VERSION}")

    server = root.section("server")
    file_url = server.text("url")
    server_settings = ServerSettings(
        url=(env.get(ENV_SERVER_URL) or file_url).rstrip("/"),
        data_dir=_path(base, server.text("data_dir", ".kasal") or ".kasal"),
    )
    server.done()

    databricks = root.section("databricks")
    auth = databricks.text("auth", "profile") or "profile"
    if auth not in AUTH_MODES:
        raise databricks.error("auth", f"must be one of: {', '.join(AUTH_MODES)}")
    file_profile = databricks.text("profile", "DEFAULT") or "DEFAULT"
    databricks_settings = DatabricksSettings(
        profile=env.get(ENV_PROFILE) or file_profile,
        auth=auth,
    )
    databricks.done()

    secret_settings = _secrets(root, env)
    overrides = dict(variables or {})
    merged_variables = {**root.mapping("variables"), **overrides}
    model = root.text("model")
    output_dir = _path(base, root.text("output_dir", "out") or "out")
    runs = {
        name: _run(root, name, raw, base) for name, raw in root.mapping("runs").items()
    }
    models = model_specs(path, "models", root.take("models"))
    root.done()

    return Settings(
        path=path,
        server=server_settings,
        databricks=databricks_settings,
        secrets=secret_settings,
        variables=merged_variables,
        model=model,
        output_dir=output_dir,
        runs=runs,
        models=models,
        overrides=overrides,
    )


def _is_literal(value: object) -> bool:
    """A non-empty text with something typed in.

    Only a value made of references alone is not one: ``${secret:a}`` passes,
    while a credential that merely contains ``${`` somewhere, or text typed
    around a reference, is still a typed-in value.
    """
    return isinstance(value, str) and bool(_REFERENCE.sub("", value).strip())


def literal_secrets(settings: Settings) -> list[str]:
    """Credential settings that hold a typed-in value instead of a reference.

    Returns where each one is (never the value). ``secrets.keys`` is not looked
    at: its values are key names inside the scope, not secrets.
    """
    return [where for where, _ in literal_secret_values(settings)]


def literal_secret_values(settings: Settings) -> list[tuple[str, str]]:
    """Each typed-in credential as ``(where, value)``, for a check of the value.

    The value is for measuring it (``validation``): a caller reports the place,
    never the value. Same places as ``literal_secrets``.
    """
    found: list[tuple[str, str]] = []
    for name, value in settings.variables.items():
        if is_secret_key(name) and _is_literal(value):
            found.append((f"variables.{name}", value))
    for model in settings.models:
        for name, value in model.variables.items():
            if is_secret_key(name) and _is_literal(value):
                found.append((f"models.{model.name}.variables.{name}", value))
    for run in settings.runs.values():
        for title, config in run.tool_configs.items():
            for key, value in config.items():
                if is_secret_key(key) and _is_literal(value):
                    found.append((f"runs.{run.name}.tool_configs.{title}.{key}", value))
    return found
