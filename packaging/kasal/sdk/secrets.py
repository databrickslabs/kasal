"""References in settings values: ``${var:…}``, ``${secret:…}``, ``${env:…}``, ``${file:…}``, ``${output:…}``.

A settings file names what a run needs; this module turns the names into
values just before the run starts, in the process that starts it.

- ``${var:NAME}``: a value of the file's ``variables`` (or ``--var NAME=value``).
- ``${secret:NAME}``: the environment variable ``KASAL_SECRET_<NAME>`` when it is
  set, otherwise the key ``secrets.keys[NAME]`` of the Databricks secret scope.
- ``${env:NAME}``: an environment variable.
- ``${file:PATH}``: the text of a file the user keeps, relative to the settings
  file.
- ``${output:RUN/FILE}``: the text of a file an earlier run wrote, read from the
  output folder in use (``<output_dir>/RUN/FILE``). This is how one run's result
  (a pipeline config) becomes the next run's input, wherever the output goes.

``$${`` writes a literal ``${``.

No secret value ever reaches an exception message, a ``repr`` or a log line:
every error names the reference, the scope and the key, and nothing else. A
malformed reference is reported without quoting it, because the text around a
stray ``${`` may be a credential that was typed in.

Reading a secret scope is a blocking network call (``databricks_secret_reader``
uses the synchronous Databricks SDK). Code on an event loop resolves through a
worker thread, e.g. ``await asyncio.to_thread(resolver.resolve, value)``.
"""

import base64
import binascii
import os
import re
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Any, Callable, Mapping

from kasal.sdk.redaction import scrub
from kasal.sdk.run_folders import stale_note
from kasal.sdk.settings import (
    MIN_SECRET_LENGTH,
    RUN_NAME,
    Settings,
    is_secret_key,
    is_short_secret,
)
from kasal.sdk.tool_flags import withheld_note

#: A credential shorter than this is used, but a run and ``validate`` warn about
#: it: any text equal to it is replaced, so ordinary words can be over-redacted.
WARN_SECRET_LENGTH = 8

#: The content of a ``${file:…}`` or ``${output:…}`` reference becomes a tool
#: setting and is sent to the server; a file larger than this is refused.
MAX_FILE_BYTES = 5 * 1024 * 1024

KINDS = ("var", "secret", "env", "file", "output")
SECRET_ENV_PREFIX = "KASAL_SECRET_"

#: Reads one key of the secret scope and returns its value.
SecretReader = Callable[[str], str]

_OPEN = "${"
_ESCAPED = "$${"
_MALFORMED = (
    "a '${' does not start a reference: write ${kind:name} with kind one of "
    + ", ".join(KINDS)
    + ", or $${ for a literal '${'"
)


class ResolutionError(ValueError):
    """A reference cannot be resolved. The message never contains a value."""


def _too_short(reference: str, source: str) -> str:
    """The refusal for a credential too short to be one: it names where the value
    came from, never the value."""
    return (
        f"{reference} ({source}): the credential is shorter than {MIN_SECRET_LENGTH} "
        "characters — a value that short is almost always a mistake, and it "
        "could not be hidden in the output; give the whole value"
    )


@dataclass(frozen=True)
class Reference:
    """One ``${kind:name}`` found in a value."""

    kind: str
    name: str

    def __str__(self) -> str:
        return f"${{{self.kind}:{self.name}}}"


@dataclass(frozen=True)
class ReferenceUse:
    """An ``${env:…}`` or ``${file:…}`` reference and whether it reaches outside.

    ``outside`` is true for a file that does not lie in the settings file's
    folder (or below it). An environment variable has no folder: it is false.
    """

    reference: Reference
    outside: bool


def secret_env_name(name: str) -> str:
    """The environment variable that overrides the secret ``name``."""
    return SECRET_ENV_PREFIX + re.sub(r"[^A-Za-z0-9]", "_", name).upper()


def output_target(reference: Reference) -> tuple[str, str]:
    """The ``(run, file)`` an ``${output:RUN/FILE}`` reference names.

    ``file`` is a relative POSIX path below the run's folder
    (``pipeline_config.json``, ``metric_views/sales.yml``). Raises
    ``ResolutionError`` when the reference is not of that form; nothing is read.
    """
    if reference.kind != "output":
        raise ResolutionError(f"{reference} is not an ${{output:RUN/FILE}} reference")
    run, slash, file = reference.name.partition("/")
    run, file = run.strip(), file.strip()
    parts = PurePosixPath(file).parts
    if (
        not slash
        or not RUN_NAME.fullmatch(run)
        or not parts
        or file.startswith("/")
        or "\\" in file
        or ".." in parts
    ):
        raise ResolutionError(
            f"{reference}: write ${{output:RUN/FILE}}, the name of a run and a "
            "file inside its output folder"
        )
    return run, "/".join(parts)


def _parts(text: str) -> list[str | Reference]:
    """Split a string into literal text and references, in order."""
    parts: list[str | Reference] = []
    position = 0
    while position < len(text):
        escaped = text.find(_ESCAPED, position)
        opened = text.find(_OPEN, position)
        if opened < 0:
            parts.append(text[position:])
            break
        if 0 <= escaped < opened:
            parts.append(text[position:escaped] + _OPEN)
            position = escaped + len(_ESCAPED)
            continue
        if opened > position:
            parts.append(text[position:opened])
        closed = text.find("}", opened)
        if closed < 0:
            raise ResolutionError(_MALFORMED)
        body = text[opened + len(_OPEN) : closed]
        kind, colon, name = body.partition(":")
        kind, name = kind.strip(), name.strip()
        if not colon or kind not in KINDS or not name:
            # Not quoted back: this may be a typed-in credential holding `${`.
            raise ResolutionError(_MALFORMED)
        parts.append(Reference(kind, name))
        position = closed + 1
    return [part for part in parts if part != ""]


def _walk(value: Any) -> list[str]:
    """Every string inside a nested dict / list value, keys excluded."""
    if isinstance(value, str):
        return [value]
    if isinstance(value, Mapping):
        return [text for item in value.values() for text in _walk(item)]
    if isinstance(value, (list, tuple)):
        return [text for item in value for text in _walk(item)]
    return []


def find_references(value: Any) -> list[Reference]:
    """The references in a value, in order of first appearance, each once.

    Raises ``ResolutionError`` for a malformed reference.
    """
    found: dict[Reference, None] = {}
    for text in _walk(value):
        for part in _parts(text):
            if isinstance(part, Reference):
                found.setdefault(part)
    return list(found)


def output_references(value: Any) -> list[tuple[Reference, str, str]]:
    """Every ``${output:RUN/FILE}`` in a value as ``(reference, run, file)``.

    Lets a caller judge a hand-off between runs without reading anything: is
    ``run`` part of this invocation and placed earlier, is ``file`` one a run
    writes. Raises ``ResolutionError`` for a malformed reference.
    """
    return [
        (reference, *output_target(reference))
        for reference in find_references(value)
        if reference.kind == "output"
    ]


def databricks_secret_reader(profile: str | None, scope: str) -> SecretReader:
    """A reader of the Databricks secret scope ``scope``.

    With a ``profile`` it signs in with that Databricks CLI profile. With
    ``None`` (settings ``databricks.auth: env``) it names no profile and the SDK
    uses its default credentials, e.g. a service principal in the
    ``DATABRICKS_*`` environment variables of a CI job.

    The workspace client is created on the first read, so naming a scope costs
    nothing when every secret comes from the environment. A read is a blocking
    network call: see the module docstring.
    """
    clients: list[Any] = []
    signed_in = f"profile '{profile}'" if profile else "the environment's credentials"

    def read(key: str) -> str:
        try:
            if not clients:
                from databricks.sdk import WorkspaceClient

                clients.append(
                    WorkspaceClient(profile=profile) if profile else WorkspaceClient()
                )
            encoded = clients[0].secrets.get_secret(scope=scope, key=key).value
        except Exception as error:  # noqa: BLE001 - any SDK/auth failure
            raise ResolutionError(
                f"cannot read key '{key}' of secret scope '{scope}' with "
                f"{signed_in} ({type(error).__name__})"
            ) from None
        try:
            # strip: a value pasted into `databricks secrets put-secret` often
            # keeps a trailing newline, which the identity provider rejects.
            return base64.b64decode(encoded or "", validate=True).decode().strip()
        except (binascii.Error, UnicodeDecodeError, ValueError):
            raise ResolutionError(
                f"key '{key}' of secret scope '{scope}' is not readable text"
            ) from None

    return read


def warns_over_redaction(value: str) -> bool:
    """Whether a credential is short enough to be over-redacted (see ``WARN_SECRET_LENGTH``)."""
    return MIN_SECRET_LENGTH <= len(value.strip()) < WARN_SECRET_LENGTH


def over_redaction_note(where: str) -> str:
    """The one-line warning about a short credential. It names where the credential
    comes from, never its value."""
    return (
        f"{where} is shorter than {WARN_SECRET_LENGTH} characters: every text equal "
        "to it is shown as REDACTED, so outputs may be over-redacted"
    )


class Resolver:
    """Resolves the references of one settings file.

    ``output_dir`` is the folder ``${output:RUN/FILE}`` reads from; it defaults
    to the settings' ``output_dir`` and is set by a caller that writes somewhere
    else (``kasal run --out``).
    """

    def __init__(
        self,
        settings: Settings,
        *,
        env: Mapping[str, str] | None = None,
        secret_reader: SecretReader | None = None,
        output_dir: Path | None = None,
    ) -> None:
        self._settings = settings
        self._env: Mapping[str, str] = os.environ if env is None else env
        self._reader = secret_reader
        self._output_dir = Path(output_dir) if output_dir else settings.output_dir
        self._secrets: dict[str, str] = {}
        self._sensitive: set[str] = set()
        self._labels: dict[str, str] = (
            {}
        )  # value -> where it came from (no value shown)
        # Warnings about outputs older than a failed run, told once per folder
        # for the whole command (a model's resolver shares them with this one).
        self._stale_seen: set[Path] = set()
        self._stale_pending: list[str] = []
        # ``${output:RUN/FILE}`` files this command reads from elsewhere: the usual path
        # -> the file read instead (``redirect_output``). Shared with a model's resolver.
        self._redirects: dict[Path, Path] = {}

    def __repr__(self) -> str:
        return f"Resolver({str(self._settings.path)!r})"

    @property
    def output_dir(self) -> Path:
        """The folder ``${output:RUN/FILE}`` references are read from."""
        return self._output_dir

    def short_secrets(self) -> list[str]:
        """Where each resolved credential shorter than ``WARN_SECRET_LENGTH`` came from.

        The labels name the reference and its key or variable, never the value.
        """
        return sorted(
            label
            for value, label in self._labels.items()
            if warns_over_redaction(value)
        )

    def sensitive_values(self) -> frozenset[str]:
        """The values resolved so far from ``${secret:…}`` and ``${env:…}``.

        What a caller must keep out of everything it prints or writes. It grows
        as values are resolved, so ask after resolving. (A credential that was
        typed in, or came through ``${var:…}`` or ``${file:…}``, is not in here:
        the caller finds those by the key they sit under, with
        ``kasal.sdk.settings.is_secret_key``.)
        """
        return frozenset(self._sensitive)

    # -- single references -------------------------------------------------

    def _variable(self, name: str) -> Any:
        if name not in self._settings.variables:
            raise ResolutionError(f"${{var:{name}}}: no variable '{name}' is defined")
        return self._settings.variables[name]

    def _environment(self, name: str) -> str:
        value = self._env.get(name)
        if value is None:
            raise ResolutionError(
                f"${{env:{name}}}: environment variable {name} is not set"
            )
        if value and is_secret_key(name) and is_short_secret(value):
            raise ResolutionError(_too_short(f"${{env:{name}}}", f"variable {name}"))
        if value:
            self._sensitive.add(value)
            self._labels.setdefault(value, f"${{env:{name}}}")
        return value

    def _file_path(self, name: str) -> Path:
        path = Path(name).expanduser()
        if not path.is_absolute():
            path = self._settings.path.parent / path
        return path

    def output_path(self, reference: Reference) -> Path:
        """The file an ``${output:RUN/FILE}`` reference reads; nothing is read."""
        run, file = output_target(reference)
        return self._output_dir / run / file

    def redirect_output(self, run: str, file: str, path: Path) -> Path:
        """Read ``${output:RUN/FILE}`` from ``path`` for the rest of this command.

        For a file a run that did not succeed left in ``.failed/`` that a later run of
        the same command is still given on purpose (the views a deploy created in
        part, ``kasal.sdk.partial_deploy``). The run's folder is not changed: its last
        good outputs stay what ``--resume`` and the next command read. Returns the
        usual path, which reads ``path`` from now on.
        """
        usual = self.output_path(Reference("output", f"{run}/{file}"))
        self._redirects[usual] = Path(path)
        return usual

    def note_output(self, reference: Reference) -> None:
        """Note, once per run, that the outputs a reference reads are older
        than a failed run of the same folder. Only a warning: nothing is blocked.
        """
        folder = self.output_path(reference).parent
        if folder in self._stale_seen:
            return
        run, _ = output_target(reference)
        label = run if folder == self._output_dir / run else f"{run} [{folder.name}]"
        note = stale_note(folder, label)
        if note is None:
            return
        self._stale_seen.add(folder)
        self._stale_pending.append(str(scrub(note, sorted(self.sensitive_values()))))

    def take_stale_notes(self) -> list[str]:
        """The notes found since the last call, each returned once.

        Called once per run, so every run that reads a folder's stale outputs is told,
        not only the first (``benchmark`` after ``generate`` read the same config)."""
        notes = list(self._stale_pending)
        # Cleared in place: a model's resolver shares these.
        self._stale_pending.clear()
        self._stale_seen.clear()
        return notes

    @staticmethod
    def _read(reference: Reference, path: Path, why: str = "") -> str:
        if not path.is_file():
            raise ResolutionError(f"{reference}: {path} is not a file{why}")
        try:
            if path.stat().st_size > MAX_FILE_BYTES:
                raise ResolutionError(
                    f"{reference}: {path} is larger than "
                    f"{MAX_FILE_BYTES // (1024 * 1024)} MB, too large for a tool setting"
                )
            return path.read_text(encoding="utf-8")
        except (OSError, UnicodeDecodeError) as error:
            raise ResolutionError(
                f"{reference}: {path} cannot be read ({type(error).__name__})"
            ) from None

    def _secret_problem(self, name: str) -> str | None:
        """Why the secret cannot be looked up, without looking it up."""
        if self._env.get(secret_env_name(name)):
            return None
        secrets = self._settings.secrets
        if name not in secrets.keys:
            return (
                f"${{secret:{name}}}: '{name}' is not listed under secrets.keys "
                f"and {secret_env_name(name)} is not set"
            )
        if not secrets.scope and self._reader is None:
            return (
                f"${{secret:{name}}}: secrets.scope is empty and "
                f"{secret_env_name(name)} is not set"
            )
        return None

    def _scope_reader(self) -> SecretReader:
        if self._reader is None:
            databricks = self._settings.databricks
            # auth: env names no profile anywhere, so a CI job with only a
            # service principal in its environment can read the scope.
            profile = databricks.profile if databricks.auth == "profile" else None
            self._reader = databricks_secret_reader(
                profile, self._settings.secrets.scope
            )
        return self._reader

    def _secret_source(self, name: str) -> str:
        """Where a secret is read from, for a message: the variable or the scope key."""
        env_name = secret_env_name(name)
        if self._env.get(env_name):
            return f"environment variable {env_name}"
        key = self._settings.secrets.keys.get(name, name)
        return f"key '{key}' of the secret scope"

    def _secret(self, name: str) -> str:
        value = self._env.get(secret_env_name(name)) or self._secrets.get(name)
        if value and is_short_secret(value):
            raise ResolutionError(
                _too_short(f"${{secret:{name}}}", self._secret_source(name))
            )
        if not value:
            problem = self._secret_problem(name)
            if problem:
                raise ResolutionError(problem)
            key = self._settings.secrets.keys[name]
            try:
                value = self._scope_reader()(key)
            except ResolutionError:
                raise
            except (
                Exception
            ) as error:  # noqa: BLE001 - a custom reader may raise anything
                raise ResolutionError(
                    f"${{secret:{name}}}: key '{key}' cannot be read "
                    f"({type(error).__name__})"
                ) from None
            if not isinstance(value, str) or not value:
                raise ResolutionError(f"${{secret:{name}}}: key '{key}' is empty")
            if is_short_secret(value):
                raise ResolutionError(
                    _too_short(f"${{secret:{name}}}", self._secret_source(name))
                )
            self._secrets[name] = value
        self._sensitive.add(value)
        self._labels.setdefault(
            value, f"${{secret:{name}}} ({self._secret_source(name)})"
        )
        return value

    def _lookup(self, reference: Reference) -> Any:
        if reference.kind == "var":
            return self._variable(reference.name)
        if reference.kind == "env":
            return self._environment(reference.name)
        if reference.kind == "file":
            return self._read(reference, self._file_path(reference.name))
        if reference.kind == "output":
            usual = self.output_path(reference)
            path = self._redirects.get(usual)
            if path is None:
                # A redirected file is the one wanted: no "last run failed" warning.
                self.note_output(reference)
                path = usual
            return self._read(reference, path, withheld_note(path))
        return self._secret(reference.name)

    # -- values ------------------------------------------------------------

    def _text(self, text: str) -> Any:
        parts = _parts(text)
        if len(parts) == 1 and isinstance(parts[0], Reference):
            # The whole value is one reference: a variable keeps its type, so
            # `${var:inner_dim_joins}` can be a list and `${var:dry_run}` a bool.
            return self._lookup(parts[0])
        pieces: list[str] = []
        for part in parts:
            if not isinstance(part, Reference):
                pieces.append(part)
                continue
            value = self._lookup(part)
            if value is None:
                # `catalog:` with no value: inside longer text it would be the word "None".
                raise ResolutionError(
                    f"{part}: the value is empty — set it in kasal.yml or with --var"
                )
            pieces.append(str(value))
        return "".join(pieces)

    def resolve(self, value: Any) -> Any:
        """A copy of ``value`` with every reference replaced.

        Works through dicts and lists; keys are left alone. Raises
        ``ResolutionError`` for the first reference that cannot be resolved.
        """
        if isinstance(value, str):
            return self._text(value)
        if isinstance(value, Mapping):
            return {key: self.resolve(item) for key, item in value.items()}
        if isinstance(value, (list, tuple)):
            return [self.resolve(item) for item in value]
        return value

    def missing(
        self, value: Any, *, check_secrets: bool = False, outputs: bool = True
    ) -> list[str]:
        """What stands in the way of resolving ``value``; empty when nothing does.

        Secrets are not read unless ``check_secrets`` is set: by default this
        only checks that each one is named, so it works offline.

        With ``outputs=False`` an ``${output:RUN/FILE}`` reference is checked
        for its form only, not for the file: before a run starts, the file of
        an earlier run of the same invocation does not exist yet. The caller
        judges those with ``output_references``.
        """
        problems: dict[str, None] = {}
        references: dict[Reference, None] = {}
        for text in _walk(value):
            try:
                for part in _parts(text):
                    if isinstance(part, Reference):
                        references.setdefault(part)
            except ResolutionError as error:
                problems.setdefault(str(error))
        for reference in references:
            try:
                if reference.kind == "output" and not outputs:
                    output_target(reference)
                elif reference.kind != "secret":
                    self._lookup(reference)
                elif check_secrets:
                    self._secret(reference.name)
                else:
                    problem = self._secret_problem(reference.name)
                    if problem:
                        problems.setdefault(problem)
            except ResolutionError as error:
                problems.setdefault(str(error))
        return list(problems)

    def env_and_file_references(self, value: Any) -> list[ReferenceUse]:
        """The ``${env:…}`` and ``${file:…}`` references in ``value``, each once.

        These two take something from the machine the run starts on and hand it
        to the run: an environment variable, or any file the user can read. In a
        settings file someone else wrote, that is how a token or a private file
        would end up in a prompt or on a server, so a caller warns about them
        (always for a run's ``inputs``, and for a file outside the settings
        folder). Nothing is read. Raises ``ResolutionError`` for a malformed
        reference.
        """
        folder = self._settings.path.parent.resolve()
        uses: list[ReferenceUse] = []
        for reference in find_references(value):
            if reference.kind == "env":
                uses.append(ReferenceUse(reference, outside=False))
            elif reference.kind == "file":
                path = self._file_path(reference.name)
                try:
                    inside = path.resolve().is_relative_to(folder)
                except (OSError, RuntimeError):  # a symlink loop: treat as outside
                    inside = False
                uses.append(ReferenceUse(reference, outside=not inside))
        return uses
