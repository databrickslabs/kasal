"""What a finished run leaves on disk.

A run's deliverables are in two places on the server. The run record holds the
result as the agent returned it. The conversion tools additionally store what
they produced (metric-view YAML and SQL, the proposed pipeline configuration)
in the conversion history, keyed by the run. The history is the reliable
source: a flow's result is the answer of its LAST crew, while each tool call
inside it still wrote its history row.

Files written, each only when the run has it::

    result.json                    the run: id, status, error, result, and the
                                   lists described below
    traces.jsonl                   one trace event per line
    metric_views/<view>.yml        one metric-view definition per view
    metric_views.json              {view name: definition}, as the deployer takes it
    sql/<view>.sql                 the statement that deploys that view
    mappings/<view>.mapping_candidates.yml   draft Power BI <-> metric view mapping
    pipeline_config.json           the proposed pipeline configuration
    measures.json, mquery.json, relationships.json, visual_usage_index.json,
    implicit_column_measures.json, report_scope.json
                                   what the config generator read from the
                                   model, for the generator (``kasal.sdk.handoff``)
    report.md                      the migration report
    review.csv                     one row per measure with status and reason
    scope.csv                      the report-scope decision per object

The three files of one view share a file name. Views of every generator call
of the run are written; when two calls produced the same view, the later wins.
The generator's worklist of measures it could not place
(``none_allocated_measures``) is written as a file like a view, and left out of
``metric_views.json``: it is not something to deploy.

``pipeline_config.json`` comes from the history row the config generator
stores; when the run has none (storing it is allowed to fail), from the
generator's answer in the result or the trace. The six hand-off files exist
only in that answer (the history row holds the measures in another shape), so
they are taken from the result, or from the trace of the tool call.

``report.md``, ``review.csv`` and ``scope.csv`` exist only in the generator's
live answer; the history does not store them. They are taken from the run's
result, or from the trace of the tool call when the result is another crew's
answer (a flow). When neither holds the answer whole, ``result.json`` names
them under ``unavailable`` instead of leaving their absence unexplained.

**Credentials.** The run's inputs are never written: they hold the tool
settings the run was started with.

- ``result.json``, ``traces.jsonl`` and the three report files are records to
  read. In them every value passed as ``secrets`` is replaced wherever it
  occurs, also in its JSON-escaped, URL-quoted and base64 forms (``scrub``).
  In ``result.json`` and ``traces.jsonl`` a value under a key that names a
  credential (``settings.is_secret_key``) is replaced as well, also where key
  and value appear inside text, and ``result.json`` lists where under
  ``redactions``.
- Metric-view definitions, their SQL, the mappings, ``metric_views.json``,
  ``pipeline_config.json`` and the hand-off files are data the next step
  consumes, so they are never
  rewritten and never judged by key names (a measure called ``Token Count`` is
  not a credential). One that contains a value from ``secrets`` is **not
  written**; it is named under ``skipped`` and the caller must treat the run
  as failed.

**Tool failures** are recognised by ``kasal.sdk.tool_errors``, in the run's
result and in the answers of the tool calls its trace records. What a tool
flagged without failing is read by ``kasal.sdk.tool_flags``: its warnings go to
``tool_warnings``; when it read the model only in part (``degraded``),
``pipeline_config.json`` and the hand-off files are not written and are named
under ``withheld``, so that a later run cannot build on them unnoticed.
"""

from __future__ import annotations

import base64
import json
import os
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Collection, Iterable, Mapping, Sequence
from urllib.parse import quote, quote_plus

from kasal.sdk.handoff import (
    CONFIG_KEY,
    HANDOFF_FILES,
    handoff_texts,
    live_config_answer,
)
from kasal.sdk.settings import is_secret_key
from kasal.sdk.tool_errors import (
    CATCH_ALL_VIEW,
    as_json_object,
    tool_errors,
    trace_tool_answers,
    unwrapped,
)
from kasal.sdk.tool_flags import tool_flags

__all__ = [
    "ARTIFACT_FILES",
    "ARTIFACT_FOLDERS",
    "MIN_SECRET_LENGTH",
    "REDACTED",
    "OutputError",
    "WrittenOutputs",
    "environment_secrets",
    "remove_previous_outputs",
    "scrub",
    "tool_errors",
    "write_private_file",
    "write_run_outputs",
]

REDACTED = "***REDACTED***"
#: Files a run can leave directly in its folder (`${output:RUN/FILE}` names one).
ARTIFACT_FILES = frozenset(
    {
        "result.json",
        "traces.jsonl",
        "metric_views.json",
        "pipeline_config.json",
        "report.md",
        "review.csv",
        "scope.csv",
        *HANDOFF_FILES.values(),
    }
)
#: Folders a run can leave, one file per metric view in each.
ARTIFACT_FOLDERS = ("metric_views", "sql", "mappings")
MIN_SECRET_LENGTH = 4
#: Environment variables that hold a Databricks credential when they are set.
CREDENTIAL_VARIABLES = (
    "DATABRICKS_TOKEN",
    "DATABRICKS_CLIENT_SECRET",
    "DATABRICKS_API_KEY",
)
# What the writer puts into each folder; nothing else is ever removed from one.
_FOLDER_SUFFIXES = {"metric_views": ".yml", "sql": ".sql", "mappings": ".yml"}

_RUN_FIELDS = (
    "execution_id",
    "status",
    "error",
    "run_name",
    "execution_type",
    "crew_id",
    "flow_id",
    "model",
    "created_at",
    "started_at",
    "completed_at",
)
_REPORT_FILES = {
    "report.md": "migration_report",
    "review.csv": "review_csv",
    "scope.csv": "report_scope",
}
_UNSAFE = re.compile(r"[^A-Za-z0-9._-]+")
_MAX_JSON_DEPTH = 6
_PRIVATE_DIR = 0o700
_PRIVATE_FILE = 0o600
# "key": "value" inside text, also where the quotes are JSON-escaped (\" or
# \\\"). The run of backslashes is bounded: an unbounded one makes a long row of
# backslashes quadratic to search.
_QUOTED_PAIR = re.compile(
    r"""(?P<kq>\\{0,7}["'])(?P<key>[A-Za-z0-9_.\-]{1,80})(?P=kq)(?P<sep>\s*:\s*)"""
    r"""(?P<vq>\\{0,7}["'])(?P<value>.*?)(?<!\\)(?P=vq)""",
    re.DOTALL,
)
# key: and key= without quotes (YAML, query strings, log lines). Only the key
# is matched here, so that `https:` does not take the rest of an address with it.
_BARE_KEY = re.compile(r"(?<![A-Za-z0-9_.\-])(?P<key>[A-Za-z0-9_.\-]{1,80})\s*[:=]\s*")
_BARE_VALUE = re.compile(r"""[^\s"'\\,;&{}\[\]()]+""")
_NOT_A_CREDENTIAL = re.compile(
    r"^(?:-?\d+(?:\.\d+)?|true|false|null|none|yes|no)$", re.I
)


class OutputError(RuntimeError):
    """The output folder cannot be used safely.

    A symbolic link is where a folder or file would be written or removed, or a
    file of an earlier run could not be removed.
    """


@dataclass(frozen=True)
class WrittenOutputs:
    """What ``write_run_outputs`` did.

    Attributes:
        files: Every file written, as absolute paths.
        skipped: Deliverables that were not written because they contain a
            value from ``secrets``. Not empty means the run must fail.
        tool_errors: Failures the run's tools reported in their answers (see
            the module docstring). Not empty means the run did not do its work,
            whatever its status says.
        tool_warnings: What the tools flagged and did not fail on.
        degraded: Inputs a tool could not read although the model has them
            (``kasal.sdk.tool_flags``). Not empty means the run must fail.
        withheld: Files for the next run that were not written for that reason.
    """

    files: tuple[Path, ...]
    skipped: tuple[str, ...]
    tool_errors: tuple[str, ...]
    tool_warnings: tuple[str, ...] = ()
    degraded: tuple[str, ...] = ()
    withheld: tuple[str, ...] = ()


# --------------------------------------------------------------------------
# credentials
# --------------------------------------------------------------------------


def _forms(secret: str) -> set[str]:
    """The ways one secret can appear in text that was encoded on its way here."""
    raw = secret.encode("utf-8")
    encoded = {
        base64.b64encode(raw).decode("ascii"),
        base64.urlsafe_b64encode(raw).decode("ascii"),
    }
    forms = {
        secret,
        json.dumps(secret)[1:-1],
        json.dumps(secret, ensure_ascii=False)[1:-1],
        # escaped twice: JSON text carried inside a JSON string
        json.dumps(json.dumps(secret)[1:-1])[1:-1],
        quote(secret, safe=""),
        quote_plus(secret),
        *encoded,
        *(form.rstrip("=") for form in encoded),
    }
    return {form for form in forms if len(form) >= MIN_SECRET_LENGTH}


def _needles(secrets: Collection[str]) -> list[str]:
    """Every form of every usable secret, longest first so none is cut in half.

    A value is searched for without the white space around it: a credential
    read from a file or a variable often ends in a newline, and what a server
    echoes back does not.
    """
    found: set[str] = set()
    for secret in secrets:
        if not isinstance(secret, str):
            continue
        value = secret.strip()
        if len(value) >= MIN_SECRET_LENGTH:
            found |= _forms(value)
    return sorted(found, key=len, reverse=True)


def environment_secrets(env: Mapping[str, str] | None = None) -> set[str]:
    """The Databricks credentials the environment holds, to pass as ``secrets``.

    A run signed in from the environment (``databricks.auth: env``) never
    names its credential in the settings file, so nothing else would know to
    look for it in what the server sends back.

    Args:
        env: The environment to read; this process's when ``None``.
    """
    values = os.environ if env is None else env
    found = {str(values.get(name) or "").strip() for name in CREDENTIAL_VARIABLES}
    return {value for value in found if len(value) >= MIN_SECRET_LENGTH}


def _scrub_text(text: str, needles: Sequence[str]) -> str:
    for needle in needles:
        if needle in text:
            text = text.replace(needle, REDACTED)
    return text


def _scrubbed(value: Any, needles: Sequence[str]) -> Any:
    if isinstance(value, str):
        return _scrub_text(value, needles)
    if isinstance(value, Mapping):
        return {
            _scrubbed(key, needles): _scrubbed(item, needles)
            for key, item in value.items()
        }
    if isinstance(value, (list, tuple)):
        return [_scrubbed(item, needles) for item in value]
    return value


def scrub(value: Any, secrets: Collection[str]) -> Any:
    """A copy of ``value`` with every occurrence of each secret replaced.

    Works through mappings (keys and values), lists and text. A secret is also
    found in its JSON-escaped, URL-quoted and base64 forms, because a tool's
    answer travels as text inside JSON and may quote a request it made.
    White space around a secret is ignored. A secret shorter than
    ``MIN_SECRET_LENGTH`` characters is not searched for: it would match
    ordinary words.

    This finds a secret that was encoded as a whole. It cannot find one that
    was encoded together with other text (base64 of a longer string).
    """
    needles = _needles(secrets)
    return _scrubbed(value, needles) if needles else value


def _holds_secret(text: str, needles: Sequence[str]) -> bool:
    return any(needle in text for needle in needles)


def _is_credential(key: str, value: str) -> bool:
    return (
        bool(value)
        and value != REDACTED
        and is_secret_key(key)
        and not _NOT_A_CREDENTIAL.match(value)
    )


def _redact_text(text: str) -> tuple[str, bool]:
    """Replace the value of every credential-named ``key: value`` pair in text."""
    changed = False

    def quoted(match: re.Match[str]) -> str:
        nonlocal changed
        if not _is_credential(match["key"], match["value"]):
            return match[0]
        changed = True
        key = f"{match['kq']}{match['key']}{match['kq']}"
        return f"{key}{match['sep']}{match['vq']}{REDACTED}{match['vq']}"

    text = _QUOTED_PAIR.sub(quoted, text)
    pieces: list[str] = []
    position = 0
    for found in _BARE_KEY.finditer(text):
        # The key is judged before its value is read: reading the value of
        # every `word:` in a long text is what makes this slow.
        if found.start() < position or not is_secret_key(found["key"]):
            continue
        value = _BARE_VALUE.match(text, found.end())
        if value is None or not _is_credential(found["key"], value[0]):
            continue
        pieces += [text[position : found.end()], REDACTED]
        position = value.end()
        changed = True
    pieces.append(text[position:])
    return "".join(pieces), changed


def _redacted(value: Any, where: str, found: list[str]) -> Any:
    """A copy of ``value`` with credential values replaced; ``found`` gets their paths."""
    if isinstance(value, Mapping):
        clean: dict[str, Any] = {}
        for key, item in value.items():
            path = f"{where}.{key}" if where else str(key)
            if is_secret_key(str(key)) and isinstance(item, str) and item:
                clean[key] = REDACTED
                found.append(path)
            else:
                clean[key] = _redacted(item, path, found)
        return clean
    if isinstance(value, (list, tuple)):
        return [
            _redacted(item, f"{where}[{index}]", found)
            for index, item in enumerate(value)
        ]
    if isinstance(value, str):
        text, changed = _redact_text(value)
        if changed:
            found.append(f"{where} (inside the text)")
        return text
    return value


# --------------------------------------------------------------------------
# reading the run's answer
# --------------------------------------------------------------------------


def _metric_view_payload(value: Any, depth: int = 0) -> dict[str, Any] | None:
    """The metric-view generator's answer inside a value, wherever it sits.

    The answer can be nested (a flow's crews, a trace's output), sometimes as
    text; the shape (``yaml`` and ``sql``, both by view) is what identifies it.
    """
    if depth > _MAX_JSON_DEPTH:
        return None
    if isinstance(value, str):
        parsed = as_json_object(value)
        return _metric_view_payload(parsed, depth + 1) if parsed is not None else None
    if isinstance(value, Mapping):
        if isinstance(value.get("yaml"), dict) and isinstance(value.get("sql"), dict):
            return dict(value)
        children: Iterable[Any] = value.values()
    elif isinstance(value, (list, tuple)):
        children = value
    else:
        return None
    for child in children:
        found = _metric_view_payload(child, depth + 1)
        if found is not None:
            return found
    return None


def _generator_answer(
    result: Any, traces: Sequence[Mapping[str, Any]]
) -> dict[str, Any]:
    """The generator's live answer: from the result, else from the newest trace holding it."""
    found = _metric_view_payload(result)
    if found is not None:
        return found
    for trace in reversed(list(traces)):
        found = _metric_view_payload(trace)
        if found is not None:
            return found
    return {}


def _rows(
    history: Sequence[Mapping[str, Any]], target_format: str
) -> list[dict[str, Any]]:
    """``output_data`` of the history rows of one kind, oldest first."""
    rows = [
        row
        for row in history
        if row.get("target_format") == target_format
        and isinstance(row.get("output_data"), dict)
    ]
    rows.sort(key=lambda row: (str(row.get("created_at") or ""), row.get("id") or 0))
    return [dict(row["output_data"]) for row in rows]


def _merged(rows: Sequence[Mapping[str, Any]], key: str) -> dict[str, Any]:
    """One mapping by view from every row; a later row replaces an earlier view."""
    merged: dict[str, Any] = {}
    for row in rows:
        items = row.get(key)
        if isinstance(items, dict):
            merged.update(
                {
                    str(name): content
                    for name, content in items.items()
                    if content not in (None, "", {}, [])
                }
            )
    return merged


def _text(value: Any) -> str:
    return (
        value
        if isinstance(value, str)
        else json.dumps(value, indent=2, ensure_ascii=False)
    )


# --------------------------------------------------------------------------
# writing
# --------------------------------------------------------------------------


def _output_folder(out_dir: Path, root: Path | None) -> Path:
    """``out_dir`` as an absolute path, after checking no symbolic link leads to it.

    The folder itself is always checked. With ``root`` (the folder all runs
    write below), every folder between ``root`` and ``out_dir`` is checked too;
    ``root`` is the caller's own choice and may be a link.
    """
    given = Path(out_dir).expanduser().absolute()
    if given.is_symlink():
        raise OutputError(f"the output folder is a symbolic link: {given}")
    if root is not None:
        base = Path(root).expanduser().absolute()
        try:
            below = given.relative_to(base)
        except ValueError:
            raise OutputError(f"{given} is not inside {base}") from None
        step = base
        for part in below.parts:
            if part == "..":
                raise OutputError(f"{given} is not inside {base}")
            step = step / part
            if step.is_symlink():
                raise OutputError(f"a symbolic link is on the way to {given}: {step}")
    return given


class _Writer:
    """Writes files below one directory and nowhere else, for the owner only."""

    def __init__(self, out_dir: Path, root: Path | None = None) -> None:
        self.root = _output_folder(out_dir, root)
        self.root.mkdir(parents=True, exist_ok=True, mode=_PRIVATE_DIR)
        self.written: list[Path] = []

    def _folder(self, relative: Path) -> Path:
        """The folder a file goes into, created step by step and never through a link."""
        folder = self.root
        for part in relative.parts[:-1]:
            folder = folder / part
            if folder.is_symlink():
                raise OutputError(
                    f"refusing to write through a symbolic link: {folder}"
                )
            folder.mkdir(exist_ok=True, mode=_PRIVATE_DIR)
        return folder

    def write(self, relative: str, text: str, *, exact: bool = False) -> None:
        """Write one file; ``exact`` leaves out the newline other files end with."""
        parts = Path(relative)
        if parts.is_absolute() or ".." in parts.parts:
            raise OutputError(f"refusing to write outside {self.root}: {relative}")
        path = self._folder(parts) / parts.name
        if path.is_symlink():
            raise OutputError(f"refusing to write through a symbolic link: {path}")
        flags = os.O_WRONLY | os.O_CREAT | os.O_TRUNC | getattr(os, "O_NOFOLLOW", 0)
        descriptor = os.open(path, flags, _PRIVATE_FILE)
        with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
            # a file that existed keeps its old mode otherwise
            if hasattr(os, "fchmod"):
                os.fchmod(handle.fileno(), _PRIVATE_FILE)
            handle.write(text if exact or text.endswith("\n") else text + "\n")
        self.written.append(path)


def write_private_file(
    out_dir: Path, name: str, text: str, *, root: Path | None = None
) -> Path:
    """Write one file as a run's outputs are written: for the owner only, into
    a real folder, never through a symbolic link (``OutputError`` otherwise)."""
    writer = _Writer(Path(out_dir), root)
    writer.write(name, text)
    return writer.written[0]


def remove_previous_outputs(out_dir: Path, *, root: Path | None = None) -> None:
    """Remove what an earlier run wrote into ``out_dir``, and nothing else.

    A file left by an earlier run could be taken for this run's, so a run's
    folder is cleared before its outputs are written. Only what this module
    writes is removed: the files named in ``ARTIFACT_FILES``, and inside each
    folder of ``ARTIFACT_FOLDERS`` the files with the suffix the writer gives
    them; a folder is removed when that leaves it empty. Anything else in the
    folder (a note, a reviewed copy, a file of another tool) stays, and no
    folder is ever removed with its content. A folder that does not exist is
    fine.

    Args:
        out_dir: The run's output folder.
        root: The folder all runs write below. When given, no symbolic link
            may lie between it and ``out_dir``.

    Raises:
        OutputError: ``out_dir`` or an entry to remove is a symbolic link (the
            link is left in place), or a file could not be removed. What was
            removed before the failure stays removed.
    """
    folder = _output_folder(out_dir, root)
    if not folder.is_dir():
        return
    try:
        for name in sorted(ARTIFACT_FILES):
            path = folder / name
            if path.is_symlink():
                raise OutputError(f"refusing to remove a symbolic link: {path}")
            if path.is_file():
                path.unlink()
        for name in ARTIFACT_FOLDERS:
            sub = folder / name
            if sub.is_symlink():
                raise OutputError(f"refusing to empty a symbolic link: {sub}")
            if not sub.is_dir():
                continue
            for path in sorted(sub.iterdir()):
                if path.is_symlink():
                    raise OutputError(f"refusing to remove a symbolic link: {path}")
                if path.is_file() and path.name.endswith(_FOLDER_SUFFIXES[name]):
                    path.unlink()
            if not any(sub.iterdir()):
                sub.rmdir()
    except OSError as error:
        raise OutputError(
            f"an earlier run's files in {folder} could not be removed "
            f"({type(error).__name__})"
        ) from None


def _file_stems(names: Iterable[str]) -> dict[str, str]:
    """A safe, distinct file name (without suffix) for every view name."""
    stems: dict[str, str] = {}
    used: set[str] = set()
    for name in names:
        if name in stems:
            continue
        stem = _UNSAFE.sub("_", name).strip("._") or "view"
        unique, count = stem, 1
        while unique.lower() in used:
            count += 1
            unique = f"{stem}_{count}"
        used.add(unique.lower())
        stems[name] = unique
    return stems


def _write_views(
    writer: _Writer,
    definitions: Mapping[str, Any],
    statements: Mapping[str, Any],
    mappings: Mapping[str, Any],
    needles: Sequence[str],
) -> list[str]:
    """Write the per-view files and ``metric_views.json``; return what was held back."""
    stems = _file_stems([*definitions, *statements, *mappings])
    skipped: list[str] = []
    deployable: dict[str, str] = {}
    for folder, items, suffix in (
        ("metric_views", definitions, ".yml"),
        ("sql", statements, ".sql"),
        ("mappings", mappings, ".mapping_candidates.yml"),
    ):
        for name, content in items.items():
            relative = f"{folder}/{stems[name]}{suffix}"
            text = _text(content)
            if _holds_secret(text, needles):
                skipped.append(relative)
                continue
            writer.write(relative, text)
            if folder == "metric_views" and name != CATCH_ALL_VIEW:
                deployable[name] = text
    if deployable:
        writer.write(
            "metric_views.json", json.dumps(deployable, indent=2, ensure_ascii=False)
        )
    return skipped


def _report_texts(answer: Mapping[str, Any]) -> dict[str, str]:
    scope = answer.get("report_scope")
    texts = {
        "report.md": answer.get("migration_report"),
        "review.csv": answer.get("review_csv"),
        "scope.csv": scope.get("csv") if isinstance(scope, Mapping) else None,
    }
    return {
        name: text
        for name, text in texts.items()
        if isinstance(text, str) and text.strip()
    }


def _consumed_files(
    history: Sequence[Mapping[str, Any]], live: Mapping[str, Any]
) -> dict[str, str]:
    """``pipeline_config.json`` and the hand-off files: what the next run reads.

    The configuration is the newest stored one, else the one in the config
    generator's live answer; the hand-off values exist in that answer only.
    """
    stored = [
        row[CONFIG_KEY]
        for row in _rows(history, "pipeline_config")
        if row.get(CONFIG_KEY)
    ]
    config = stored[-1] if stored else live.get(CONFIG_KEY)
    texts = {"pipeline_config.json": _text(config)} if config is not None else {}
    return {**texts, **handoff_texts(live)}


def write_run_outputs(
    out_dir: Path,
    *,
    execution: Mapping[str, Any],
    history: Sequence[Mapping[str, Any]],
    traces: Sequence[Mapping[str, Any]],
    secrets: Collection[str] = (),
    root: Path | None = None,
) -> WrittenOutputs:
    """Write a run's results under ``out_dir`` and say what was written and what failed.

    Nothing is removed: a file of the same name is replaced, other files are
    left alone. Whoever starts a run clears its folder first
    (``remove_previous_outputs``), so that a file of an earlier run cannot be
    taken for this run's.

    Args:
        out_dir: Created when missing, for the owner only. May not be a
            symbolic link, and nothing is written through one below it.
        execution: The run record (``GET /executions/{id}``).
        history: The run's conversion-history rows.
        traces: The run's trace events.
        secrets: Every credential value the run was started with. Each is
            replaced in the records; a file the next step consumes that
            contains one is not written (see ``WrittenOutputs.skipped``).
        root: The folder all runs write below. When given, no symbolic link
            may lie between it and ``out_dir``.

    Raises:
        OutputError: a symbolic link is where a folder or file would be written.
    """
    writer = _Writer(Path(out_dir), root)
    needles = _needles(secrets)
    redactions: list[str] = []

    def clean(value: Any, where: str) -> Any:
        # Known values first, whole: replacing by key first can cut a value in
        # two at a space and leave its tail behind.
        return _redacted(_scrubbed(value, needles), where, redactions)

    result = unwrapped(execution.get("result"))
    record: dict[str, Any] = {
        name: execution[name] for name in _RUN_FIELDS if execution.get(name) is not None
    }
    record = clean(record, "run")
    record["result"] = clean(result, "result")

    if traces:
        lines = [
            json.dumps(
                clean(dict(trace), f"traces[{index}]"), ensure_ascii=False, default=str
            )
            for index, trace in enumerate(traces)
        ]
        writer.write("traces.jsonl", "\n".join(lines))

    answers, unreadable = trace_tool_answers(traces)
    answer = _generator_answer(result, traces)
    stored = _rows(history, "uc_metrics")
    # The history rows are the stored truth; the live answer is the fallback.
    source: Sequence[Mapping[str, Any]] = (
        stored if _merged(stored, "yaml") else [answer]
    )
    skipped = _write_views(
        writer,
        _merged(source, "yaml"),
        _merged(source, "sql"),
        _merged(source, "pbi_ucmv_mapping") or _merged([answer], "pbi_ucmv_mapping"),
        needles,
    )

    def shown(texts: Iterable[str]) -> list[str]:
        return [_redact_text(_scrub_text(text, needles))[0] for text in texts]

    flags = tool_flags(result, answers)
    live = live_config_answer(result, answers)
    consumed = _consumed_files(history, live)
    handoff = set(HANDOFF_FILES.values())
    # A partial read: what the next run would build on is not written at all.
    withheld = sorted(consumed) if flags.degraded else []
    for name, text in consumed.items():
        if name in withheld:
            continue
        if _holds_secret(text, needles):
            skipped.append(name)
        else:
            # A hand-off file is the value and nothing else: the generator
            # tells "no measures handed over" by the exact text `[]`.
            writer.write(name, text, exact=name in handoff)

    reports = _report_texts(answer)
    for name, text in reports.items():
        writer.write(name, _scrub_text(text, needles))
    # The generator ran (it stored views) but its live answer is not in the
    # result or a trace: say so, the three files exist nowhere else.
    unavailable = (
        sorted(set(_REPORT_FILES) - set(reports)) if stored and not answer else []
    )
    if consumed and not live:  # a stored configuration, and no live answer
        unavailable += sorted(HANDOFF_FILES.values())
    unavailable += [
        f"the answer of {tool} (the trace holds only its beginning, so it "
        "could not be checked for a failure)"
        for tool in unreadable
    ]

    found = tool_errors(result)
    for other in answers:
        found += tool_errors(other)
    errors = shown(dict.fromkeys(found))
    warnings, degraded = shown(flags.warnings), shown(flags.degraded)
    record["tool_errors"] = errors
    record["tool_warnings"] = warnings
    record["degraded"] = degraded
    record["withheld"] = withheld
    record["skipped"] = skipped
    record["unavailable"] = unavailable
    record["redactions"] = redactions
    writer.write(
        "result.json", json.dumps(record, indent=2, ensure_ascii=False, default=str)
    )
    return WrittenOutputs(
        files=tuple(writer.written),
        skipped=tuple(skipped),
        tool_errors=tuple(errors),
        tool_warnings=tuple(warnings),
        degraded=tuple(degraded),
        withheld=tuple(withheld),
    )
