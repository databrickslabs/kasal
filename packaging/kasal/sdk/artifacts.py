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
    deployed_views.json, report_references.json, visual_mappings.json,
    dashboard.json, coverage.md    the deploy's and the dashboard steps' hand-over
                                   and result (``kasal.sdk.dashboard_files``)
    report.md                      the migration report
    review.csv                     one row per measure with status and reason
    scope.csv                      the report-scope decision per object

The three files of one view share a file name, the view name made safe and,
when long, cut and ended with a hash of the name (a view name has no length
limit a file name has). Views of every generator call
of the run are written; when two calls produced the same view, the later wins,
also when the later call left the view empty (it is then not written at all).
When the generator ran its reconciliation loop, the loop's answer comes last: a
view it healed after a failed deploy is written as healed, as it was deployed,
and only the views that answer ends with are written (a view of an earlier pass
of the loop that its answer does not list is not written).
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
  occurs, also in its JSON-escaped, URL-quoted and base64 forms (``scrub``); a
  value that spans lines (a key's PEM body) is found whatever white space a tool
  put between its lines.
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

import hashlib
import json
import os
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Collection, Iterable, Mapping, Sequence

from kasal.sdk.dashboard_files import CONSUMED_FILES, DASHBOARD_FILES, dashboard_texts
from kasal.sdk.handoff import (
    CONFIG_KEY,
    HANDOFF_FILES,
    SOURCE_LAYER_FILE,
    handoff_texts,
    live_config_answer,
    source_layer_text,
)
from kasal.sdk.redaction import (
    MIN_SECRET_LENGTH,
    REDACTED,
    Needles,
    environment_secrets,
    holds_secret,
    redact_text,
    redacted,
    scrub,
    scrub_text,
    scrubbed,
)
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
        SOURCE_LAYER_FILE,
        *DASHBOARD_FILES,
    }
)
#: Folders a run can leave, one file per metric view in each.
ARTIFACT_FOLDERS = ("metric_views", "sql", "mappings")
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
# A view's file name: its stem (ASCII after _UNSAFE) plus at most 23 characters of
# suffix (".mapping_candidates.yml") and a "_<n>" for a repeated stem, well below
# the 255 bytes of a file name.
_MAX_STEM = 160
_STEM_HASH = 10
_MAX_JSON_DEPTH = 6
_PRIVATE_DIR = 0o700
_PRIVATE_FILE = 0o600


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


def _is_loop_answer(answer: Mapping[str, Any]) -> bool:
    """The answer of the generate, deploy and compare loop (``ucmv_iterative_recon``):
    its ``yaml`` is what the loop deployed, after healing the views that failed."""
    return "stop_reason" in answer and isinstance(answer.get("cycles"), list)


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


_EMPTY: tuple[object, ...] = (None, "", {}, [])


def _final_views(answer: Mapping[str, Any]) -> set[str] | None:
    """The views the reconciliation loop's answer ends with: its ``yaml`` (what it
    deployed, the refused views already left out). None for any other answer."""
    if not _is_loop_answer(answer):
        return None
    definitions = answer.get("yaml")
    if not isinstance(definitions, Mapping):
        return set()
    return {str(name) for name, content in definitions.items() if content not in _EMPTY}


def _merged(
    rows: Sequence[Mapping[str, Any]],
    key: str,
    final: Collection[str] | None = None,
) -> dict[str, Any]:
    """One mapping by view from every row; a later row replaces an earlier view.

    With ``final`` (the views the loop's answer ends with, ``_final_views``), only
    those views are kept: a view an earlier generator pass of the loop produced and
    a later pass did not is not what the run ended with, whether or not a row says
    so, and a deploy step would fail on it.

    A view whose definition a later row lists as empty is gone, with its
    statement and its mapping: that call rebuilt the view and found nothing to
    put into it (its measures did not survive a check an earlier call could
    not make), so the earlier definition is not what the run produced and must
    not reach ``metric_views.json`` as something to deploy. The same holds for a view
    the reconciliation loop lists under ``deploy_refused``: it failed to deploy and was
    not healed, so a deploy step would fail on it.
    """
    merged: dict[str, Any] = {}
    for row in rows:
        definitions = row.get("yaml")
        emptied = (
            {str(name) for name, content in definitions.items() if content in _EMPTY}
            if isinstance(definitions, dict)
            else set()
        )
        # The loop's views the warehouse refused, healing included: gone as well.
        refused = row.get("deploy_refused")
        if isinstance(refused, dict):
            emptied |= {str(name) for name in refused}
        for name in emptied:
            merged.pop(name, None)
        items = row.get(key)
        if isinstance(items, dict):
            merged.update(
                {
                    str(name): content
                    for name, content in items.items()
                    if content not in _EMPTY and str(name) not in emptied
                }
            )
    if final is not None:
        merged = {name: content for name, content in merged.items() if name in final}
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
    folder is cleared when a successful run's outputs replace it (``publish`` in
    ``kasal.sdk.staging``, before the new files are moved in). Only what this module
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
    # Every entry is checked before the first one is removed: a refused run
    # then removes nothing at all.
    doomed: list[Path] = []
    for name in sorted(ARTIFACT_FILES):
        path = folder / name
        if path.is_symlink():
            raise OutputError(f"refusing to remove a symbolic link: {path}")
        if path.is_file():
            doomed.append(path)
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
                doomed.append(path)
    try:
        for path in doomed:
            path.unlink()
        for name in ARTIFACT_FOLDERS:
            sub = folder / name
            if sub.is_dir() and not any(sub.iterdir()):
                sub.rmdir()
    except OSError as error:
        raise OutputError(
            f"an earlier run's files in {folder} could not be removed "
            f"({type(error).__name__})"
        ) from None


def _bounded(stem: str, name: str) -> str:
    """``stem`` cut to ``_MAX_STEM`` characters, ending in a hash of the whole view
    name so that two long names that share their beginning stay apart. A file
    name has at most 255 bytes on the usual file systems; a view name has no
    such limit, and ``open`` failed with "File name too long" on one."""
    if len(stem) <= _MAX_STEM:
        return stem
    digest = hashlib.sha256(name.encode("utf-8")).hexdigest()[:_STEM_HASH]
    return f"{stem[: _MAX_STEM - _STEM_HASH - 1].rstrip('._')}_{digest}"


def _file_stems(names: Iterable[str]) -> dict[str, str]:
    """A safe, distinct file name (without suffix) for every view name, never
    longer than ``_MAX_STEM`` characters (``_bounded``)."""
    stems: dict[str, str] = {}
    used: set[str] = set()
    for name in names:
        if name in stems:
            continue
        stem = _bounded(_UNSAFE.sub("_", name).strip("._") or "view", name)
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
    needles: Needles,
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
            if holds_secret(text, needles):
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


def _write_dashboard_files(
    writer: _Writer, result: Any, answers: Sequence[Mapping[str, Any]], needles: Needles
) -> list[str]:
    """The deploy's and the dashboard steps' files (``kasal.sdk.dashboard_files``);
    returns the consumed ones held back for holding a credential."""
    held: list[str] = []
    for name, text in dashboard_texts(result, answers).items():
        if name not in CONSUMED_FILES:
            writer.write(name, scrub_text(text, needles))
        elif holds_secret(text, needles):
            held.append(name)
        else:
            writer.write(name, text)
    return held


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
    left alone. The runner writes into a staging folder and decides afterwards
    (``kasal.sdk.staging``) whether these files replace the last run's outputs,
    so a file of an earlier run is never taken for this run's.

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
    needles = Needles(secrets)
    redactions: list[str] = []

    def clean(value: Any, where: str) -> Any:
        # Known values first, whole: replacing by key first can cut a value in
        # two at a space and leave its tail behind.
        return redacted(scrubbed(value, needles), where, redactions)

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
    # The history rows are the stored truth; the live answer is the fallback. The answer
    # of the reconciliation loop comes after every row: its views are the ones it
    # deployed, healed where a deploy failed (the loop also stores them as the newest row).
    # Of the loop's run only the views its answer ends with are written.
    final = _final_views(answer)
    source: Sequence[Mapping[str, Any]] = (
        [*stored, answer]
        if final is not None
        else stored if _merged(stored, "yaml") else [answer]
    )
    skipped = _write_views(
        writer,
        _merged(source, "yaml", final),
        _merged(source, "sql", final),
        _merged(source, "pbi_ucmv_mapping", final)
        or _merged([answer], "pbi_ucmv_mapping", final),
        needles,
    )

    def shown(texts: Iterable[str]) -> list[str]:
        return [redact_text(scrub_text(text, needles))[0] for text in texts]

    flags = tool_flags(result, answers)
    live = live_config_answer(result, answers)
    consumed = _consumed_files(history, live)
    handoff = set(HANDOFF_FILES.values())
    # A partial read: what the next run would build on is not written at all.
    layer = source_layer_text(answer)
    withheld = sorted(consumed) if flags.degraded else []
    if flags.degraded and layer is not None:
        withheld = sorted([*withheld, SOURCE_LAYER_FILE])
    for name, text in consumed.items():
        if name in withheld:
            continue
        if holds_secret(text, needles):
            skipped.append(name)
        else:
            # A hand-off file is the value and nothing else: the generator
            # tells "no measures handed over" by the exact text `[]`.
            writer.write(name, text, exact=name in handoff)

    if layer is not None and SOURCE_LAYER_FILE not in withheld:
        if holds_secret(layer, needles):
            skipped.append(SOURCE_LAYER_FILE)
        else:
            writer.write(SOURCE_LAYER_FILE, layer)

    reports = _report_texts(answer)
    for name, text in reports.items():
        writer.write(name, scrub_text(text, needles))
    skipped += _write_dashboard_files(writer, result, answers, needles)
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

    # In run order: the trace's answers first, the result (a flow's LAST crew) after
    # them, so the reason names the failure that came first, not what it left behind.
    found = [error for other in answers for error in tool_errors(other)]
    errors = shown(dict.fromkeys(found + tool_errors(result)))
    warnings, degraded = shown(flags.warnings), shown(flags.degraded)
    record["tool_errors"] = errors
    if errors and str(record.get("status") or "").upper() == "COMPLETED":
        # ``status`` is the server's: it ran the crew to its end ("Crew execution completed").
        # A tool failed, so the command's verdict is FAILED; said here too, with the reason,
        # so the record alone does not read as a success.
        record["outcome"] = "FAILED"
        record["outcome_reason"] = f"a tool reported an error: {errors[0]}"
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
