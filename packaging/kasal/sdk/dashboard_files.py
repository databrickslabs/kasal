"""The files the deploy and the dashboard steps hand on, read from the tools' answers.

=========================  =================================  ==================
File                       From the answer of                 Read by
=========================  =================================  ==================
``deployed_views.json``    Metric View Deployer, a real       PBI Visual-UCMV
                           deploy: the views it created,      Mapper, as
                           ``deployment_results`` (with each  ``ucmv_output``
                           view's full name) and ``yaml``
``report_references.json`` Power BI Report References Tool    the mapper, as
                           (``output_format: json``): the     ``report_references
                           report's pages and visuals         _json``
``visual_mappings.json``   PBI Visual-UCMV Mapper: each       Databricks
                           visual and the view it maps to     Dashboard Creator
                           (``ucmv_view`` null: not mapped)
``dashboard.json``         Databricks Dashboard Creator: id,  you
                           URL, name, path, coverage
``coverage.md``            the same answer's                  you
                           ``coverage_report``: every visual
                           and what became of it
=========================  =================================  ==================

The first three are data the next step consumes: written as the tool gave
them, never rewritten, and not written at all when they hold a credential of
the run (``artifacts``). The last two are records to read and are scrubbed.

A deploy that is a dry run writes no ``deployed_views.json``: it created
nothing a dashboard could draw from.

A report that maps only in part is not a failure. The creator builds the
widgets of the visuals that map and lists every other one, with the reason, in
``coverage.md``. Only a report of which no visual maps leaves no dashboard to
create; the creator then answers with an error and the step fails.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping, Sequence

from kasal.sdk.outcomes import DashboardInfo
from kasal.sdk.tool_errors import as_json_object, unwrapped

__all__ = [
    "CONSUMED_FILES",
    "COVERAGE_FILE",
    "DASHBOARD_FILE",
    "DASHBOARD_FILES",
    "DEPLOYED_VIEWS_FILE",
    "dashboard_info",
    "dashboard_texts",
    "deploy_answer",
    "step_failures",
    "views_not_deployed",
]

DEPLOYED_VIEWS_FILE = "deployed_views.json"
REPORT_FILE = "report_references.json"
MAPPINGS_FILE = "visual_mappings.json"
DASHBOARD_FILE = "dashboard.json"
COVERAGE_FILE = "coverage.md"
#: Files the next step reads: written as they are, or not at all.
CONSUMED_FILES = frozenset({DEPLOYED_VIEWS_FILE, REPORT_FILE, MAPPINGS_FILE})
#: Every file of this module, for the list of files a run can leave.
DASHBOARD_FILES = frozenset({*CONSUMED_FILES, DASHBOARD_FILE, COVERAGE_FILE})

_MAX_JSON_DEPTH = 6
_DONE = ("deployed", "deployed_grants_incomplete")
# The tool a crew uses -> the file a crew run of it must leave, and what to say
# when it does not.
_STEP_FILES = {
    "78": (
        REPORT_FILE,
        "the Power BI Report References Tool gave no report as JSON (set "
        "output_format: json and result_as_answer: true for it)",
    ),
    "94": (
        MAPPINGS_FILE,
        "the PBI Visual-UCMV Mapper gave no visual mapping",
    ),
    "95": (
        DASHBOARD_FILE,
        "the Databricks Dashboard Creator created no dashboard",
    ),
}
_MAX_QUOTED = 200

Wanted = Callable[[Mapping[str, Any]], bool]

#: Inputs a tool was handed and may echo in its answer (the UCMV Genie Config
#: Generator answers with its ``ucmv_output``). What is under them is the answer
#: of an earlier step, not of this run: a Genie config run once wrote the
#: deployer's views as its own ``deployed_views.json``.
_ECHOED_INPUTS = frozenset(
    {
        "ucmv_output",
        "yaml_specs_json",
        "report_references_json",
        "report_references_override",
        "visual_mappings_json",
    }
)


def _find(value: Any, wanted: Wanted, depth: int = 0) -> Mapping[str, Any] | None:
    if depth > _MAX_JSON_DEPTH:
        return None
    if isinstance(value, str):
        parsed = as_json_object(value)
        return _find(parsed, wanted, depth + 1) if parsed is not None else None
    if isinstance(value, Mapping):
        if wanted(value):
            return value
        children: Iterable[Any] = [
            child for key, child in value.items() if key not in _ECHOED_INPUTS
        ]
    elif isinstance(value, (list, tuple)):
        children = value
    else:
        return None
    for child in children:
        found = _find(child, wanted, depth + 1)
        if found is not None:
            return found
    return None


def _answer(
    result: Any, answers: Sequence[Mapping[str, Any]], wanted: Wanted
) -> Mapping[str, Any] | None:
    """The answer of that shape: in the result, else in the newest tool answer."""
    found = _find(unwrapped(result), wanted)
    for answer in reversed(list(answers)):
        if found is not None:
            break
        found = _find(answer, wanted)
    return found


def _is_deploy(value: Mapping[str, Any]) -> bool:
    return (
        isinstance(value.get("deployment_results"), Mapping)
        and isinstance(value.get("yaml"), Mapping)
        and value.get("mode") in (None, "deploy")
    )


def _is_report(value: Mapping[str, Any]) -> bool:
    return isinstance(value.get("reports"), list) and "summary" in value


def _is_mapping(value: Mapping[str, Any]) -> bool:
    return isinstance(value.get("visual_mappings"), list)


def _is_dashboard(value: Mapping[str, Any]) -> bool:
    return bool(value.get("dashboard_id")) and "dashboard_url" in value


def _deployed_views(answer: Mapping[str, Any]) -> dict[str, Any] | None:
    """The views a real deploy created, in the shape the mapper takes."""
    results = answer["deployment_results"]
    definitions = answer["yaml"]
    created = {
        str(key): dict(entry)
        for key, entry in results.items()
        if isinstance(entry, Mapping)
        and not entry.get("dry_run")
        and str(entry.get("status") or "").lower() in _DONE
        and entry.get("view_name")
    }
    if not created:
        return None
    return {
        "deployment_results": created,
        "yaml": {key: definitions.get(key) for key in created if key in definitions},
    }


def deploy_answer(
    result: Any, answers: Sequence[Mapping[str, Any]] = ()
) -> Mapping[str, Any] | None:
    """The Metric View Deployer's answer of a run, or None when it has none."""
    return _answer(result, answers, _is_deploy)


def views_not_deployed(answer: Mapping[str, Any]) -> list[tuple[str, str]]:
    """Each view of a deployer's answer that it did not create, with the reason.

    The views ``deployed_views.json`` leaves out: failed, skipped, or deployed with
    no view name. The reason is the tool's own message, else the view's status.
    """
    created = _deployed_views(answer) or {"deployment_results": {}}
    missing: list[tuple[str, str]] = []
    for key, entry in answer["deployment_results"].items():
        if str(key) in created["deployment_results"]:
            continue
        entry = entry if isinstance(entry, Mapping) else {}
        status = str(entry.get("status") or "").lower() or "no status"
        detail = " ".join(str(entry.get("message") or entry.get("error") or "").split())
        if status == "skipped":
            reason = f"skipped — {detail}" if detail else "skipped"
        else:
            reason = detail or status
        missing.append((str(key), reason))
    return missing


def _json(value: Any) -> str:
    return json.dumps(value, indent=2, ensure_ascii=False, default=str)


def dashboard_texts(
    result: Any, answers: Sequence[Mapping[str, Any]]
) -> dict[str, str]:
    """File name -> content for each file of this module the run's answers carry."""
    texts: dict[str, str] = {}
    deploy = _answer(result, answers, _is_deploy)
    created = _deployed_views(deploy) if deploy is not None else None
    if created is not None:
        texts[DEPLOYED_VIEWS_FILE] = _json(created)
    for name, wanted in ((REPORT_FILE, _is_report), (MAPPINGS_FILE, _is_mapping)):
        found = _answer(result, answers, wanted)
        if found is not None:
            texts[name] = _json(found)
    dashboard = _answer(result, answers, _is_dashboard)
    if dashboard is not None:
        texts[DASHBOARD_FILE] = _json(dashboard)
        report = dashboard.get("coverage_report")
        if isinstance(report, str) and report.strip():
            texts[COVERAGE_FILE] = f"# {_title(dashboard)}\n\n{report.strip()}\n"
    return texts


def _title(dashboard: Mapping[str, Any]) -> str:
    return str(dashboard.get("display_name") or "Dashboard")


def _path(dashboard: Mapping[str, Any]) -> str:
    """The workspace path of the dashboard: as the creator states it, else built
    from its folder and name the way the workspace files it."""
    stated = dashboard.get("path")
    if isinstance(stated, str) and stated:
        return stated
    folder = dashboard.get("parent_path")
    if isinstance(folder, str) and folder:
        return f"{folder.rstrip('/')}/{_title(dashboard)}.lvdash.json"
    return ""


def _count(value: Any) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        return None
    return int(value)


def dashboard_info(
    result: Any, answers: Sequence[Mapping[str, Any]], files: Sequence[Path]
) -> DashboardInfo | None:
    """The dashboard a run created, for the command's output and the summary."""
    dashboard = _answer(result, answers, _is_dashboard)
    if dashboard is None:
        return None
    coverage = dashboard.get("visual_coverage")
    coverage = coverage if isinstance(coverage, Mapping) else {}
    by_status = coverage.get("by_status")
    share = coverage.get("migrated_pct")
    written = next((path for path in files if path.name == COVERAGE_FILE), None)
    return DashboardInfo(
        display_name=_title(dashboard),
        path=_path(dashboard),
        url=str(dashboard.get("dashboard_url") or ""),
        status=str(dashboard.get("status") or ""),
        published=dashboard.get("published") is True,
        visuals=_count(coverage.get("total")),
        rebuilt_share=(
            float(share)
            if isinstance(share, (int, float)) and not isinstance(share, bool)
            else None
        ),
        by_status=tuple(
            sorted(
                (str(status), count)
                for status, count in (
                    by_status.items() if isinstance(by_status, Mapping) else ()
                )
                if _count(count) is not None
            )
        ),
        coverage_file=written,
    )


def step_failures(
    tool_ids: Sequence[str], written: Iterable[str], result: Any
) -> list[str]:
    """Why a crew run of a dashboard step did not leave the file the next step reads.

    Such a tool answers a failure as text (tool 78: ``Error: ...``), which no
    error check recognises; without this the step would pass and the next one
    would stop on a missing file instead.
    """
    names = set(written)
    failures: list[str] = []
    for tool in tool_ids:
        expected = _STEP_FILES.get(str(tool))
        if expected is None or expected[0] in names:
            continue
        text = result if isinstance(result, str) else _json(result)
        quoted = " ".join(str(text or "").split())[:_MAX_QUOTED]
        failures.append(expected[1] + (f"; its answer: {quoted}" if quoted else ""))
    return failures
