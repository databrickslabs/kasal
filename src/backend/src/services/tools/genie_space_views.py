"""The metric views a Genie space is built on, from the answer handed to the Genie tool.

The answer is the deployer's (``deployment_results`` with the name each view was created
under) or, when no deploy step ran before, the generator's (``yaml`` per Power BI table). A
Genie space can only use a metric view that exists and has a measure, so:

* from the deployer: the views it created (``deployed*``); a deploy that created none (a dry
  run, every view skipped or failed) is refused here, before the Genie API is asked;
* from the generator: the name the deployer would create the view under (the table key in
  lower case, ``metric_view_deployer_tool._view_parts``), leaving out the catch-all of
  unplaced measures and every view without a measure (``specs_summary``, else its YAML).

Pure functions: no I/O.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass, field

from src.services.tools.metric_view_deployer_utils.sql_helpers import (
    sanitize_identifier,
    sanitize_namespace,
)

#: The generator's file of measures it could not place on any table: not a view.
CATCH_ALL_VIEW = "none_allocated_measures"
_DEPLOYED = "deployed"
_MEASURE_ITEM = re.compile(r"^measures:\s*\n\s*-\s", re.MULTILINE)

#: The fix named when the Genie API reports that a table of the space does not exist.
NOT_DEPLOYED_HINT = (
    "the metric views are not in {catalog}.{schema}: deploy them first (a Metric View "
    "Deployer step with dry_run false before the Genie step, or `kasal run deploy`)"
)

#: Said, before the Genie API is asked, when the space would have no table: the API
#: answers ``SPACE_CONFIG_ERROR.NO_DATA_SOURCES`` (HTTP 400), which names the Genie
#: step when it is the step before it that produced nothing.
NO_DATA_SOURCES = (
    "no deployed metric views; nothing to build a space from: no metric view reached "
    "the Genie step and no additional_tables are set, because the step before it "
    "generated or deployed none (see that step's error). Nothing was sent to the "
    "Genie API"
)


@dataclass
class GenieViews:
    """The views to put in the space, where they came from, or why there are none."""

    names: list[str] = field(default_factory=list)
    origin: str = ""
    refusal: str = ""


def _has_measures(key: str, text: object, summary: Mapping[str, object]) -> bool:
    entry = summary.get(key)
    if isinstance(entry, Mapping) and isinstance(entry.get("measures"), int):
        return int(entry["measures"]) > 0
    return isinstance(text, str) and bool(_MEASURE_ITEM.search(text))


def _from_deploy(results: Mapping[str, object]) -> GenieViews:
    names: list[str] = []
    statuses: list[str] = []
    for entry in results.values():
        if not isinstance(entry, Mapping):
            continue
        status = str(entry.get("status") or "").lower()
        statuses.append(status)
        view_name = str(entry.get("view_name") or "")
        if status.startswith(_DEPLOYED) and view_name.count(".") == 2:
            names.append(view_name.replace("`", ""))
    if names:
        return GenieViews(names=names, origin="deployment_results")
    dry = any(status == "validated" for status in statuses)
    return GenieViews(
        origin="deployment_results",
        refusal=(
            "no metric view was deployed before the Genie step"
            + (" (the deploy was a dry run)" if dry else "")
            + ": a Genie space can only read views that exist. Run the deploy with "
            "dry_run false and a warehouse_id"
        ),
    )


def _from_generator(
    ucmv: Mapping[str, object], catalog: str, schema: str
) -> GenieViews:
    definitions = ucmv.get("yaml")
    if not isinstance(definitions, Mapping):
        return GenieViews(origin="none")
    summary = ucmv.get("specs_summary")
    summary = summary if isinstance(summary, Mapping) else {}
    namespace = f"{sanitize_namespace(catalog)}.{sanitize_namespace(schema)}"
    names = [
        f"{namespace}.{sanitize_identifier(str(key).lower())}"
        for key, text in sorted(definitions.items())
        if key != CATCH_ALL_VIEW and _has_measures(str(key), text, summary)
    ]
    return GenieViews(names=names, origin="the generator's views (not deployed here)")


def genie_metric_views(ucmv: object, catalog: str, schema: str) -> GenieViews:
    """The metric views of ``ucmv`` (a deployer's or a generator's answer) for the space."""
    if not isinstance(ucmv, Mapping):
        return GenieViews(origin="none")
    results = ucmv.get("deployment_results")
    if isinstance(results, Mapping) and results:
        return _from_deploy(results)
    return _from_generator(ucmv, catalog, schema)


def space_data_sources(
    metric_views: list[str], tables: list[str]
) -> dict[str, list[dict[str, str]]]:
    """The ``data_sources`` section of a serialized space.

    Metric views and plain tables are separate sections, each sorted by identifier
    and without repeats: the API refuses an unsorted list ("Invalid export proto:
    data_sources.metric_views must be sorted by identifier"). An empty section is left out.
    """
    sections = {"tables": tables, "metric_views": metric_views}
    return {
        key: [{"identifier": name} for name in sorted(set(names))]
        for key, names in sections.items()
        if names
    }


def api_error_hint(detail: str, catalog: str, schema: str) -> str:
    """The fix for a Genie API refusal, when the refusal says what it is; "" otherwise."""
    if re.search(
        r"does not exist|TABLE_OR_VIEW_NOT_FOUND", detail or "", re.IGNORECASE
    ):
        return NOT_DEPLOYED_HINT.format(catalog=catalog, schema=schema)
    return ""
