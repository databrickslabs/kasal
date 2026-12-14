"""The review list of a verify-numbers run: one row per measure, with what a person has to check.

Every view is deployed as generated; what is in question is listed here instead of blocking
the run. A measure is one of:

- ``reconciled``: compared with Power BI and at or above the bar (default 90 % of cells);
- ``below_bar``: compared and below the bar;
- ``not_compared``: in the deployed view, but not compared (no Power BI counterpart in the
  mapping, the view has no period to compare by, the comparison failed or timed out);
- ``removed_on_deploy``: taken out so the view could deploy (deploy healing);
- ``not_deployed``: its view did not deploy;
- ``not_translated``: the DAX has no metric-view expression (with the reason).

Each row also says what the measure is: ``kind`` is ``measure`` (a Power BI measure) or
``column_sum`` (a plain aggregate of one table column, which the model has no measure for),
and ``scope`` is ``in_scope``, ``display`` (formatting or slicer logic: not a data measure),
``counted_elsewhere`` (the same measure is listed on another table too: it counts once,
on the table where it is translated or first listed) or ``helper`` (a
measure the generator added for a part of another measure). ``review_overview``
counts, per view, the in-scope measures that are translated, match Power BI, are below the
bar, were lost on deploy or are not translated.

The list carries statistics only (share of cells aligned, cell counts), never a measure value,
so it can leave the workspace. ``review_summary`` gives the same per view.

Pure functions: no I/O.
"""

from __future__ import annotations

import csv
import io
import re
from collections.abc import Mapping

import yaml

from .. import approximations
from ..raw_fields import RawMap, as_list, as_map
from .healed_measures import REMOVED_KEY, healed_by_name, with_heal_reasons
from .mapping_assembly import is_column_aggregate

DEFAULT_BAR_PCT = 90.0
REVIEW_FIELDS = (
    "view",
    "measure",
    "kind",
    "scope",
    "power_bi",
    "status",
    "pct_aligned",
    "cells_aligned",
    "cells_total",
    "classification",
    "approximation",
    "used_on_visuals",
    "reason",
    # A refused LLM proposal for a not-translated measure (review_drafts.py): for review only.
    "draft_sql",
    "draft_objection",
)
_STATUS_ORDER = (
    "not_deployed",
    "removed_on_deploy",
    "below_bar",
    "not_compared",
    "not_translated",
    "reconciled",
)
_REASON_CHARS = 300
_HEALED_MEASURE = re.compile(r"^measure\s+(\S+)")
_USED_ON = re.compile(r"Used on (\d+) visual")
#: The label of an approximated measure, as the view's comment carries it (``approximations``).
_APPROXIMATION = re.compile(
    re.escape(approximations.COMMENT_MARKER) + r"(.*?)(?=\s·\s|\n|$)"
)


def _approximation_of(comment: object) -> str:
    """The approximation's label in a view's comment; "" for a measure that is not approximated."""
    found = _APPROXIMATION.search(str(comment or ""))
    return found.group(1).strip() if found else ""


def _number(value: object) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return float(value)


def _short(text: object) -> str:
    return " ".join(str(text or "").split())[:_REASON_CHARS]


def _view_measures(yaml_text: object) -> list[RawMap]:
    try:
        return [
            as_map(m)
            for m in as_list(
                as_map(yaml.safe_load(str(yaml_text or ""))).get("measures")
            )
        ]
    except yaml.YAMLError:
        return []


def _power_bi_name(mapped: RawMap) -> str:
    if mapped.get("pbi_measure"):
        return str(mapped["pbi_measure"])
    if mapped.get("pbi_column"):
        return f"{mapped.get('pbi_aggregation') or 'Sum'} of {mapped['pbi_column']}"
    return ""


def _kind(spec: RawMap) -> str:
    """``column_sum`` for one aggregate over one fact column, else ``measure``."""
    return "column_sum" if is_column_aggregate(spec.get("expr")) else "measure"


def _row(view: str, measure: str, status: str, **fields: object) -> dict[str, object]:
    return {"view": view, "measure": measure, "status": status, **fields}


_DISPLAY_REASON = re.compile(
    r"display-only|ISFILTERED|BLANK\(\) placeholder", re.IGNORECASE
)


def _untranslated_scope(item: RawMap) -> str:
    """Whether an untranslated measure is a data measure of this view at all."""
    reason = str(item.get("skip_reason") or "")
    if item.get("dax_class") == "display_layer" or _DISPLAY_REASON.search(reason):
        return "display"
    if "Covered on primary table" in reason or item.get(REMOVED_KEY):
        # Counted once: on its primary table, or as removed on deploy (healed_measures).
        return "counted_elsewhere"
    return "in_scope"


def _power_bi_measures(output: Mapping[str, object]) -> dict[str, set[str]]:
    """``{view: metric-view measures that come from a Power BI measure}`` (the others are
    column sums)."""
    return {
        str(view): {
            str(as_map(m).get("measure_name"))
            for m in as_list(measures)
            if as_map(m).get("dax_expression")
        }
        for view, measures in as_map(output.get("resolved_measures_by_table")).items()
    }


def _translated_on(output: Mapping[str, object]) -> dict[str, set[str]]:
    """``{Power BI measure: views whose metric view holds it}``."""
    built = as_map(output.get("yaml"))
    views: dict[str, set[str]] = {}
    for view, measures in as_map(output.get("resolved_measures_by_table")).items():
        emitted = {str(m.get("name")) for m in _view_measures(built.get(view))}
        for raw in as_list(measures):
            entry = as_map(raw)
            if entry.get("original_name") and str(entry.get("measure_name")) in emitted:
                views.setdefault(str(entry["original_name"]), set()).add(str(view))
    return views


def _helper_measures(output: Mapping[str, object]) -> set[tuple[str, str]]:
    """``(view, measure)`` of the measures the generator added itself (``helper_of``)."""
    return {
        (str(view), str(as_map(m).get("measure_name")))
        for view, measures in as_map(output.get("resolved_measures_by_table")).items()
        for m in as_list(measures)
        if as_map(m).get("helper_of")
    }


def _compared_rows(
    view: str,
    yaml_text: object,
    report: RawMap,
    mapped: Mapping[str, RawMap],
    bar: float,
    left_out: Mapping[str, object],
) -> list[dict[str, object]]:
    """Rows for the measures of a view that was compared with Power BI. ``left_out``:
    why a measure was not part of the comparison, where the mapping or the run says."""
    results = as_map(report.get("measures"))
    timed_out = {str(m) for m in as_list(report.get("timed_out_measures"))}
    errored = as_map(report.get("pbi_error_measures"))
    rows: list[dict[str, object]] = []
    for spec in _view_measures(yaml_text):
        name = str(spec.get("name") or "")
        used = _USED_ON.search(str(spec.get("comment") or ""))
        common: dict[str, object] = {
            "kind": _kind(spec),
            "power_bi": _power_bi_name(as_map(mapped.get(name))),
            "approximation": _approximation_of(spec.get("comment")),
            "used_on_visuals": int(used.group(1)) if used else 0,
        }
        result = as_map(results.get(name))
        pct = _number(result.get("pct_aligned"))
        if pct is None and _number(result.get("cells_total")):
            pct = (
                100.0
                * (_number(result.get("cells_aligned")) or 0.0)
                / float(str(result["cells_total"]))
            )
        if result and pct is not None:
            rows.append(
                _row(
                    view,
                    name,
                    "reconciled" if pct >= bar else "below_bar",
                    pct_aligned=round(pct, 1),
                    cells_aligned=result.get("cells_aligned"),
                    cells_total=result.get("cells_total"),
                    classification=result.get("classification") or "",
                    **common,
                )
            )
            continue
        if name in errored:
            reason: object = f"the measure raises an error in Power BI: {errored[name]}"
        elif name in as_map(report.get("pbi_text_measures")):
            reason = as_map(report.get("pbi_text_measures"))[name]
        elif name in timed_out:
            reason = "the Power BI query timed out"
        else:
            reason = left_out.get(name) or "no Power BI counterpart in the mapping"
        rows.append(_row(view, name, "not_compared", reason=_short(reason), **common))
    return rows


def _uncompared_rows(
    view: str, yaml_text: object, status: str, reason: str
) -> list[dict[str, object]]:
    return [
        _row(view, str(spec.get("name") or ""), status, reason=reason, kind=_kind(spec))
        for spec in _view_measures(yaml_text)
    ]


def build_review_list(
    output: Mapping[str, object], bar: float = DEFAULT_BAR_PCT
) -> list[dict[str, object]]:
    """Rows of the review list from a verify-numbers output (``yaml``, ``reconciliation``,
    ``pbi_ucmv_mapping``, ``cycles``, ``untranslatable_items``), most urgent status first.
    """
    # A view the warehouse refused is not in ``yaml`` (``deploy_refused`` keeps its YAML).
    refused = {
        str(view): as_map(entry).get("yaml")
        for view, entry in as_map(output.get("deploy_refused")).items()
        if as_map(entry).get("yaml")
    }
    yaml_by_view = {**refused, **as_map(output.get("yaml"))}
    compared = as_map(as_map(output.get("reconciliation")).get("views"))
    mappings = as_map(output.get("pbi_ucmv_mapping"))
    last = (
        as_map(as_list(output.get("cycles"))[-1])
        if as_list(output.get("cycles"))
        else {}
    )
    failures = as_map(last.get("deploy_failures"))
    recon_errors = as_map(last.get("reconcile_errors"))
    rows: list[dict[str, object]] = []
    for view, yaml_text in yaml_by_view.items():
        report = as_map(compared.get(view))
        if report.get("measures"):
            mapped = {
                str(as_map(m).get("ucmv_measure")): as_map(m)
                for m in as_list(as_map(mappings.get(view)).get("measures"))
            }
            left_out = {
                **as_map(as_map(mappings.get(view)).get("not_compared")),
                **as_map(report.get("not_compared")),
            }
            rows += _compared_rows(view, yaml_text, report, mapped, bar, left_out)
            continue
        deploy_error = str(failures.get(view) or "")
        if deploy_error.startswith("error"):
            rows += _uncompared_rows(
                view, yaml_text, "not_deployed", _short(deploy_error)
            )
            continue
        reason = (
            report.get("error")
            or report.get("reason")
            or recon_errors.get(view)
            or as_map(last.get("not_compared")).get(view)
            or failures.get(f"mapping:{view}")
            or deploy_error
            or "not compared with Power BI"
        )
        rows += _uncompared_rows(view, yaml_text, "not_compared", _short(reason))
    healed_names = {
        (view, note): name for name, (view, note) in healed_by_name(output).items()
    }
    for view, items in as_map(last.get("deploy_healed")).items():
        for item in as_list(items):
            removed = _HEALED_MEASURE.match(str(item))
            if removed:
                rows.append(
                    _row(
                        str(view),
                        removed.group(1),
                        "removed_on_deploy",
                        power_bi=healed_names.get((str(view), str(item)), ""),
                        reason=_short(item),
                    )
                )
    translated_on = _translated_on(output)
    for raw in with_heal_reasons(output):
        item = as_map(raw)
        view = str(item.get("table_key") or item.get("view_name") or "")
        scope = _untranslated_scope(item)
        # A measure Power BI keeps on one table (a calendar, a measure table) and the
        # generator translated on the fact it reads is listed on both: it counts once,
        # where it is translated.
        if scope == "in_scope" and translated_on.get(
            str(item.get("original_name") or ""), set()
        ) - {view}:
            scope = "counted_elsewhere"
        draft = as_map(item.get("review_draft"))
        rows.append(
            _row(
                view,
                str(item.get("original_name") or ""),
                "not_translated",
                power_bi=str(item.get("original_name") or ""),
                kind="measure",
                scope=scope,
                used_on_visuals=len(as_list(item.get("used_in_visuals")))
                + len(as_list(item.get("indirect_visual_usage"))),
                reason=_short(item.get("skip_reason")),
                draft_sql=str(draft.get("sql") or ""),
                draft_objection=str(draft.get("objection") or ""),
            )
        )
    from_measures = _power_bi_measures(output)
    helpers = _helper_measures(output)
    for row in rows:
        # A measure the generator added for a part of another measure (the prior-year
        # half of a year-on-year measure) is not a Power BI measure: listed, not counted.
        if (str(row["view"]), str(row["measure"])) in helpers:
            row["scope"] = "helper"
        # A Power BI measure that is itself one column aggregate (Total = SUM(T[x])) is a
        # measure; a measure healing removed has no expression left to judge by.
        if str(row["measure"]) in from_measures.get(str(row["view"]), set()):
            row["kind"] = "measure"
        row.setdefault("kind", "column_sum")
        row.setdefault("scope", "in_scope")
    rows.sort(
        key=lambda r: (
            str(r["view"]),
            _STATUS_ORDER.index(str(r["status"])),
            str(r["measure"]),
        )
    )
    return _without_repeats(rows)


def _without_repeats(rows: list[dict[str, object]]) -> list[dict[str, object]]:
    """One row per measure and view, and one in-scope row per Power BI measure that is
    not translated.

    A measure taken out on deploy is listed once, as ``removed_on_deploy``: the row the
    view's own measures gave it (``not_deployed``, ``not_compared``) goes. A Power BI
    measure that no view holds, but that two tables list (a prior-year measure on the
    calendar and on its fact), counts once: the first table listed keeps it in scope, the
    others are ``counted_elsewhere``, as with a measure translated on one table only.
    """
    removed = {
        (str(row["view"]), str(row["measure"]))
        for row in rows
        if row["status"] == "removed_on_deploy"
    }
    kept = [
        row
        for row in rows
        if not (
            row["status"] in ("not_deployed", "not_compared")
            and (str(row["view"]), str(row["measure"])) in removed
        )
    ]
    first_listed: set[str] = set()
    for row in kept:
        if (
            row["status"] != "not_translated"
            or row.get("scope") != "in_scope"
            or row.get("kind") != "measure"
        ):
            continue
        name = str(row.get("power_bi") or row["measure"])
        if name in first_listed:
            row["scope"] = "counted_elsewhere"
        else:
            first_listed.add(name)
    return kept


def review_summary(
    output: Mapping[str, object],
    rows: list[dict[str, object]],
    bar: float = DEFAULT_BAR_PCT,
) -> dict[str, dict[str, object]]:
    """Per view: where it stands against the bar, and how many measures have each status."""
    compared = as_map(as_map(output.get("reconciliation")).get("views"))
    built = as_map(output.get("yaml"))
    counts: dict[str, dict[str, int]] = {}
    for row in rows:
        by_status = counts.setdefault(str(row["view"]), {})
        by_status[str(row["status"])] = by_status.get(str(row["status"]), 0) + 1
    summary: dict[str, dict[str, object]] = {}
    for view, by_status in counts.items():
        pct = _number(
            as_map(as_map(compared.get(view)).get("summary")).get("overall_cell_pct")
        )
        if pct is not None:
            status = "at_or_above_bar" if pct >= bar else "below_bar"
        elif by_status.get("not_deployed"):
            status = "not_deployed"
        elif _view_measures(built.get(view)):
            status = "not_compared"
        else:
            status = "no_view"  # no measure was translated: no metric view to deploy
        summary[view] = {"status": status, "pct_aligned": pct, "measures": by_status}
        left_out = as_map(as_map(compared.get(view)).get("periods_not_in_power_bi"))
        if left_out:
            # Periods the metric view has and Power BI returned nothing for: not compared.
            summary[view]["periods_not_in_power_bi"] = dict(left_out)
    return summary


_OVERVIEW_KEYS = (
    "in_scope",
    "translated",
    "match",
    "below_bar",
    "not_compared",
    "lost_on_deploy",
    "not_translated",
    "approximated",
    "column_sums",
    "column_sums_match",
    "display",
)
_IN_VIEW = ("reconciled", "below_bar", "not_compared")


def review_overview(rows: list[dict[str, object]]) -> dict[str, dict[str, int]]:
    """Per view, and under ``"total"``: how many in-scope Power BI measures there are, how
    many are translated (in the deployed view), match Power BI, are below the bar, are not
    compared, were lost on deploy or are not translated; the column sums and how many of
    them match; and the display measures left out of the scope."""
    overview: dict[str, dict[str, int]] = {}
    for row in rows:
        for key in (str(row["view"]), "total"):
            counts = overview.setdefault(key, dict.fromkeys(_OVERVIEW_KEYS, 0))
            status = str(row["status"])
            if row.get("kind") == "column_sum":
                counts["column_sums"] += 1
                counts["column_sums_match"] += status == "reconciled"
            elif row.get("scope") == "display":
                counts["display"] += 1
            elif row.get("scope") == "in_scope":
                counts["in_scope"] += 1
                counts["translated"] += status in _IN_VIEW
                counts["match"] += status == "reconciled"
                counts["below_bar"] += status == "below_bar"
                counts["not_compared"] += status in ("not_compared", "not_deployed")
                counts["lost_on_deploy"] += status == "removed_on_deploy"
                counts["not_translated"] += status == "not_translated"
                counts["approximated"] += (
                    bool(row.get("approximation")) and status in _IN_VIEW
                )
    return overview


def review_headline(rows: list[dict[str, object]]) -> dict[str, object]:
    """The whole run in five numbers: the in-scope Power BI measures, how many are in a
    deployed view, how many of those were compared, how many match, and the share of the
    compared ones that match."""
    total = review_overview(rows).get("total") or {}
    matching = int(total.get("match", 0))
    compared = matching + int(total.get("below_bar", 0))
    return {
        "in_scope": int(total.get("in_scope", 0)),
        "in_view": int(total.get("translated", 0)),
        "compared": compared,
        "matching": matching,
        "matching_pct": round(100.0 * matching / compared, 1) if compared else None,
    }


def review_bar(config: object = None) -> float:
    """The acceptance bar: ``review_bar_pct`` in the pipeline config, default 90."""
    configured = _number(as_map(config).get("review_bar_pct"))
    if configured is not None and configured > 0:
        return configured
    return DEFAULT_BAR_PCT


def with_review(
    output: Mapping[str, object], config: object = None
) -> dict[str, object]:
    """``output`` plus ``review_csv``, ``review_summary`` and the bar they were built with
    (``review_bar_pct`` in the pipeline config, default 90)."""
    bar = review_bar(config)
    rows = build_review_list(output, bar)
    return {
        **output,
        "review_bar_pct": bar,
        "review_summary": review_summary(output, rows, bar),
        "review_overview": review_overview(rows),
        "review_headline": review_headline(rows),
        "review_csv": review_csv(rows),
        # A measure deploy healing removed carries the heal reason (healed_measures).
        **(
            {"untranslatable_items": with_heal_reasons(output)}
            if "untranslatable_items" in output
            else {}
        ),
    }


def _cell(value: object) -> object:
    """A cell a spreadsheet opens as text: a measure name that starts with = + - @ would
    otherwise run as a formula."""
    if isinstance(value, str) and value[:1] in ("=", "+", "-", "@", "\t", "\r"):
        return "'" + value
    return "" if value is None else value


def review_csv(rows: list[dict[str, object]]) -> str:
    buffer = io.StringIO()
    writer = csv.DictWriter(
        buffer, fieldnames=REVIEW_FIELDS, lineterminator="\n", extrasaction="ignore"
    )
    writer.writeheader()
    writer.writerows(
        {key: _cell(row.get(key)) for key in REVIEW_FIELDS} for row in rows
    )
    return buffer.getvalue()
