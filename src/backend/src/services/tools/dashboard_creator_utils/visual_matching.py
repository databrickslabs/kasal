"""Power BI visual -> deployed metric view, by name: the mapper's first pass and the check of the model's answers.

The metric view generator names each measure after the Power BI measure (``snake_case``) and
writes the Power BI name into the measure's comment (``PBI: <name> · ...``), and each
dimension after its column. So most visuals are matched without a model:

* the measures the visual shows (its roles, see ``visual_references.visual_roles``; else every
  bound measure) are looked up by name in every view; the view that holds most of them wins,
  then the one that holds most of the visual's columns as dimensions;
* the visual's shown columns become the widget's dimensions, as many as the widget holds;
* everything that is not carried is a note (``notes``), and a note makes the visual
  ``approximated``: a measure the view does not have, a column that is not a dimension, a
  visual-level filter, a column the widget has no room for.

A visual whose measures are in no view is not mapped; its reason names them. The model (tool 94)
is asked only about those, and its answers are checked here (``check_answer``): the view must be
deployed, the measures and dimensions must be the view's, and a measure that translates another
named Power BI measure is refused (asked for "DPMO Actual", a model will offer "dpmo_bp"; that is
a different number, not a rebuild). An answer that passes is a match "by the model", noted as
such, never ``mapped``.

**Selection parameters.** A measure translated from ``ISFILTERED`` / ``HASONEVALUE`` / ``ISINSCOPE``
reads an ``int`` parameter of its view, default 0 (``metric_view_utils/selection_grouping``).
Power BI's test is true on every row of a widget grouped by the tested column, so a match whose
widget groups by that column passes ``<param> => 1`` (``parameters``); the dashboard then reads
``FROM <view>(<param> => 1)``, Power BI's value. A widget not grouped by it reads the default,
Power BI's value with nothing selected on the column; that is said in ``info``.
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field

from src.services.tools.metric_view_utils.sql_guard import is_read_only_select
from src.utils.sql_compose import SQL, Composable, Identifier, Literal

from . import calendar_rows_filter
from .report_items import norm
from .visual_types import VisualRule, rule_for

_PBI_NAME = re.compile(r"^PBI:\s*(.+?)(?:\s+·|\s+—|$)")
_COLUMN_REF = re.compile(r"^(?:[A-Za-z_]\w*)\.(\w+)$")
_AGGREGATE = re.compile(
    r"^(Sum|Count|CountNonNull|Average|Avg|Min|Max|Median|DistinctCount)\((.+)\)$",
    re.IGNORECASE,
)
_PARAM_COMMENT = re.compile(r"^\s*#\s*(.+?):\s*pass 1 where")
_PARAM_ITEM = re.compile(r"^\s*-\s*name:\s*(\w+)")
_SELECTOR = re.compile(r"^'?([^'\[]+)'?\s*(?:\[([^\]]+)\])?$")
_FIRST_ROLES = frozenset({"Category", "Axis", "Rows", "X", "Details", "Location"})
_LAST_ROLES = frozenset({"Series", "Legend", "Columns", "ColumnGroup", "Breakdown"})
_NOT_SHOWN = frozenset({"Tooltips", "MinValue", "MaxValue", "TargetValue", "Goal"})
_LISTED = 4

Item = Mapping[str, object]


def _some(names: Sequence[str]) -> str:
    unique = list(dict.fromkeys(names))
    more = len(unique) - _LISTED
    return ", ".join(unique[:_LISTED]) + (f" and {more} more" if more > 0 else "")


def _strings(value: object) -> list[str]:
    return (
        [str(v) for v in value if isinstance(v, str) and v]
        if isinstance(value, list)
        else []
    )


@dataclass
class ViewInfo:
    """What a deployed metric view holds, by the names a Power BI visual uses."""

    view: str
    measures: dict[str, str] = field(default_factory=dict)  # alias -> measure
    dimensions: dict[str, str] = field(default_factory=dict)  # alias -> dimension
    expressions: dict[str, str] = field(default_factory=dict)  # measure -> expr
    #: grouping-test parameter -> the dimension it tests ("" when none is known)
    parameters: dict[str, str] = field(default_factory=dict)
    #: measure -> the Power BI measure it translates (from its comment)
    pbi_names: dict[str, str] = field(default_factory=dict)
    #: ``_pbi_key`` of a Power BI name -> measure (measures with a ``PBI:`` comment)
    pbi_measures: dict[str, str] = field(default_factory=dict)
    #: normalised name -> every measure name (or Power BI name) that normalises to it
    claimed: dict[str, set[str]] = field(default_factory=dict)

    def measure(self, name: str) -> str:
        """The view's measure for a Power BI name: the measure whose comment carries that exact
        name; else, for a measure without one, its normalised name, unless another measure
        shares that normalised name (then none: a collision is not a match)."""
        exact = self.pbi_measures.get(_pbi_key(name))
        if exact:
            return exact
        key = norm(name)
        if len(self.claimed.get(key, ())) > 1:
            return ""
        return self.measures.get(key, "")

    def collisions(self, name: str) -> list[str]:
        """The other names in this view that normalise to the same name as ``name``."""
        key = norm(name)
        return sorted(
            x for x in self.claimed.get(key, ()) if _pbi_key(x) != _pbi_key(name)
        )

    def dimension(self, column: str, tables: Sequence[str] = ()) -> str:
        short = column.split(".")[-1]
        keys = [norm(column), norm(short)] + [norm(f"{t}_{short}") for t in tables]
        return next((self.dimensions[k] for k in keys if k in self.dimensions), "")


def _add(aliases: dict[str, str], alias: str, name: str) -> None:
    if alias and alias not in aliases:
        aliases[alias] = name


def _pbi_key(name: str) -> str:
    """A Power BI name as DAX compares it: case-insensitive, outer blanks ignored."""
    return str(name).strip().lower()


def _selector_dimension(info: ViewInfo, selector: str) -> str:
    match = _SELECTOR.match(selector.strip())
    if not match or not match.group(2):
        return ""
    return info.dimension(match.group(2), [match.group(1)])


def _grouping_parameters(yaml_text: str) -> dict[str, str]:
    """``{parameter: selector}`` of the grouping-test parameters, from the comment the
    generator writes over each (``# T[c]: pass 1 where ...``)."""
    found: dict[str, str] = {}
    selector = ""
    for line in yaml_text.splitlines():
        comment = _PARAM_COMMENT.match(line)
        if comment:
            selector = comment.group(1)
            continue
        item = _PARAM_ITEM.match(line)
        if item and selector:
            found[item.group(1)] = selector
        if not line.strip().startswith("#"):
            selector = ""
    return found


def view_info(view: str, spec: Mapping[str, object], yaml_text: str = "") -> ViewInfo:
    """The names of one view's measures and dimensions (``spec``: its parsed YAML)."""
    info = ViewInfo(view)
    measures = spec.get("measures")
    for m in measures if isinstance(measures, list) else []:
        if not isinstance(m, Mapping) or not m.get("name"):
            continue
        name = str(m["name"])
        info.expressions[name] = str(m.get("expr") or "")
        pbi = _PBI_NAME.match(str(m.get("comment") or ""))
        if (
            pbi
        ):  # the comment is the Power BI name: matched exactly, never by its snake name
            info.pbi_names[name] = pbi.group(1)
            info.pbi_measures.setdefault(_pbi_key(pbi.group(1)), name)
            info.claimed.setdefault(norm(pbi.group(1)), set()).add(pbi.group(1))
        else:
            _add(info.measures, norm(name), name)
            info.claimed.setdefault(norm(name), set()).add(name)
    dims = spec.get("dimensions")
    entries = [
        d for d in (dims if isinstance(dims, list) else []) if isinstance(d, Mapping)
    ]
    for d in entries:
        if d.get("name") and not calendar_rows_filter.is_fact_row(d):
            _add(info.dimensions, norm(str(d["name"])), str(d["name"]))
    for d in entries:  # the column an expression reads: after every name
        name, expr = str(d.get("name") or ""), str(d.get("expr") or "")
        ref = re.fullmatch(r"(\w+)\.(\w+)", expr.strip())
        if name and ref and not calendar_rows_filter.is_fact_row(d):
            _add(info.dimensions, norm(ref.group(2)), name)
            _add(info.dimensions, norm(f"{ref.group(1)}_{ref.group(2)}"), name)
    for param, selector in _grouping_parameters(yaml_text).items():
        info.parameters[param] = _selector_dimension(info, selector)
    return info


@dataclass
class Fields:
    """What a visual shows: measures (Power BI names), implicit aggregates and columns."""

    measures: list[str]
    aggregates: list[tuple[str, str]]  # (function, column)
    columns: list[str]
    filter_columns: list[str]


def _ref_field(ref: str) -> str:
    """``Table.Field`` -> ``Field``; a date hierarchy level -> the level."""
    if ".Variation." in ref:
        return ref.rsplit(".", 1)[-1]
    return ref.split(".", 1)[1] if "." in ref else ref


def visual_fields(visual: Item) -> Fields:
    measures = _strings(visual.get("measures"))
    columns = _strings(visual.get("columns"))
    roles = visual.get("roles")
    if not isinstance(roles, Mapping) or not roles:
        return Fields(measures, [], columns, [])
    known = {norm(m): m for m in measures}
    ranked = sorted(
        (str(r) for r in roles if str(r) not in _NOT_SHOWN),
        key=lambda r: 0 if r in _FIRST_ROLES else 2 if r in _LAST_ROLES else 1,
    )
    shown_m: list[str] = []
    aggregates: list[tuple[str, str]] = []
    shown_c: list[str] = []
    for role in ranked:
        for ref in _strings(roles[role]):
            agg = _AGGREGATE.match(ref)
            if agg:
                aggregates.append((agg.group(1), _ref_field(agg.group(2))))
                continue
            name = _ref_field(ref)
            if norm(name) in known:
                shown_m.append(known[norm(name)])
            else:
                shown_c.append(name)
    shown = {norm(c) for c in shown_c}
    filters = [c for c in columns if norm(c.split(".")[-1]) not in shown]
    return Fields(
        list(dict.fromkeys(shown_m)),
        aggregates,
        list(dict.fromkeys(shown_c)),
        filters,
    )


@dataclass
class Match:
    view: str
    measures: list[str] = field(default_factory=list)
    dimensions: list[str] = field(default_factory=list)
    #: what is not carried; any note makes the visual approximated
    notes: list[str] = field(default_factory=list)
    #: facts that do not lower the status (parameters passed or left at their default)
    info: list[str] = field(default_factory=list)
    parameters: dict[str, int] = field(default_factory=dict)
    by: str = "name"


def _room(rule: VisualRule) -> int | None:
    """How many dimensions the widget of ``rule`` shows (None: any number)."""
    if rule.widget == "counter":
        return 0
    if rule.widget in ("pie", "scatter"):
        return 1
    if rule.widget in ("bar", "line", "area"):
        return 2
    return None


def _fit(rule: VisualRule, dims: list[str], m: Match, columns: list[str]) -> None:
    room = _room(rule)
    kept = dims if room is None else dims[:room]
    left = [c for c, d in zip(columns, dims, strict=True) if d not in kept]
    if left:
        m.notes.append(
            f"column(s) not shown, a {rule.widget} holds {room}: {_some(left)}"
        )
    m.dimensions = kept


def _aggregate_measure(info: ViewInfo, function: str, column: str) -> str:
    for alias in (
        column,
        f"{function}_{column}",
        f"{function}_of_{column}",
        f"{column}_{function}",
    ):
        found = info.measure(alias)
        if found:
            return found
    return ""


def _parameters(info: ViewInfo, m: Match) -> None:
    for param, dim in info.parameters.items():
        if not any(
            re.search(rf"\b{param}\b", info.expressions.get(x, "")) for x in m.measures
        ):
            continue
        if dim and dim in m.dimensions:
            m.parameters[param] = 1
            m.info.append(
                f"passes {param} => 1: grouped by {dim}, where Power BI's test is true"
            )
        else:
            m.info.append(
                f"{param} at its default 0: Power BI's value with nothing selected on "
                f"{dim or 'the tested column'}"
            )


def _score(info: ViewInfo, f: Fields, tables: Sequence[str]) -> tuple[int, int, int]:
    held = sum(1 for x in f.measures if info.measure(x))
    held += sum(1 for fn, c in f.aggregates if _aggregate_measure(info, fn, c))
    dims = sum(1 for c in f.columns if info.dimension(c, tables))
    key = info.view.split(".")[-1]
    return held, dims, int(any(norm(t) == key for t in tables))


def _missing_note(name: str, chosen: str, catalog: Sequence[ViewInfo]) -> str:
    other = next((i.view for i in catalog if i.view != chosen and i.measure(name)), "")
    if other:
        return f"measure {name} is in {other.split('.')[-1]}, not in this view"
    clash = sorted({x for i in catalog for x in i.collisions(name)})
    if clash:
        return (
            f"measure {name} is in no deployed metric view by its Power BI name; "
            f"its normalised name is shared with {_some(clash)}, so it is not matched"
        )
    return f"measure {name} is in no deployed metric view"


def match_visual(visual: Item, catalog: Sequence[ViewInfo]) -> tuple[Match | None, str]:
    """``(match, "")`` or ``(None, reason)``."""
    f = visual_fields(visual)
    tables = _strings(visual.get("tables"))
    if not (f.measures or f.aggregates or f.columns):
        return None, "no field shown (only filters or tooltips)"
    scored = sorted(
        ((_score(i, f, tables), i.view, i) for i in catalog),
        key=lambda t: (-t[0][0], -t[0][1], -t[0][2], t[1]),
    )
    if not scored:
        return None, "no deployed metric view"
    (held, dims, _), _, info = scored[0]
    wanted = f.measures + [f"{fn}({c})" for fn, c in f.aggregates]
    if wanted and not held:
        return None, f"measure(s) in no deployed metric view: {_some(wanted)}"
    if not wanted and not dims:
        return (
            None,
            f"column(s) not a dimension of any deployed metric view: {_some(f.columns)}",
        )
    m = Match(info.view)
    for name in f.measures:
        found = info.measure(name)
        if found:
            m.measures.append(found)
        else:
            m.notes.append(_missing_note(name, info.view, catalog))
    for fn, column in f.aggregates:
        found = _aggregate_measure(info, fn, column)
        if found:
            m.measures.append(found)
            m.info.append(f"{fn}({column}) read as the measure {found}")
        else:
            m.notes.append(f"{fn}({column}) has no measure in this view")
    m.measures = list(dict.fromkeys(m.measures))
    resolved = [(c, info.dimension(c, tables)) for c in f.columns]
    gone = [c for c, d in resolved if not d]
    if gone:
        m.notes.append(f"column(s) not a dimension of this view: {_some(gone)}")
    pairs = list(dict((d, c) for c, d in resolved if d).items())
    _fit(
        rule_for(str(visual.get("visual_type") or "")),
        [d for d, _ in pairs],
        m,
        [c for _, c in pairs],
    )
    if f.filter_columns:
        m.notes.append(f"visual-level filter on {_some(f.filter_columns)} not carried")
    _parameters(info, m)
    return m, ""


def check_answer(
    answer: Item, visual: Item, catalog: Sequence[ViewInfo]
) -> tuple[Match | None, str]:
    """A model's mapping of ``visual``, kept to what the chosen view has."""
    by_view = {i.view: i for i in catalog}
    info = by_view.get(str(answer.get("ucmv_view") or ""))
    if info is None:
        return None, "the model named no deployed metric view"
    f = visual_fields(visual)
    if f.aggregates:
        return None, "an implicit aggregate is matched by name only"
    names = set(info.expressions)
    measures = [x for x in _strings(answer.get("measures")) if x in names]
    if not measures:
        return None, "the model's answer names no measure of the view"
    other = [
        f"{x} (translates {info.pbi_names[x]})"
        for x in measures
        if x in info.pbi_names
        and _pbi_key(info.pbi_names[x]) not in {_pbi_key(n) for n in f.measures}
    ]
    if other:
        return None, (
            "the model chose the translation of another Power BI measure: "
            + _some(other)
        )
    dims_known = set(info.dimensions.values())
    dims = [d for d in _strings(answer.get("dimensions")) if d in dims_known]
    if not f.columns:
        dims = []  # a visual without a column is not grouped, whatever the answer says
    shown = _some(f.measures + [f"{fn}({c})" for fn, c in f.aggregates])
    m = Match(info.view, measures=list(dict.fromkeys(measures)), by="model")
    m.notes.append(f"matched by the model, not by name: {shown} -> {_some(m.measures)}")
    _fit(
        rule_for(str(visual.get("visual_type") or "")),
        list(dict.fromkeys(dims)),
        m,
        list(dict.fromkeys(dims)),
    )
    if f.filter_columns:
        m.notes.append(f"visual-level filter on {_some(f.filter_columns)} not carried")
    _parameters(info, m)
    return m, ""


def match_sql(m: Match) -> str | None:
    """The read-only query of a match (shown in the mapper output; tool 95 builds its own)."""
    source: Composable = Identifier(*m.view.split("."), quote=True)
    if m.parameters:
        args = SQL(", ").join(
            SQL("{name} => {value}").format(name=Identifier(p), value=Literal(v))
            for p, v in m.parameters.items()
        )
        source = SQL("{view}({args})").format(view=source, args=args)
    cols: list[Composable] = [Identifier(d, quote=True) for d in m.dimensions]
    cols += [
        SQL("MEASURE({x}) AS {x}").format(x=Identifier(x, quote=True))
        for x in m.measures
    ]
    statement = SQL("SELECT {cols} FROM {source}").format(
        cols=SQL(", ").join(cols), source=source
    )
    if m.dimensions:
        statement = statement + SQL(" GROUP BY ALL")
    sql = statement.render("databricks")
    return sql if is_read_only_select(sql) else None


def mapping_of(visual: Item, m: Match | None, reason: str = "") -> dict[str, object]:
    """The mapper's entry for one visual: matched, or not with ``unmapped_reason``."""
    entry: dict[str, object] = {
        "visual_id": visual.get("visual_id"),
        "page_name": visual.get("page_name"),
        "visual_type": visual.get("visual_type"),
        "chart_title": "",
        "ucmv_view": m.view if m else None,
        "dimensions": m.dimensions if m else [],
        "measures": m.measures if m else [],
        "sql": match_sql(m) if m else None,
    }
    if m is None:
        entry["unmapped_reason"] = reason or "no metric view matched"
        return entry
    entry["matched_by"] = m.by
    if m.notes:
        entry["match_notes"] = m.notes
    if m.info:
        entry["match_info"] = m.info
    if m.parameters:
        entry["view_parameters"] = m.parameters
    return entry
