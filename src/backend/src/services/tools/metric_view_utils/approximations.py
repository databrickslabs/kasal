"""Approximated measures (option ``approximations``): the closest view form of a measure that has no
exact one, placed in the view and labelled.

Kasal has three kinds of translated measure, and every count keeps them apart:

* exact: the view's value is Power BI's;
* a stated difference (``stated_differences.py``): the value is Power BI's under a condition the
  measure names (a grain, a fixed what-if value, the grand total of a switch);
* an approximation (``TranslationResult.approximation``): the value is the closest the view can
  hold. The text says what differs from the DAX. It is set only here, by the rules below and by the
  LLM fallback's approximation round (``dax_llm_approximation.py``), and only on a measure that has
  no exact or stated-difference translation: an approximation never replaces one.

``label`` (the default) places approximations; ``off`` leaves those measures gaps, exactly as before
the option existed: nothing in the answer, the views or the report changes.

The approximations the rules write:

* a measure over several facts, placed on its main fact with the part of each other fact joined on
  the keys the facts share (``cross_fact_parts``): "the part from <fact> is joined on <keys>".
* a table whose source reads all rows where the model keeps only the first N (a row-limit
  parameter that has a value, ``source_approximation``): every measure on the table, and every
  measure whose DAX reads it.
* ``ALLSELECTED(T[c])`` in a CALCULATE is read as ``ALL(T[c])`` (``context_removal``): the view has no
  report selection to keep, so it removes the column's filter as ``ALL`` does. Equal to Power BI where
  nothing outside the visual (a slicer, a page or report filter) filters the column.

A measure that reads an approximated measure (``[Name]`` in its DAX, at any depth) carries the label
too, as ``through [Name]: <its text>`` (``inherit``), so a dependent is never counted exact.

Pure functions over the view specs; no I/O.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping

from . import stated_differences
from .data_classes import MetricViewSpec, TranslationResult

OPTION = "approximations"
MODES = ("off", "label")
#: ``label`` by default: like Power BI's own import of a model into a metric view, a measure with
#: no exact form is placed with its closest form, and every count keeps it apart from the exact ones.
DEFAULT = "label"
#: Key the approximation round sets on an answer it judges (``dax_llm_fallback._apply_parsed``):
#: the answer's statement covers a row iterator read at the query's grain.
APPROXIMATING = "_approximating"
#: The comment marker of an approximated measure (``yaml_measure_render``).
COMMENT_MARKER = "APPROXIMATION: "
#: Where an approximation came from, in the answer's list.
RULE, LLM, INHERITED, SOURCE = "rule", "llm", "inherited", "source"
CROSS_FACT = "cross_fact"
#: How the text of a measure over several facts placed on its main fact begins and what it names
#: (``cross_fact_parts``); the other text that begins "the part from" (``slicer_homed``) does not
#: name a join.
CROSS_FACT_HEAD, CROSS_FACT_MARK = "the part from ", " is joined on "
#: How the approximation of a table whose source reads all rows past a row limit begins
#: (``m_combine``, ``source_approximation``).
ROW_LIMIT_TEXT = "the model limits each source query to the first "
_THROUGH = "through ["
#: A removed target the rules read as ALL although the DAX says ALLSELECTED (``context_removal``).
ALLSELECTED_KEY = "allselected"
_MAX_TEXT = 300
#: The match bar the reconciliation summary counts against (the benchmark's default).
_BAR_PCT = 90.0


def parse_mode(raw: object) -> str:
    """``off`` or ``label``; unset is the default. Raises ``ValueError`` on anything else."""
    if raw is None or (isinstance(raw, str) and not raw.strip()):
        return DEFAULT
    if isinstance(raw, bool):
        return "label" if raw else "off"
    text = str(raw).strip().lower()
    if text in {"false", "no", "0", "none"}:
        return "off"
    if text in {"true", "yes", "1", "on"}:
        return "label"
    if text not in MODES:
        raise ValueError(f"{OPTION} must be one of {', '.join(MODES)}; got {raw!r}")
    return text


def enabled(config: Mapping[str, object] | None) -> bool:
    """Whether approximations are placed (``label``). A value that does not parse is ``off``:
    the safe reading, and ``apply_config_overlays`` refuses it before a run starts."""
    try:
        return parse_mode((config or {}).get(OPTION)) == "label"
    except ValueError:
        return False


#: Which measures the LLM approximation round offers (``dax_llm_approximation.eligible``):
#: ``refused`` the LLM's declines and guard rejections and the selection switches the rules could
#: not read; ``all`` (default) every measure of the view still without a translation, apart from
#: text, a slicer or what-if value, and a measure with no DAX. The guards are the same for both.
SCOPE_OPTION = "approximation_scope"
SCOPES = ("refused", "all")
DEFAULT_SCOPE = "all"


def parse_scope(raw: object) -> str:
    """``refused`` or ``all``; unset is the default. Raises ``ValueError`` on anything else."""
    if raw is None or (isinstance(raw, str) and not raw.strip()):
        return DEFAULT_SCOPE
    text = str(raw).strip().lower()
    if text not in SCOPES:
        raise ValueError(
            f"{SCOPE_OPTION} must be one of {', '.join(SCOPES)}; got {raw!r}"
        )
    return text


def round_scope(config: Mapping[str, object] | None) -> str:
    """The LLM approximation round of a run: "" when approximations are off, else its scope.
    A scope that does not parse is ``refused`` (``apply_config_overlays`` refuses it first).
    """
    if not enabled(config):
        return ""
    try:
        return parse_scope((config or {}).get(SCOPE_OPTION))
    except ValueError:
        return "refused"


def one_line(text: object) -> str:
    """The statement as one line, at most ``_MAX_TEXT`` characters."""
    flat = " ".join(str(text or "").split())
    return flat if len(flat) <= _MAX_TEXT else flat[: _MAX_TEXT - 3] + "..."


def allselected_text(
    targets: Iterable[Mapping[str, object]], windowed: Iterable[str] = ()
) -> str:
    """The approximation of a measure whose ``ALLSELECTED`` targets the rules read as ``ALL``;
    "" when none was. ``windowed``: the view dimensions whose grouping and filter it ignores.
    """
    names = [
        (
            f"'{t.get('table')}'[{t.get('column')}]"
            if t.get("column")
            else f"'{t.get('table')}'"
        )
        for t in targets
        if t.get(ALLSELECTED_KEY)
    ]
    if not names:
        return ""
    shown = ", ".join(dict.fromkeys(names))
    dims = ", ".join(dict.fromkeys(windowed))
    ignored = (
        f"; the value ignores the query's grouping and filter on {dims}" if dims else ""
    )
    return (
        f"ALLSELECTED({shown}) read as ALL({shown}){ignored}. Equal to Power BI where nothing "
        f"outside the visual (a slicer, a page or report filter) filters {shown}; with such a "
        "filter Power BI keeps the selection and this view does not"
    )


def comment_suffix(measure: TranslationResult) -> str:
    """The comment text of an approximated measure; "" for any other."""
    if not measure.approximation:
        return ""
    return f" · {COMMENT_MARKER}{measure.approximation}"


def inherit(specs: Mapping[str, MetricViewSpec]) -> list[str]:
    """Label every translated measure that reads an approximated one (transitively, across views).
    Returns the views whose measures changed."""
    measures = [(key, m) for key, spec in specs.items() for m in spec.measures]
    names = stated_differences.view_names(m for _, m in measures)
    # Lower-case name -> the approximated measures it reads, at the root: (name, own text).
    roots: dict[str, list[tuple[str, str]]] = {
        str(m.original_name or "").lower(): [(str(m.original_name), m.approximation)]
        for _, m in measures
        if m.approximation
    }
    changed: set[str] = set()
    while roots:
        grown = False
        for key, measure in measures:
            original = str(measure.original_name or "").lower()
            if original in roots or measure.helper_of:
                continue
            # ``[Name]`` in the DAX and ``MEASURE(name)`` in the SQL: any arithmetic of measures.
            bases = sorted(
                ref for ref in stated_differences.reads(measure, names) if ref in roots
            )
            if not bases:
                continue
            found = list(dict.fromkeys(root for base in bases for root in roots[base]))
            measure.approximation = "; ".join(
                f"{_THROUGH}{name}]: {text}" for name, text in found
            )
            roots[original] = found
            changed.add(key)
            grown = True
        if not grown:
            break
    return sorted(changed)


def _source(measure: TranslationResult) -> str:
    if measure.approximation.startswith(_THROUGH):
        return INHERITED
    if measure.approximation.startswith(ROW_LIMIT_TEXT):
        return SOURCE
    text = measure.approximation
    if text.startswith(CROSS_FACT_HEAD) and CROSS_FACT_MARK in text:
        return CROSS_FACT
    return LLM if measure.category == "llm_translated" else RULE


def listing(specs: Mapping[str, MetricViewSpec]) -> dict[str, object]:
    """The answer's ``limitations["approximations"]``: how many, and each with its text."""
    rows = [
        {
            "table": key,
            "measure": m.measure_name,
            "original_name": m.original_name,
            "source": _source(m),
            "approximation": m.approximation,
        }
        for key, spec in sorted(specs.items())
        for m in spec.measures
        if m.approximation and not m.helper_of
    ]
    by_source: dict[str, int] = {}
    for row in rows:
        by_source[str(row["source"])] = by_source.get(str(row["source"]), 0) + 1
    return {"count": len(rows), "by_source": by_source, "measures": rows}


def finish(
    specs: Mapping[str, MetricViewSpec], config: Mapping[str, object], limitations: dict
) -> list[str]:
    """After every measure is placed: the labels propagate to dependents, and the answer lists
    them. With the option off nothing is written (no measure can carry a label then)."""
    if not enabled(config):
        return []
    changed = inherit(specs)
    limitations[OPTION] = listing(specs)
    return changed


def report_lines(limitations: Mapping[str, object]) -> list[str]:
    """The migration report's section; none when nothing is approximated."""
    found = limitations.get(OPTION)
    rows = found.get("measures") if isinstance(found, Mapping) else None
    if not rows:
        return []
    lines = [
        "",
        "## Approximated Measures",
        "",
        f"{len(rows)} measure(s) are in a view as an APPROXIMATION: the closest form a metric "
        "view can hold, not Power BI's value. They are counted apart from the exact measures "
        "and from those with a stated difference. Check them against Power BI before use.",
        "",
        "| Table | Measure | Source | What differs |",
        "|-------|---------|--------|--------------|",
    ]
    for row in rows:
        text = str(row.get("approximation") or "").replace("|", "\\|")
        lines.append(
            f"| {row.get('table')} | {row.get('original_name')} | {row.get('source')} | {text} |"
        )
    return lines


def _short_view(name: object) -> str:
    return str(name).rsplit(".", 1)[-1]


def _map(value: object) -> Mapping[str, object]:
    return value if isinstance(value, Mapping) else {}


def _share(
    views: Mapping[str, object], keys: set[str], measure: object
) -> float | None:
    """The measure's ``pct_aligned`` in the view's comparison; None when it was not compared."""
    for name, report in views.items():
        if _short_view(name) in keys or str(name) in keys:
            entry = _map(_map(_map(report).get("measures")).get(str(measure)))
            value = entry.get("pct_aligned")
            if isinstance(value, (int, float)) and not isinstance(value, bool):
                return float(value)
            return None
    return None


def reconciled(
    answer: Mapping[str, object], bar_pct: float = _BAR_PCT
) -> dict[str, object] | None:
    """The approximated measures of a reconciled run with their match share, apart from the rest:
    which approximations Power BI agrees with. None when the run approximated nothing.
    """
    rows = _map(_map(answer.get("limitations")).get(OPTION)).get("measures")
    if not isinstance(rows, list) or not rows:
        return None
    views = _map(_map(answer.get("reconciliation")).get("views"))
    summary = _map(answer.get("specs_summary"))
    out: list[dict[str, object]] = []
    shares: list[float] = []
    for row in rows:
        entry = _map(row)
        table = str(entry.get("table") or "")
        view = _map(summary.get(table)).get("view_name") or table
        share = _share(views, {table, _short_view(view)}, entry.get("measure"))
        if share is not None:
            shares.append(share)
        out.append({**entry, "pct_aligned": share})
    return {
        "approximated": len(out),
        "compared": len(shares),
        "at_or_above_bar": sum(1 for share in shares if share >= bar_pct),
        "bar_pct": bar_pct,
        "measures": out,
    }
