"""Measure-section renderers for the UC Metric View YAML.

Each ``render_*`` function appends the YAML block for one measure bucket
(base / DAX-translated / SWITCH-decomposed / aggregated-column / untranslated
comments) to ``lines``. ``emit_yaml`` decides which buckets exist and in what
order; this module only knows how one bucket is written.
"""

from __future__ import annotations

import logging
import re

from . import approximations, measure_value_type, stated_differences, window_specs
from .data_classes import MetricViewSpec, TranslationResult
from .drift.fingerprint import dax_fingerprint
from .measure_order import dependency_runs
from .metadata_generator import MetadataGenerator
from .replacing_filters import ReplacingFilter, caveat_text, replacing_filter
from .utils import col_to_readable
from .yaml_annotations import (
    _categorize_untranslatable,
    _dropped_filter_suffix,
    _indirect_visual_usage_suffix,
    _provenance_suffix,
    _usage_suffix,
    _visual_usage_suffix,
)
from .yaml_scalars import (
    _yaml_scalar,
    _yaml_val,
    expr_value,
    one_line,
    yaml_lines,
)

logger = logging.getLogger(__name__)


def _format_block(lines: list[str], fmt: dict | None) -> None:
    """Append a measure's ``format:`` block (no-op when there is no format)."""
    if not fmt:
        return
    lines.append("    format:")
    lines.append(f'      type: {fmt["type"]}')
    if "currency_code" in fmt:
        lines.append(f'      currency_code: {fmt["currency_code"]}')
    if "decimal_places" in fmt:
        dp = fmt["decimal_places"]
        lines.append("      decimal_places:")
        lines.append(f'        type: {dp.get("type", "exact")}')
        lines.append(f'        places: {dp["places"]}')


def _measure_format(
    m_override: dict,
    meta_gen: MetadataGenerator | None,
    name: str,
    expr: str,
    original: str = "",
    dax: str = "",
    text_names: frozenset[str] = frozenset(),
) -> tuple[dict, dict | None]:
    """Resolve ``(meta, format)``: an explicit per-measure override wins. A measure whose value
    is text gets no format (``measure_value_type``): Unity Catalog refuses a numeric format on
    a STRING column, and with it the whole view."""
    meta = (
        meta_gen.get_measure_meta(name, sql_expr=expr, pbi_name=original)
        if meta_gen is not None
        else {}
    )
    fmt, dropped = measure_value_type.compatible_format(
        m_override.get("format") or meta.get("format"), expr, dax, text_names
    )
    if dropped:
        logger.info("[UCMV] %s: no display format, the value is text or boolean", name)
    return meta, fmt


def text_measure_names(measures: list[TranslationResult]) -> frozenset[str]:
    """Lower-case names of the measures whose value is text, also through ``MEASURE()``."""
    names: set[str] = set()
    for _ in range(4):
        found = {
            m.measure_name.lower()
            for m in measures
            if m.sql_expr
            and measure_value_type.text_valued(m.sql_expr, m.dax_expression, names)
        }
        if found == names:
            break
        names = found
    return frozenset(names)


def render_base_measures(
    lines: list[str],
    base_measures: list[TranslationResult],
    measure_overrides: dict,
    meta_gen: MetadataGenerator,
) -> None:
    """Append the ``measures:`` block for base (SUM-over-column) measures."""
    lines.append(
        f"# \u2500\u2500\u2500 Base Measures ({len(base_measures)}) "
        + "\u2500" * (58 - len(str(len(base_measures))))
    )
    lines.append("")
    lines.append("measures:")
    for m in base_measures:
        lines.append(f"  - name: {m.measure_name}")
        expr = m.sql_expr
        if expr is None:
            continue
        lines.append(f"    expr: {expr_value(expr)}")
        # Use per-table metadata override, fall back to generated
        m_override = measure_overrides.get(m.measure_name, {})
        if m_override.get("comment"):
            comment = m_override["comment"]  # human override wins verbatim
        else:
            comment = (
                m.skip_reason or col_to_readable(m.measure_name)
            ) + _provenance_suffix(m)
        comment += _usage_suffix(m.referenced_by)
        comment += _visual_usage_suffix(m)
        comment += _indirect_visual_usage_suffix(m)
        lines.append(f"    comment: {_yaml_val(comment)}")
        m_meta, fmt = _measure_format(
            m_override,
            meta_gen,
            m.measure_name,
            expr,
            m.original_name,
            m.dax_expression or "",
        )
        display_name = m_override.get("display_name") or m_meta.get("display_name", "")
        if display_name:
            lines.append(f"    display_name: {_yaml_val(display_name)}")
        # Format BEFORE synonyms (matching customer target style)
        _format_block(lines, fmt)
        synonyms = m_override.get("synonyms", [])
        if synonyms:
            lines.append("    synonyms:")
            for syn in synonyms:
                lines.append(f"      - {_yaml_val(syn)}")
        lines.append("")


def _window_lines(window: object) -> list[str]:
    """The ``window:`` block of a measure (nothing when it has none). ``offset`` is the shift of
    a prior-year or previous-period measure (``prior_year.py``); a to-date total is cumulative
    and takes no ``semiadditive``."""
    found = window_specs.specs(window)
    if not found:
        return []
    to_date = window_specs.is_cumulative(found)
    lines = ["    window:"]
    for spec in found:
        lines += [
            f"      - order: {spec['order']}",
            f"        range: {spec['range']}",
        ]
        if spec.get("offset") is not None:
            lines.append(f"        offset: {spec['offset']}")
        # A to-date total is additive over its periods: no semi-additive rule on either spec.
        if not to_date and spec["range"] not in ("cumulative", "all"):
            lines.append(f"        semiadditive: {spec.get('semiadditive', 'last')}")
    return lines


def _window_caveat(window: object) -> str:
    """What a reader has to know about a window measure, for its comment: the query-time
    requirement of each kind of window (the grain it must be grouped at)."""
    found = window_specs.specs(window)
    if not found:
        return ""
    if window_specs.only_all(window):
        orders = ", ".join(window_specs.orders(window))
        return (
            f" · context removed on {orders}: the value ignores the query's grouping and "
            "filter on them, as the filter of the measure does"
        )
    if window_specs.is_cumulative(window):
        order, reset = window_specs.orders(window)[0], window_specs.reset_order(window)
        return (
            f" · to date: the running total of {order} from the start of each {reset}. "
            f"Group by {order}; grouped by a coarser period it is not the to-date value"
        )
    if window_specs.is_offset(window):
        spec = found[0]
        order, offset = spec.get("order", "period"), str(spec.get("offset"))
        if offset in {"-1 year", "-1000", "-100"}:
            return (
                f" · prior year: the value one year before each {order}. Group by "
                f"{order} and by no other time dimension"
            )
        count, unit = offset.lstrip("-").split(" ", 1)
        unit = unit if count == "1" else f"{unit}s"
        return (
            f" · previous period: the value {count} {unit} before each {order}. "
            f"Group by {order} and by no other time dimension; grouped by a coarser "
            "period it is not the previous period"
        )
    if not found[0].get("semiadditive"):
        return ""
    # M11: a semi-additive (latest-period) measure is NOT additive over its order
    # column — flag it so a reviewer/Genie doesn't sum it across periods.
    order = found[0].get("order", "period")
    return (
        f" · CAVEAT: non-additive — value taken at the "
        f"{found[0].get('semiadditive', 'last')} "
        f"{order} of the selected "
        f"period (semi-additive snapshot; do not sum across periods)"
    )


def render_dax_measures(
    lines: list[str],
    dax_measures: list[TranslationResult],
    measure_overrides: dict,
    meta_gen: MetadataGenerator,
    budget_suffix: str,
    percentage_multiplier_patterns: list[str] | None,
    spec: MetricViewSpec | None = None,
    findings: list[tuple[str, ReplacingFilter]] | None = None,
    peers: list[TranslationResult] | None = None,
) -> None:
    """Append the DAX-translated measure entries (one section header + measures). ``spec`` is
    the view the measures belong to: a measure whose CALCULATE filter replaces a dimension of
    it is caveated (``replacing_filters``), and ``findings`` receives each such measure.
    ``peers``: all of the view's DAX-translated measures, when ``dax_measures`` is one run of
    them (``measure_order``); names and display names are decided against all of them.
    """
    lines.append(
        f"  # \u2500\u2500\u2500 DAX-Translated Measures ({len(dax_measures)}) "
        + "\u2500" * (50 - len(str(len(dax_measures))))
    )
    lines.append("")
    all_dax = peers or dax_measures
    text_names = text_measure_names(all_dax)
    for m in dax_measures:
        if not m.sql_expr:
            continue  # safety: skip measures with no SQL
        lines.append(f"  - name: {m.measure_name}")
        expr = m.sql_expr
        # Apply percentage multiplier only if explicitly configured via patterns
        if percentage_multiplier_patterns and "/" in expr:
            for _pmp in percentage_multiplier_patterns:
                if re.search(_pmp, m.measure_name, re.IGNORECASE):
                    expr = f"100*{expr}"
                    break
        if (
            any(c in expr for c in ("'", '"', ":", "#", "{", "}", "[", "]"))
            or "FILTER" in expr
        ):
            if len(expr) > 120 or "\n" in expr or ('"' in expr and "'" in expr):
                # Use the shared scalar formatter: multi-line values become a
                # properly-indented block scalar (|-). Writing a raw multi-line
                # string after 'expr: >-' left continuation lines unindented and
                # broke YAML parsing ("while scanning a simple key").
                lines.append(f"    expr: {_yaml_scalar(expr, indent=4)}")
            elif '"' in expr:
                lines.append(f"    expr: '{expr}'")
            else:
                # Double-quoted YAML reads a backslash as an escape, and a SQL
                # string literal carries one (Databricks writes a quote as \').
                lines.append('    expr: "' + expr.replace("\\", "\\\\") + '"')
        else:
            lines.append(f"    expr: {expr_value(expr)}")
        lines.extend(_window_lines(m.window_spec))
        # Comment and metadata from per-table overrides or auto-generated
        m_override = measure_overrides.get(m.measure_name, {})
        m_meta, fmt = _measure_format(
            m_override,
            meta_gen,
            m.measure_name,
            expr,
            m.original_name,
            m.dax_expression or "",
            text_names,
        )
        format_dropped = fmt is None and bool(
            m_override.get("format") or m_meta.get("format")
        )
        dax_comment = m_override.get("comment", "")
        if not dax_comment:
            if m.original_name != m.measure_name:
                dax_comment = f"PBI: {m.original_name}"
            # Source-DAX fingerprint, early in the comment so UC's 4000-char
            # truncation never drops it — the drift monitor compares it with
            # today's DAX to detect a measure changed in Power BI.
            _fp = dax_fingerprint(getattr(m, "dax_expression", "") or "")
            if _fp:
                dax_comment = f"{dax_comment} · {_fp}" if dax_comment else _fp
            # Early too, so the 4000-char truncation never drops it (approximations.py).
            dax_comment += approximations.comment_suffix(m)
            dax_comment += _provenance_suffix(m)
            dax_comment += _dropped_filter_suffix(m)
            dax_comment += _window_caveat(m.window_spec)
            dax_comment += m.what_if_note
            dax_comment += stated_differences.comment_suffix(m)
            # A KEEPFILTERS intersects the query's filter: the aggregate's predicate is the measure.
            found = (
                None
                if m.keep_filters or not spec
                else replacing_filter(spec, m.dax_expression or "")
            )
            if found is not None and window_specs.covers_all(
                m.window_spec, found.dimensions
            ):
                found = None  # placed by a window over the dimension (context_removal)
            if found is not None:
                dax_comment += caveat_text(found)
                if findings is not None:
                    findings.append((m.measure_name, found))
        dax_comment += _usage_suffix(m.referenced_by)
        dax_comment += _visual_usage_suffix(m)
        dax_comment += _indirect_visual_usage_suffix(m)
        if format_dropped:
            dax_comment += measure_value_type.NOTE
        if dax_comment:
            lines.append(f"    comment: {_yaml_val(dax_comment)}")
        dax_display = m_override.get("display_name", "")
        if not dax_display:
            dax_display = m_meta.get("display_name", "")
            if dax_display:
                if m.measure_name.endswith(budget_suffix):
                    dax_display += " (Budget)"
                elif any(
                    m.measure_name.replace(budget_suffix, "") == m2.measure_name
                    for m2 in all_dax
                    if m2.measure_name.endswith(budget_suffix)
                ):
                    dax_display += " (Actual)"
        if dax_display:
            lines.append(f"    display_name: {_yaml_val(dax_display)}")
        # Format BEFORE synonyms (matching customer target style)
        _format_block(lines, fmt)
        # Synonyms AFTER format
        synonyms = m_override.get("synonyms", [])
        if synonyms:
            lines.append("    synonyms:")
            for syn in synonyms:
                lines.append(f"      - {_yaml_val(syn)}")
        lines.append("")


def render_switch_measures(
    lines: list[str],
    switch_measures: list[TranslationResult],
    meta_gen: MetadataGenerator | None = None,
) -> None:
    """Append the SWITCH-decomposed measure entries."""
    lines.append(
        f"  # \u2500\u2500\u2500 SWITCH-Decomposed Measures ({len(switch_measures)}) "
        + "\u2500" * (46 - len(str(len(switch_measures))))
    )
    lines.append("")
    for m in switch_measures:
        lines.append(f"  - name: {m.measure_name}")
        expr = m.sql_expr
        if expr is None:
            continue
        if len(expr) > 120 or "FILTER" in expr or "\n" in expr:
            # Shared scalar formatter → multi-line becomes an indented block
            # scalar (|-); avoids the unindented-continuation YAML parse error.
            lines.append(f"    expr: {_yaml_scalar(expr, indent=4)}")
        else:
            lines.append(f"    expr: {expr_value(expr)}")
        lines.extend(_window_lines(m.window_spec))
        lines.append(
            f"    comment: {_yaml_val(m.skip_reason + _usage_suffix(m.referenced_by) + _visual_usage_suffix(m) + _indirect_visual_usage_suffix(m))}"
        )
        _, fmt = _measure_format(
            {}, meta_gen, m.measure_name, expr, m.original_name, m.dax_expression or ""
        )
        _format_block(lines, fmt)
        lines.append("")


def render_implicit_measures(
    lines: list[str],
    implicit_measures: list[TranslationResult],
    meta_gen: MetadataGenerator | None = None,
) -> None:
    """Append the aggregated-column (implicit visual column) measure entries."""
    # Its own labeled section \u2014 never folded into "DAX-Translated" \u2014 so a
    # reviewer sees at a glance that these came from a raw column PBI
    # itself aggregates, not from a named measure's DAX. The comment
    # (built in table_processor.py's Step 6d) always states that, and
    # `_visual_usage_suffix` always appends "Used on: <pages>" since a
    # column only reaches this bucket by being found in a visual.
    lines.append(
        f"  # \u2500\u2500\u2500 Aggregated Column Measures ({len(implicit_measures)}) "
        + "\u2500" * (44 - len(str(len(implicit_measures))))
    )
    lines.append("")
    for m in implicit_measures:
        lines.append(f"  - name: {m.measure_name}")
        expr = m.sql_expr
        if expr is None:
            continue
        lines.append(f"    expr: {expr_value(expr)}")
        lines.append(
            f"    comment: {_yaml_val(m.skip_reason + _usage_suffix(m.referenced_by) + _visual_usage_suffix(m) + _indirect_visual_usage_suffix(m))}"
        )
        _, fmt = _measure_format(
            {}, meta_gen, m.measure_name, expr, m.original_name, m.dax_expression or ""
        )
        _format_block(lines, fmt)
        lines.append("")


def render_measure_sections(
    lines: list[str],
    spec: MetricViewSpec,
    sections: tuple[
        list[TranslationResult],
        list[TranslationResult],
        list[TranslationResult],
        list[TranslationResult],
    ],
    measure_overrides: dict,
    meta_gen: MetadataGenerator,
    budget_suffix: str,
    percentage_multiplier_patterns: list[str] | None,
    findings: list[tuple[str, ReplacingFilter]] | None = None,
) -> None:
    """Append the ``measures:`` block: base measures, then the DAX-translated,
    SWITCH-decomposed and aggregated-column ones in dependency order (``measure_order``):
    Unity Catalog resolves ``MEASURE(x)`` only against the measures above it, so a section
    is split where a later one must come first."""
    base, dax, switch, implicit = sections
    if base:
        render_base_measures(lines, base, measure_overrides, meta_gen)
    else:
        lines.append("measures:")
    runs = dependency_runs([("dax", dax), ("switch", switch), ("implicit", implicit)])
    for kind, run in runs:
        if kind == "dax":
            render_dax_measures(
                lines,
                run,
                measure_overrides,
                meta_gen,
                budget_suffix,
                percentage_multiplier_patterns,
                spec,
                findings,
                peers=dax,
            )
        elif kind == "switch":
            render_switch_measures(lines, run, meta_gen)
        else:
            render_implicit_measures(lines, run, meta_gen)


def _review_draft_lines(lines: list[str], m: TranslationResult) -> None:
    """The refused LLM proposal under a not-emitted measure's DAX (review_drafts.py): a comment,
    never a measure. Each line is a YAML comment line, like the DAX above it."""
    draft = getattr(m, "review_draft", None) or {}
    if not draft.get("sql"):
        return
    sql_lines = yaml_lines(draft["sql"])
    lines.append(f"  #       Draft SQL (not deployed, needs review): {sql_lines[0]}")
    for sql_line in sql_lines[1:]:
        lines.append(f"  #         {sql_line}")
    lines.append(
        f"  #       Not placed because: {one_line(str(draft.get('objection') or ''))}"
    )


def render_untranslatable_comments(lines: list[str], spec: MetricViewSpec) -> None:
    """Append the commented-out ``Not emitted as measures`` block with DAX + drafts."""
    lines.append(
        f"  # \u2500\u2500\u2500 Not emitted as measures ({len(spec.untranslatable)}) \u2014 grouped by reason \u2500\u2500\u2500"
    )
    # Group by human category so a reviewer sees WHY each measure was skipped
    # (display artifact / slicer-scalar / dynamic selector / prior-year /
    # complex-DAX-needs-manual). Within a group, highest-usage first.
    _by_cat: dict[str, list] = {}
    _cat_why: dict[str, str] = {}
    for m in spec.untranslatable:
        cat, why = _categorize_untranslatable(m)
        _by_cat.setdefault(cat, []).append(m)
        _cat_why.setdefault(cat, why)
    # Stable, informative order: the "not-a-measure-by-nature" buckets first
    # (expected, no action), then the ones that need work.
    _order = [
        "display artifact",
        "slicer/scalar helper",
        "dynamic KPI selector",
        "disconnected-slicer dispatch (TREATAS)",
        "parameter/label lookup (LOOKUPVALUE)",
        "prior-year time-intelligence",
        "distinct-count pattern",
        # translatable-with-source-view-work buckets last (actionable):
        "fixed-LOD (ALLEXCEPT)",
        "top-N row selection (TOPN)",
        "group-then-aggregate (SUMMARIZE/CALCULATETABLE)",
        "complex DAX \u2014 needs manual translation",
    ]
    for cat in _order + [c for c in _by_cat if c not in _order]:
        ms = _by_cat.get(cat)
        if not ms:
            continue
        lines.append("  #")
        lines.append(
            f"  # [{one_line(cat)}] ({len(ms)}) \u2014 {one_line(_cat_why[cat])}"
        )
        for m in sorted(ms, key=lambda x: x.referenced_by, reverse=True):
            lines.append(
                "  #   - "
                + one_line(
                    f"{m.original_name}{_usage_suffix(m.referenced_by)}"
                    f"{_visual_usage_suffix(m)}{_indirect_visual_usage_suffix(m)}"
                )
            )
            # Preserve the full original DAX so a reviewer can hand-translate
            # without re-opening the PBIX. Each DAX line is emitted as its own
            # comment line (multi-line DAX would otherwise break YAML). Indented
            # under the measure name for readability.
            dax = (getattr(m, "dax_expression", "") or "").strip()
            if dax:
                lines.append("  #       DAX:")
                for dax_line in yaml_lines(dax):
                    lines.append(f"  #         {dax_line}")
            _review_draft_lines(lines, m)
            # Best-effort, UNVERIFIED source-view SQL scaffold for the cross-fact /
            # multi-stage cases — a starting point to build a new view + UCMV on it.
            # Never an emitted measure; the reviewer completes + verifies it.
            try:
                from .recovery_recommender import draft_source_view

                _draft = draft_source_view(
                    dax, measure_name=m.measure_name, fact_table=spec.fact_table_key
                )
            except Exception:  # the scaffold is optional; the measure stays documented
                logger.warning(
                    "source-view draft failed for %s", m.measure_name, exc_info=True
                )
                _draft = None
            if _draft:
                lines.append(
                    "  #       SOURCE-VIEW DRAFT (build this, then a UCMV on it):"
                )
                for _dl in yaml_lines(_draft):
                    lines.append(f"  #         {_dl}")
