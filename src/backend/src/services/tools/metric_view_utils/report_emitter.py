"""Migration Report Emitter — generates markdown report from pipeline results."""

from __future__ import annotations

from datetime import datetime

from .data_classes import MetricViewSpec
from . import approximations, static_rank_report, what_if_report
from .replacing_filters import ReplacingFilter, replacing_filter_section

# Class-based fallback proposals, used only when the LLM gave no actionable
# explanation (deterministic declines / uncategorized). When present, the LLM's
# own explanation is preferred — it is usually the concrete recipe already.
_CLASS_PROPOSAL = {
    "display_layer": "Not a metric — rebuild in the AI/BI dashboard layer (slicer parameter, label, or conditional format).",
    "architecture_change": "Needs a source-view change (declare a join, UNION the facts, or precompute a column) before it can be a single-source measure.",
    "unsupported": "No UC metric-view equivalent — handle in the dashboard layer or omit.",
    "composed": "Translate the referenced base measure(s) first, then compose this one via MEASURE().",
    "out_of_scope": "References a table/measure outside this fact — allocate it to its owning fact, or handle as multi-fact.",
    "filtered": "Expressible as SUM(...) FILTER (WHERE ...) once the referenced column/join is in scope.",
}


def build_proposal(
    dax_class: str | None, explanation: str | None, skip_reason: str | None = None
) -> str:
    """A single actionable next-step for a not-emitted measure.

    Prefers the LLM's own explanation — it is usually the concrete recipe
    ("precompute the scorecard KPI as a column", "add the calendar date_py
    join") — and falls back to a class-based recommendation so EVERY declined
    measure carries a proposal, not just a terse reason.
    """
    exp = (explanation or "").strip()
    if exp:
        return exp
    return _CLASS_PROPOSAL.get(
        (dax_class or "").strip(),
        "Manual translation required — map the DAX to a source-view expression or a dashboard element.",
    )


def _source_gap_sections(limitations: dict) -> list[str]:
    """Gaps the YAML itself does not show, reported like untranslatable
    measures: dimension joins that were dropped, and Power Query type
    conversions the view does not apply."""
    lines: list[str] = []
    dropped = limitations.get("dropped_dimension_joins") or []
    if dropped:
        lines += [
            "## Dimension Joins Not Emitted",
            "",
            "These dimensions are referenced by measures but have no physical "
            "source the view can join safely, so the view does not offer them.",
            "",
            "| Fact | Dimension | Reason | Measures that need it |",
            "|------|-----------|--------|-----------------------|",
        ]
        lines += [
            f"| {d['fact']} | {d['dimension']} | {d['reason']} | "
            f"{', '.join(d.get('measures') or []) or '-'} |"
            for d in dropped
        ]
        lines.append("")
    type_changes = limitations.get("type_conversions_not_applied") or {}
    if type_changes:
        lines += [
            "## Power Query Type Conversions Not Applied",
            "",
            "The view reads the physical table, so these conversions from the "
            "Power Query steps are not applied and values can differ (whole-number "
            "types round, Currency rounds to 4 decimals, date drops the time). "
            "Apply the SQL shown in a source view to reproduce them.",
            "",
            "| Table | Conversion |",
            "|-------|------------|",
        ]
        for table, notes in sorted(type_changes.items()):
            lines += [f"| {table} | {note} |" for note in notes]
        lines.append("")
    return lines


def _executive_summary_lines(
    stats: dict[str, dict], all_specs: dict[str, MetricViewSpec]
) -> list[str]:
    """Headline counts: measures in scope, translated, artifacts and coverage."""
    lines: list[str] = []
    # ── Executive Summary ──────────────────────────────────────────────────

    lines.append("# UC Metric View Migration Report")
    lines.append("")
    lines.append(f"Generated: {datetime.now():%Y-%m-%d %H:%M}")
    lines.append("")

    total_measures = sum(
        s.get("total", 0) for k, s in stats.items() if k != "__unassigned__"
    )
    total_translated = sum(
        s.get("translated", 0) for k, s in stats.items() if k != "__unassigned__"
    )
    total_artifacts = sum(
        s.get("artifacts", 0) for k, s in stats.items() if k != "__unassigned__"
    )
    total_views = len(all_specs)
    real_scope = total_measures - total_artifacts
    real_pct = total_translated * 100 // real_scope if real_scope > 0 else 0

    lines.append("## Executive Summary")
    lines.append("")
    lines.append("| Metric | Value |")
    lines.append("|--------|-------|")
    lines.append(f"| Metric views generated | {total_views} |")
    lines.append(f"| Total measures in scope | {total_measures} |")
    lines.append(f"| PBI UI artifacts (excluded) | {total_artifacts} |")
    lines.append(f"| Real business measures | {real_scope} |")
    lines.append(f"| **Successfully translated** | **{total_translated}** |")
    lines.append(f"| **Business coverage** | **{real_pct}%** |")
    lines.append(f"| Gaps remaining | {real_scope - total_translated} |")
    lines.append("")
    return lines


def _per_table_lines(stats: dict[str, dict]) -> list[str]:
    """One row per table: translated (base/dax/switch), artifacts, gaps, coverage."""
    lines: list[str] = []
    # ── Per-Table Breakdown ────────────────────────────────────────────────

    lines.append("## Per-Table Results")
    lines.append("")
    lines.append(
        "| Table | Translated | Artifacts | Gaps | Scope | Coverage | Source |"
    )
    lines.append("|-------|-----------|-----------|------|-------|----------|--------|")

    for table_key in sorted(stats.keys()):
        s = stats[table_key]
        if table_key == "__unassigned__":
            lines.append(
                f'| {table_key} | \u2014 | \u2014 | {s["total"]} '
                f'| {s["total"]} | \u2014 | Unassigned |'
            )
            continue
        if s.get("skipped"):
            lines.append(
                f'| {table_key} | \u2014 | \u2014 | {s["total"]} '
                f'| \u2014 | \u2014 | {s.get("skip_reason", "Skipped")} |'
            )
            continue
        art = s.get("artifacts", 0)
        gaps = s.get("untranslatable", 0) - art
        scope = s["total"] - art
        pct = s["translated"] * 100 // scope if scope > 0 else 0
        base = s.get("base", 0)
        dax = s.get("dax", 0)
        sw = s.get("switch", 0)
        lines.append(
            f'| {table_key} | {s["translated"]} ({base}b+{dax}d+{sw}s) '
            f"| {art} | {gaps} | {scope} | {pct}% | MQuery |"
        )
    lines.append("")
    return lines


def _skipped_table_lines(stats: dict[str, dict]) -> list[str]:
    """Tables that produced no view, grouped by cause, with their original M-query."""
    lines: list[str] = []
    # ── Tables not emitted (with the original M-query as a note) ────────────
    # Mirrors the measure-level "not emitted" block: a table that produced no
    # view is surfaced here with WHY (classified) and its original Power Query M
    # source, so a reviewer can act on it instead of it vanishing silently.
    skipped = [
        (k, s)
        for k, s in sorted(stats.items())
        if k != "__unassigned__" and s.get("skipped")
    ]
    if skipped:
        # group by category so "correctly skipped" (inline/dax) reads apart from
        # "extraction gap" (extractable) which needs action.
        _order = ["extractable", "external", "unknown", "dax_calc", "inline_const"]
        _label = {
            "extractable": "Extraction gap — looked extractable but no source resolved (INVESTIGATE)",
            "external": "External non-warehouse source — needs a source-table mapping (customer input)",
            "dax_calc": "DAX calculated / parameter table — computed in-model, no source SQL (expected skip)",
            "inline_const": "Inline constant table (slicer/selector helper) — no warehouse source (expected skip)",
            "unknown": "Unrecognized M source shape",
        }
        lines.append("## Tables not emitted")
        lines.append("")
        lines.append(
            f"{len(skipped)} table(s) produced no metric view. Grouped by cause; "
            "the original Power Query M is shown so the source can be supplied or "
            "the skip confirmed."
        )
        lines.append("")
        by_cat: dict[str, list] = {}
        for k, s in skipped:
            by_cat.setdefault(s.get("skip_category", "unknown"), []).append((k, s))
        for cat in _order + [c for c in by_cat if c not in _order]:
            group = by_cat.get(cat)
            if not group:
                continue
            lines.append(f"### {_label.get(cat, cat)}")
            lines.append("")
            for k, s in group:
                lines.append(f'- **{k}** — {s.get("skip_reason", "skipped")}')
                mq = (s.get("original_mquery") or "").strip()
                if mq:
                    lines.append("  ```m")
                    for ml in mq.split("\n"):
                        lines.append(f"  {ml}")
                    lines.append("  ```")
            lines.append("")
    return lines


def _join_map_lines(all_specs: dict[str, MetricViewSpec]) -> list[str]:
    """Join map: which dimension/fact joins each fact table uses."""
    lines: list[str] = []
    # ── Join Map ───────────────────────────────────────────────────────────

    lines.append("## Join Map")
    lines.append("")
    lines.append("| Fact Table | Join | Source | ON |")
    lines.append("|-----------|------|--------|-----|")
    for table_key, spec in sorted(all_specs.items()):
        for j in spec.joins:
            source = j.get("source", "")
            if len(source) > 60:
                source = source[:57] + "..."
            on_clause = j.get("join_on", j.get("on", ""))
            if len(on_clause) > 60:
                on_clause = on_clause[:57] + "..."
            lines.append(f'| {table_key} | {j["name"]} | `{source}` | `{on_clause}` |')
    lines.append("")
    return lines


def _inactive_relationship_lines(lim: dict) -> list[str]:
    """USERELATIONSHIP inactive relationships and their alternate aliases."""
    lines: list[str] = []
    # ── Inactive Relationships (USERELATIONSHIP) ────────────────────────
    if lim.get("inactive_relationships"):
        lines.append("## Inactive Relationships (USERELATIONSHIP)")
        lines.append("")
        lines.append(
            "These PBI inactive relationships were detected. Measures using USERELATIONSHIP"
        )
        lines.append("get alternate join aliases in the metric view.")
        lines.append("")
        lines.append("| From Table | From Column | To Table | To Column | Alias |")
        lines.append("|-----------|-------------|----------|----------|-------|")
        for irel in lim["inactive_relationships"]:
            alias = f"{irel['to_table'].lower()}_{irel['from_column'].lower()}"
            lines.append(
                f"| {irel['from_table']} | {irel['from_column']} "
                f"| {irel['to_table']} | {irel['to_column']} | {alias} |"
            )
        lines.append("")
    return lines


def _untranslatable_lines(all_specs: dict[str, MetricViewSpec]) -> list[str]:
    """Untranslatable DAX measures with class, reason and proposed approach."""
    lines: list[str] = []
    # ── Untranslatable Measures ────────────────────────────────────────────

    lines.append("## Untranslatable Measures")
    lines.append("")
    lines.append("| Table | Measure | Class | Reason | Proposed approach |")
    lines.append("|-------|---------|-------|--------|-------------------|")
    for table_key, spec in sorted(all_specs.items()):
        for m in spec.untranslatable:
            reason = (m.skip_reason or "Unknown")[:80]
            proposal = build_proposal(
                getattr(m, "dax_class", None),
                getattr(m, "explanation", None),
                m.skip_reason,
            ).replace("|", "\\|")[:200]
            lines.append(
                f'| {table_key} | {m.original_name} | {getattr(m, "dax_class", "") or ""} '
                f"| {reason} | {proposal} |"
            )
    return lines


def _review_draft_lines(all_specs: dict[str, MetricViewSpec]) -> list[str]:
    """Review drafts (review_drafts.py): the SQL a guard refused, for a reviewer. Not placed, not
    deployed, not counted as translated, approximated or a stated difference."""
    count = sum(
        1 for spec in all_specs.values() for m in spec.untranslatable if m.review_draft
    )
    lines = ["", "## Review drafts", ""]
    if not count:
        lines.append("None: no LLM proposal was refused by a guard.")
        return lines
    lines.append(
        f"{count} measure(s) carry a review draft: SQL an LLM proposed that a guard refused. "
        "The draft is not deployed and is not a translation. Its SQL and the guard's objection "
        "are in review.csv (`draft_sql`, `draft_objection`)."
    )
    lines.append(
        "To accept one: copy its SQL into the view's measures, then run the reconciliation."
    )
    return lines


def _business_usage_lines(all_specs: dict[str, MetricViewSpec]) -> list[str]:
    """Visual references (pages and roles) for each translated measure."""
    lines: list[str] = []
    # ── Business Usage (Visual References) ─────────────────────────────────
    # Which report page(s)/visual(s) actually draw or filter on each translated
    # measure (PROP-8) — separates measures business users actually see from
    # ones that exist only as building blocks for other measures. Populated
    # from TranslationResult.used_in_visuals (visual_usage_annotator); silently
    # empty (no section at all) when no visual_usage_index was supplied, e.g.
    # the run had no report_id — that's a normal degrade, not an error.
    _any_usage = any(
        getattr(m, "used_in_visuals", None)
        for spec in all_specs.values()
        for m in spec.measures
    )
    if _any_usage:
        lines.append("## Business Usage (Visual References)")
        lines.append("")
        lines.append(
            "Where each deployed measure is actually seen in the report — a "
            "measure with no rows here still deployed correctly, it just isn't "
            "drawn/filtered by any visual directly (common for an intermediate "
            "measure other measures build on)."
        )
        lines.append("")
        lines.append("| Table | Measure | Pages | Roles |")
        lines.append("|-------|---------|-------|-------|")
        for table_key, spec in sorted(all_specs.items()):
            for m in spec.measures:
                usage = getattr(m, "used_in_visuals", None)
                if not usage:
                    continue
                pages = sorted({o.get("page", "") for o in usage if o.get("page")})
                roles = sorted({o.get("role", "") for o in usage if o.get("role")})
                lines.append(
                    f"| {table_key} | {m.measure_name} "
                    f"| {', '.join(pages)} | {', '.join(roles)} |"
                )
        lines.append("")
    return lines


def _limitation_lines(lim: dict) -> list[str]:
    """Sections for M:N, refresh policies, summarization, RLS, aggregation, perspectives and field parameters."""
    lines: list[str] = []
    # ── M:N Relationships ─────────────────────────────────────────────────

    if lim.get("m2n_relationships"):
        lines.append("## M:N Relationships (Not Migrated)")
        lines.append("")
        lines.append(
            "These many-to-many relationships cannot be directly represented "
            "as UC Metric View joins."
        )
        lines.append(
            "Workarounds: (1) Create a bridge table view in Databricks, "
            "(2) Use pre-joined inline SQL, (3) Skip and handle manually."
        )
        lines.append("")
        lines.append("| From Table | From Column | To Table | To Column |")
        lines.append("|-----------|-------------|----------|----------|")
        for rel in lim["m2n_relationships"]:
            lines.append(
                f"| {rel['from_table']} | {rel['from_column']} "
                f"| {rel['to_table']} | {rel['to_column']} |"
            )
        lines.append("")

    # ── Incremental Refresh Policies ─────────────────────────────────────

    if lim.get("refresh_policies"):
        lines.append("## Incremental Refresh Policies")
        lines.append("")
        lines.append("These tables have incremental refresh policies in PBI.")
        lines.append(
            "Consider adding a date filter to the UC Metric View for performance."
        )
        lines.append("")
        for rp in lim["refresh_policies"]:
            lines.append(f"- **{rp['table_name']}**")
        lines.append("")

    # ── Summarization Override Warnings ───────────────────────────────────

    if lim.get("summarization_warnings"):
        lines.append("## Summarization Override Warnings")
        lines.append("")
        lines.append(
            "These columns have SummarizeBy=None in PBI (should not be aggregated)."
        )
        lines.append("Verify they are not included as SUM measures in the metric view.")
        lines.append("")
        lines.append("| Table | Column |")
        lines.append("|-------|--------|")
        for sw in lim["summarization_warnings"]:
            lines.append(f"| {sw['table_name']} | {sw['column_name']} |")
        lines.append("")

    # ── Row-Level Security Warning ────────────────────────────────────────

    if lim.get("rls_tables"):
        lines.append("## Row-Level Security Warning")
        lines.append("")
        lines.append(
            "These tables have RLS in PBI. UC Metric Views do not enforce RLS."
        )
        lines.append("Configure Databricks row filters separately.")
        lines.append("")
        for t in sorted(lim["rls_tables"]):
            lines.append(f"- {t}")
        lines.append("")

    # ── Aggregation Table Warnings ─────────────────────────────────────────

    if lim.get("aggregation_warnings"):
        lines.append("## Aggregation Table Warnings")
        lines.append("")
        lines.append(
            "These tables use Import storage mode and may be aggregation tables."
        )
        lines.append("Verify the source grain matches your metric view expectations.")
        lines.append("")
        for w in lim["aggregation_warnings"]:
            lines.append(f"- **{w['table']}**: {w['warning']}")
        lines.append("")

    # ── Perspectives (Agent 9) ────────────────────────────────────────────

    if lim.get("perspectives"):
        lines.append("## Perspectives (Not Migrated)")
        lines.append("")
        lines.append(
            "PBI perspectives control table/measure visibility per user group."
        )
        lines.append(
            "UC Metric Views do not support perspectives. Consider separate UCMV sets or Databricks permissions."
        )
        lines.append("")
        for p in lim["perspectives"]:
            name = p.get("name", p) if isinstance(p, dict) else str(p)
            lines.append(f"- {name}")
        lines.append("")

    # ── Field Parameters (Agent 9) ────────────────────────────────────────

    if lim.get("field_parameters"):
        lines.append("## Field Parameters (Not Migrated)")
        lines.append("")
        lines.append(
            "PBI field parameters let users dynamically switch displayed measures."
        )
        lines.append(
            "No UC equivalent. Consider separate metric views or Genie space configuration."
        )
        lines.append("")
        for fp in lim["field_parameters"]:
            name = fp.get("name", fp) if isinstance(fp, dict) else str(fp)
            lines.append(f"- {name}")
        lines.append("")
    return lines


def _native_feature_lines(lim: dict) -> list[str]:
    """PBI native features migration status table."""
    lines: list[str] = []
    # ── PBI Native Features — Migration Status (Agent 10) ────────────────
    lines.append("## PBI Native Features — Migration Status")
    lines.append("")
    lines.append("| Feature | Status | Count | Details |")
    lines.append("|---------|--------|-------|---------|")

    # Inactive relationships
    inactive = lim.get("inactive_relationships", [])
    lines.append(
        f"| USERELATIONSHIP | {'Migrated' if inactive else 'N/A'} | {len(inactive)} | Alternate join aliases generated |"
    )

    # M:N
    m2n = lim.get("m2n_relationships", [])
    lines.append(
        f"| M:N Relationships | {'Flagged' if m2n else 'N/A'} | {len(m2n)} | Requires bridge table |"
    )

    # RLS
    rls = lim.get("rls_tables", set())
    lines.append(
        f"| Row-Level Security | {'Flagged' if rls else 'N/A'} | {len(rls)} | Configure Databricks row filters |"
    )

    # Aggregation
    agg = lim.get("aggregation_warnings", [])
    lines.append(
        f"| Aggregation Tables | {'Flagged' if agg else 'N/A'} | {len(agg)} | Verify source grain |"
    )

    # Refresh policies
    rp = lim.get("refresh_policies", [])
    lines.append(
        f"| Incremental Refresh | {'Flagged' if rp else 'N/A'} | {len(rp)} | Add date filter for performance |"
    )

    # Summarization
    sw = lim.get("summarization_warnings", [])
    lines.append(
        f"| Default Summarization | {'Flagged' if sw else 'N/A'} | {len(sw)} | SummarizeBy=None columns |"
    )

    # Calc groups
    cg = lim.get("calculation_groups_expanded", [])
    cg_count = sum(c.get("expanded_count", 0) for c in cg)
    lines.append(
        f"| Calculation Groups | {'Expanded' if cg else 'N/A'} | {cg_count} | Measures auto-generated |"
    )

    # Perspectives
    persp = lim.get("perspectives", [])
    lines.append(
        f"| Perspectives | {'Flagged' if persp else 'N/A'} | {len(persp)} | Not migrated |"
    )

    # Field parameters
    fp_list = lim.get("field_parameters", [])
    lines.append(
        f"| Field Parameters | {'Flagged' if fp_list else 'N/A'} | {len(fp_list)} | Not migrated |"
    )

    # Conditional formatting
    lines.append(
        "| Conditional Formatting | Improved | — | Business logic now detected |"
    )

    lines.append("")
    return lines


def _recommendation_lines() -> list[str]:
    """Closing recommendations."""
    lines: list[str] = []
    # ── Recommendations ────────────────────────────────────────────────────

    lines.append("## Recommendations")
    lines.append("")
    lines.append("1. **Unassigned measures**: Review table allocation manually")
    lines.append(
        "2. **Cross-table measures**: Create pre-joined SQL views "
        "combining required fact tables"
    )
    lines.append(
        "3. **SELECTEDVALUE+SWITCH**: Already decomposed into individual "
        "measures via pipeline config"
    )
    lines.append(
        "4. **FORMAT/Color/ISBLANK**: PBI display artifacts \u2014 "
        "no SQL equivalent needed"
    )
    lines.append("")
    return lines


def _cell(value: object) -> str:
    """Text for one markdown table cell."""
    return (
        str(value if value is not None else "").replace("|", "\\|").replace("\n", " ")
    )


def _counts(by_status: object) -> str:
    if not isinstance(by_status, dict) or not by_status:
        return "-"
    return ", ".join(f"{n} {status}" for status, n in sorted(by_status.items()))


def _page_status_rows(pages: list) -> list[str]:
    rows = [
        "| Page | Visuals | Migrated | By status | Bookmarks / drill-through "
        "| Screenshot comparison |",
        "|------|---------|----------|-----------|---------------------------"
        "|-----------------------|",
    ]
    for page in pages:
        if not isinstance(page, dict):
            continue
        features = [f for f in page.get("features") or [] if isinstance(f, dict)]
        listed = (
            "; ".join(
                f"{f.get('feature')} '{f.get('name')}': {f.get('status')}"
                for f in features
            )
            or "-"
        )
        shot = page.get("screenshot") or {}
        if not isinstance(shot, dict) or not shot:
            compared = "-"
        elif shot.get("status") == "compared":
            compared = f"{shot.get('differences', 0)} difference(s)"
        else:
            compared = f"not compared: {shot.get('reason', '')}"
        rows.append(
            f"| {_cell(page.get('page'))} | {page.get('visuals', 0)} "
            f"| {page.get('migrated_pct', 0)}% | {_cell(_counts(page.get('by_status')))} "
            f"| {_cell(listed)} | {_cell(compared)} |"
        )
    return rows


def dashboard_coverage_lines(dashboard: dict | None) -> list[str]:
    """The dashboard rebuild in the migration report: status per page and per visual,
    bookmarks and drill-through, and the screenshot differences.

    ``dashboard`` is the Databricks Dashboard Creator's output (``visual_coverage``,
    ``page_coverage``, ``visual_outcomes``, ``feature_outcomes``,
    ``screenshot_comparison``). No section at all when it is absent: the metric views
    are generated before any dashboard exists.
    """
    if not dashboard or not dashboard.get("visual_outcomes"):
        return []
    lines = ["## Dashboard Rebuild Coverage", ""]
    summary = dashboard.get("visual_coverage") or {}
    lines.append(
        f"{summary.get('total', 0)} visual(s), {summary.get('migrated_pct', 0)}% "
        f"rebuilt ({_counts(summary.get('by_status'))}). Decorative visuals are counted "
        "but are not part of the share."
    )
    lines.append("")
    pages = dashboard.get("page_coverage") or []
    if pages:
        lines += ["### Per page", "", *_page_status_rows(pages), ""]
    lines += [
        "### Per visual",
        "",
        "| Page | Visual | Power BI type | Status | Widget | Note |",
        "|------|--------|---------------|--------|--------|------|",
    ]
    for o in dashboard.get("visual_outcomes") or []:
        if isinstance(o, dict):
            lines.append(
                f"| {_cell(o.get('page'))} | {_cell(o.get('visual_id'))} "
                f"| {_cell(o.get('visual_type'))} | {_cell(o.get('status'))} "
                f"| {_cell(o.get('widget')) or '-'} | {_cell(o.get('note'))} |"
            )
    lines.append("")
    features = [
        f for f in dashboard.get("feature_outcomes") or [] if isinstance(f, dict)
    ]
    if features:
        lines += [
            "### Bookmarks and drill-through",
            "",
            "| Feature | Name | Page | Status | Dashboard page | Note |",
            "|---------|------|------|--------|----------------|------|",
        ]
        lines += [
            f"| {_cell(f.get('feature'))} | {_cell(f.get('name'))} "
            f"| {_cell(f.get('page'))} | {_cell(f.get('status'))} "
            f"| {_cell(f.get('target')) or '-'} | {_cell(f.get('note'))} |"
            for f in features
        ]
        lines.append("")
    shots = dashboard.get("screenshot_comparison") or {}
    compared = [p for p in shots.get("pages") or [] if isinstance(p, dict)]
    differences = [
        (p.get("page"), d)
        for p in compared
        for d in p.get("differences") or []
        if isinstance(d, dict)
    ]
    if differences:
        lines += [
            "### Screenshot differences",
            "",
            "Found by a vision model on the page images; check each before acting on it.",
            "",
            "| Page | Kind | Visual | Detail |",
            "|------|------|--------|--------|",
        ]
        lines += [
            f"| {_cell(page)} | {_cell(d.get('kind'))} | {_cell(d.get('visual'))} "
            f"| {_cell(d.get('detail'))} |"
            for page, d in differences
        ]
        lines.append("")
    return lines


def emit_migration_report(
    all_specs: dict[str, MetricViewSpec],
    stats: dict[str, dict],
    config: dict | None = None,
    limitations: dict | None = None,
    dashboard: dict | None = None,
    replacing_rows: list[tuple[str, str, ReplacingFilter]] | None = None,
) -> str:
    """Generate a markdown migration report.

    ``replacing_rows``: the measures the emitted YAML caveats for a replacing CALCULATE
    filter (``(view, measure, finding)``), from emission: the section lists those.

    Includes:
    - Executive summary (total measures, translation rate, table count)
    - Per-table breakdown (translated, untranslatable, artifacts, confidence)
    - Join map (which dimensions are joined to which facts)
    - Untranslatable DAX measures with explanations
    - M:N relationships (if any were skipped)
    - Dashboard rebuild coverage per page and per visual, when ``dashboard`` (the
      Dashboard Creator's output) is given
    - Recommendations
    """
    lines: list[str] = []
    lines.append("# UC Metric View Migration Report")
    lines.append("")
    lines.append(f"Generated: {datetime.now():%Y-%m-%d %H:%M}")
    lines.append("")
    lim = limitations or {}

    lines.extend(_executive_summary_lines(stats, all_specs))
    lines.extend(_per_table_lines(stats))
    lines.extend(_skipped_table_lines(stats))
    lines.extend(_join_map_lines(all_specs))
    lines.extend(_inactive_relationship_lines(lim))
    lines.extend(_untranslatable_lines(all_specs))
    lines.extend(_review_draft_lines(all_specs))
    lines.extend(approximations.report_lines(lim))
    lines.extend(["", *_source_gap_sections(lim)])
    lines.extend(_business_usage_lines(all_specs))
    lines.extend(replacing_filter_section(replacing_rows or []))
    lines.extend(_limitation_lines(lim))
    lines.extend(what_if_report.what_if_lines(lim))
    lines.extend(static_rank_report.static_rank_lines(lim))
    lines.extend(_native_feature_lines(lim))
    lines.extend(dashboard_coverage_lines(dashboard))
    lines.extend(_recommendation_lines())

    return "\n".join(lines)
