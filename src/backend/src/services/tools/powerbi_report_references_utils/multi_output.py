"""Markdown, JSON and matrix output for the reports that use a dataset."""

import json
from collections.abc import Mapping, Sequence
from typing import Dict, List, Literal, Optional, Set

from src.services.powerbi.visual_references import visual_output

from .json_fields import as_text, text_list
from .records import FailedReport, PageRecord, ReportResult

FieldKey = Literal["measure_pages", "table_pages"]

# How many names a table cell lists before it is cut short.
_CELL_NAMES = 3


def _reports_by_field(
    results: Sequence[ReportResult], key: FieldKey
) -> Dict[str, List[str]]:
    """``{measure or table: [report name, ...]}``, one name per report that uses it."""
    by_field: Dict[str, List[str]] = {}
    for r in results:
        for field in r["cross_ref"].get(key, {}):
            by_field.setdefault(field, []).append(r["report_name"])
    return by_field


def _visuals_on(
    visual_references: Sequence[Mapping[str, object]], page: PageRecord
) -> List[Mapping[str, object]]:
    return [v for v in visual_references if v.get("page_id") == page["id"]]


def _first_names(names: Sequence[str], more: str) -> str:
    """The first few names, and ``more`` when the list goes on."""
    text = ", ".join(names[:_CELL_NAMES])
    return text + more if len(names) > _CELL_NAMES else text


def _md_header(
    workspace_id: str,
    dataset_id: Optional[str],
    results: Sequence[ReportResult],
    failed_reports: Sequence[FailedReport],
) -> List[str]:
    """Title, the totals across reports, the reports table and the failed reports."""
    output = ["# Power BI Report References Extraction Results\n"]
    output.append(f"**Workspace ID**: `{workspace_id}`")
    if dataset_id:
        output.append(f"**Dataset ID**: `{dataset_id}`")
    output.append(f"**Reports Analyzed**: {len(results)}")
    if failed_reports:
        output.append(f"**Failed Reports**: {len(failed_reports)}")
    output.append("")

    all_measures: Set[str] = set()
    all_tables: Set[str] = set()
    for r in results:
        for ref in r["visual_references"]:
            all_measures.update(text_list(ref.get("measures")))
            all_tables.update(text_list(ref.get("tables")))
    output.append(f"**Total Pages**: {sum(len(r['pages']) for r in results)}")
    output.append(
        f"**Total Visuals**: {sum(len(r['visual_references']) for r in results)}"
    )
    output.append(f"**Unique Measures**: {len(all_measures)}")
    output.append(f"**Unique Tables**: {len(all_tables)}\n")

    output.append("---\n")
    output.append("## Reports Overview\n")
    output.append("| Report Name | Pages | Visuals | Measures | Tables | Link |")
    output.append("|-------------|-------|---------|----------|--------|------|")
    for r in results:
        nmeasures = len(r["cross_ref"].get("measure_pages", {}))
        ntables = len(r["cross_ref"].get("table_pages", {}))
        output.append(
            f"| {r['report_name']} | {len(r['pages'])} | {len(r['visual_references'])}"
            f" | {nmeasures} | {ntables} | [Open]({r['report_url']}) |"
        )
    output.append("")

    if failed_reports:
        output.append("### Failed Reports\n")
        output.extend(
            f"- **{fr['name']}** (`{fr['id']}`): {fr['error']}" for fr in failed_reports
        )
        output.append("")
    return output


def _md_visual_table(page_visuals: Sequence[Mapping[str, object]]) -> List[str]:
    output = ["**Visuals**:\n"]
    output.append("| Visual | Type | Measures | Tables |")
    output.append("|--------|------|----------|--------|")
    for vis in page_visuals:
        measures_str = _first_names(text_list(vis.get("measures")), "...")
        tables_str = _first_names(text_list(vis.get("tables")), "...")
        label = as_text(vis.get("visual_name")) or as_text(vis.get("visual_id"))[:8]
        output.append(
            f"| {label} | {vis.get('visual_type', 'unknown')} | {measures_str} | {tables_str} |"
        )
    output.append("")
    return output


def _md_by_page(r: ReportResult, include_visual_details: bool) -> List[str]:
    """Each page with the measures and tables its visuals read."""
    output = ["### References by Page\n"]
    for page in r["pages"]:
        output.append(
            f"#### [{page['displayName']}]({page.get('url', r['report_url'])})\n"
        )
        page_visuals = _visuals_on(r["visual_references"], page)
        if not page_visuals:
            output.append("*No visuals with data bindings on this page*\n")
            continue

        page_measures: Set[str] = set()
        page_tables: Set[str] = set()
        for vis in page_visuals:
            page_measures.update(text_list(vis.get("measures")))
            page_tables.update(text_list(vis.get("tables")))
        if page_measures:
            output.append("**Measures**:")
            output.extend(f"- `{m}`" for m in sorted(page_measures))
            output.append("")
        if page_tables:
            output.append("**Tables**:")
            output.extend(f"- `{t}`" for t in sorted(page_tables))
            output.append("")
        if include_visual_details:
            output.extend(_md_visual_table(page_visuals))
    return output


def _md_by_field(r: ReportResult, key: FieldKey, title: str, verb: str) -> List[str]:
    """Each measure (or table) with the pages that use it, linked."""
    output = [f"### References by {title}\n"]
    field_pages = r["cross_ref"].get(key, {})
    for field in sorted(field_pages):
        pages_list = field_pages[field]
        output.append(f"#### `{field}`\n")
        output.append(f"**{verb} {len(pages_list)} page(s)**:")
        for pname in pages_list:
            page = next((p for p in r["pages"] if p["displayName"] == pname), None)
            if page:
                output.append(f"- [{pname}]({page.get('url', r['report_url'])})")
            else:
                output.append(f"- {pname}")
        output.append("")
    return output


def _md_report(
    r: ReportResult, include_visual_details: bool, group_by: str
) -> List[str]:
    """One report: its pages with links, then its references grouped as asked."""
    rname = r["report_name"]
    rurl = r["report_url"]
    output = ["---\n", f"## Report: {rname}\n", f"**Report URL**: [{rname}]({rurl})\n"]

    output.append("### Pages\n")
    output.append("| # | Page Name | Visuals | Link |")
    output.append("|---|-----------|---------|------|")
    for idx, page in enumerate(r["pages"], 1):
        page_visuals = _visuals_on(r["visual_references"], page)
        output.append(
            f"| {idx} | {page['displayName']} | {len(page_visuals)} | [Open]({page.get('url', rurl)}) |"
        )
    output.append("")

    if group_by == "page":
        output.extend(_md_by_page(r, include_visual_details))
    elif group_by == "measure":
        output.extend(_md_by_field(r, "measure_pages", "Measure", "Used in"))
    elif group_by == "table":
        output.extend(_md_by_field(r, "table_pages", "Table", "Referenced in"))
    return output


def _md_usage_table(
    title: str, column: str, by_field: Mapping[str, Sequence[str]]
) -> List[str]:
    """Fields by how many reports use them, most used first."""
    output = [f"### {title} by Report Usage\n"]
    output.append(f"| {column} | # Reports | Reports |")
    output.append(f"|{'-' * (len(column) + 2)}|-----------|---------|")
    for field in sorted(by_field, key=lambda f: -len(by_field[f])):
        reports = by_field[field]
        reports_str = _first_names(reports, f" (+{len(reports) - _CELL_NAMES} more)")
        output.append(f"| `{field}` | {len(reports)} | {reports_str} |")
    output.append("")
    return output


def _unique_reports(
    results: Sequence[ReportResult], key: FieldKey
) -> Dict[str, List[str]]:
    """As ``_reports_by_field``, a report name listed once however many reports carry it."""
    return {
        field: list(dict.fromkeys(names))
        for field, names in _reports_by_field(results, key).items()
    }


def _md_global_summary(results: Sequence[ReportResult]) -> List[str]:
    """Measures and tables by the reports that use them, across all reports."""
    output = ["---\n", "## Global Cross-Reference Summary\n"]
    output.append("*Aggregated across all reports*\n")
    measure_reports = _unique_reports(results, "measure_pages")
    table_reports = _unique_reports(results, "table_pages")
    output.extend(_md_usage_table("Measures", "Measure", measure_reports))
    output.extend(_md_usage_table("Tables", "Table", table_reports))
    return output


def format_markdown_output_multi(
    workspace_id: str,
    dataset_id: Optional[str],
    all_report_results: Sequence[ReportResult],
    failed_reports: Sequence[FailedReport],
    include_visual_details: bool,
    group_by: str,
) -> str:
    """Format multi-report output as markdown with page URLs."""
    output = _md_header(workspace_id, dataset_id, all_report_results, failed_reports)
    for r in all_report_results:
        output.extend(_md_report(r, include_visual_details, group_by))
    output.extend(_md_global_summary(all_report_results))
    return "\n".join(output)


def _json_report(r: ReportResult) -> Dict[str, object]:
    """One report with its pages (URLs and visuals per page) and its cross-reference."""
    visual_references = r.get("visual_references", [])
    clean_pages = [
        {
            "id": p["id"],
            "name": p["name"],
            "displayName": p["displayName"],
            "ordinal": p.get("ordinal", 0),
            "url": p.get("url", ""),
            "visuals": [visual_output(v) for v in _visuals_on(visual_references, p)],
        }
        for p in r["pages"]
    ]
    report_entry: Dict[str, object] = {
        "report_id": r["report_id"],
        "report_name": r["report_name"],
        "report_url": r["report_url"],
        "pages": clean_pages,
        "visual_references": visual_references,  # Keep flat list for compatibility
        "cross_reference": r["cross_ref"],
    }
    # Include debug info if present (helps diagnose empty results)
    if r.get("debug_info"):
        report_entry["debug_info"] = r["debug_info"]
    return report_entry


def format_json_output_multi(
    workspace_id: str,
    dataset_id: Optional[str],
    all_report_results: Sequence[ReportResult],
    failed_reports: Sequence[FailedReport],
) -> str:
    """Format multi-report output as JSON with page URLs and visuals per page."""
    global_measures = _reports_by_field(all_report_results, "measure_pages")
    global_tables = _reports_by_field(all_report_results, "table_pages")
    result = {
        "workspace_id": workspace_id,
        "dataset_id": dataset_id,
        "reports": [_json_report(r) for r in all_report_results],
        "failed_reports": failed_reports,
        "global_cross_reference": {
            "measure_reports": global_measures,
            "table_reports": global_tables,
        },
        "summary": {
            "reports_analyzed": len(all_report_results),
            "reports_failed": len(failed_reports),
            "total_pages": sum(len(r["pages"]) for r in all_report_results),
            "total_visuals": sum(
                len(r["visual_references"]) for r in all_report_results
            ),
            "unique_measures": len(global_measures),
            "unique_tables": len(global_tables),
        },
    }
    return json.dumps(result, indent=2)


def _matrix_rows(
    by_field: Mapping[str, Sequence[str]], names: Sequence[str]
) -> List[str]:
    """One row per field, a tick under each name (report or page) that uses it."""
    rows = []
    for field in sorted(by_field):
        ticks = ["✓" if name in by_field[field] else "" for name in names]
        rows.append("| " + " | ".join([f"`{field}`", *ticks]) + " |")
    return rows


def format_matrix_output_multi(
    workspace_id: str,
    dataset_id: Optional[str],
    all_report_results: Sequence[ReportResult],
) -> str:
    """Format multi-report output as a usage matrix."""
    output = ["# Power BI Report References Matrix\n"]
    output.append(f"**Workspace**: `{workspace_id}`")
    if dataset_id:
        output.append(f"**Dataset**: `{dataset_id}`")
    output.append(f"**Reports**: {len(all_report_results)}\n")

    report_names = [r["report_name"] for r in all_report_results]
    measure_reports = _reports_by_field(all_report_results, "measure_pages")
    table_reports = _reports_by_field(all_report_results, "table_pages")

    output.append("## Measure Usage Matrix (Measures × Reports)\n")
    output.append("| Measure | " + " | ".join(report_names) + " |")
    output.append("|---------|" + "|".join(["---"] * len(report_names)) + "|")
    output.extend(_matrix_rows(measure_reports, report_names))
    output.append("")

    output.append("## Table Usage Matrix (Tables × Reports)\n")
    output.append("| Table | " + " | ".join(report_names) + " |")
    output.append("|-------|" + "|".join(["---"] * len(report_names)) + "|")
    output.extend(_matrix_rows(table_reports, report_names))
    output.append("")

    # Per-report page matrices
    for r in all_report_results:
        output.append("---\n")
        output.append(f"## Report: [{r['report_name']}]({r['report_url']})\n")
        page_names = [p["displayName"] for p in r["pages"]]
        output.append("### Measure × Page Matrix\n")
        output.append("| Measure | " + " | ".join(page_names) + " |")
        output.append("|---------|" + "|".join(["---"] * len(page_names)) + "|")
        output.extend(_matrix_rows(r["cross_ref"].get("measure_pages", {}), page_names))
        output.append("")

    return "\n".join(output)
