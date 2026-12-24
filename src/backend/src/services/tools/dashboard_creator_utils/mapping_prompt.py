"""The model prompt of the PBI Visual-UCMV Mapper (tool 94): the visuals not matched by name.

The views are listed with every measure and dimension; the caller sends the visuals in
batches. The model is told to map a measure only to the same measure under another name
(``visual_matching.check_answer`` checks what comes back).
"""

from __future__ import annotations

from typing import Optional

#: The instructions and answer shape, after the views and visuals. Rule 4 shows the
#: model the query shape to write; nothing here runs it (``visual_matching.check_answer``
#: checks the answer).
_TASK = """## Task:
For each PBI visual, find the best matching UC Metric View and generate a SQL query.

Rules:
1. These visuals' measures were NOT found by name in any view. Map a measure only when
   a view holds the SAME measure under another name (e.g. "Revenue" → "total_revenue").
   Never substitute a different measure: if none is the same, set ucmv_view to null.
2. Pick the UCMV metric view whose measures are the visual's PBI measures
3. For dimensions: only the UCMV dimensions that are the visual's pbi_columns
   (axis / legend / rows); a card/kpiVisual has none
4. Generate SQL: SELECT [dims,] MEASURE(m1), MEASURE(m2) FROM view GROUP BY [dims]
5. For each visual generate a descriptive chart_title
6. If no good match exists, set ucmv_view to null and sql to null

Output a JSON array ONLY, no markdown, no extra text:
[
  {
    "visual_id": "<from input>",
    "page_name": "<from input>",
    "visual_type": "<from input>",
    "chart_title": "<descriptive title>",
    "ucmv_view": "<catalog.schema.view_name or null>",
    "dimensions": ["dim1", "dim2"],
    "measures": ["measure_name1", "measure_name2"],
    "sql": "<SELECT ... FROM ... GROUP BY ... or null>"
  }
]
"""


def mapping_prompt(
    visuals: list,
    ucmv_summaries: list,
    measures_data: Optional[dict],
    dashboard_title: str,
) -> str:
    """Build the LLM mapping prompt."""
    # Every view with every name: the model is asked only about visuals whose measures
    # were not found by name, so a cut list would hide the answer.
    ucmv_text = ""
    for s in ucmv_summaries:
        ucmv_text += f"\n### Metric View: {s['view_name']}\n"
        if s["comment"]:
            ucmv_text += f"Description: {s['comment']}\n"
        if s["dimensions"]:
            ucmv_text += f"Dimensions: {', '.join(s['dimensions'])}\n"
        if s["measures"]:
            ucmv_text += f"Measures: {', '.join(s['measures'])}\n"

    # Format PBI visuals (the caller sends them in batches)
    visual_text = ""
    for v in visuals:
        visual_text += (
            f"\n- visual_id: {v['visual_id']}, page: {v['page_name']}, "
            f"type: {v['visual_type']}, "
            f"pbi_measures: {v['measures']}, "
            f"pbi_columns: {v.get('columns', [])}, "
            f"pbi_tables: {v['tables']}\n"
        )

    # Optional DAX → SQL translations for measure name hints
    measure_hints = ""
    listed = (
        measures_data.get("measures", []) if isinstance(measures_data, dict) else []
    )
    for m in listed[:30] if isinstance(listed, list) else []:
        if not isinstance(m, dict):
            continue
        pbi_name = m.get("measure_name") or m.get("name", "")
        proposed_table = m.get("proposed_allocation") or m.get("fact_table", "")
        if pbi_name:
            measure_hints += f"  - PBI '{pbi_name}' → table '{proposed_table}'\n"

    hint_section = ""
    if measure_hints:
        hint_section = (
            f"\n## PBI Measure Allocations (hints for matching):\n{measure_hints}"
        )

    return (
        "I need to map Power BI report visuals to Databricks UC Metric View metric views.\n"
        "\n"
        f"## Deployed UC Metric Views:\n{ucmv_text}\n{hint_section}\n"
        f"## Power BI Visuals to Map:\n{visual_text}\n\n"
        f"{_TASK}\n"
        f'Dashboard title: "{dashboard_title}"\n'
        f"Map ALL {len(visuals)} visuals. Return the complete JSON array.\n"
    )
