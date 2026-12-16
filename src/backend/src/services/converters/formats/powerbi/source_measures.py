"""Power BI measures as the source defines them, for the conversion pipeline.

``PowerBIConnector`` stores the measure's own name, DAX expression and home
table on each KPI (``kpi._advanced_parsing``), next to the parser's lossy base
formula. Outputs read them from here.
"""

from __future__ import annotations

import re
from typing import Dict, List, Optional

from ...base.models import KPI, KPIDefinition


def _source(kpi: KPI) -> Dict[str, object]:
    advanced = getattr(kpi, "_advanced_parsing", None)
    return advanced if isinstance(advanced, dict) else {}


def display_name(kpi: KPI) -> str:
    """The measure's name as Power BI shows it (punctuation and case kept)."""
    name = _source(kpi).get("measure_name")
    if isinstance(name, str) and name:
        return name
    return kpi.technical_name or kpi.description or "unnamed measure"


def uc_identifier(name: str) -> str:
    """A metric view measure name for ``name``: letters, digits and ``_`` only."""
    return re.sub(r"\W+", "_", name).strip("_").lower() or "measure"


def _uc_source(table: str, catalog: str, schema: str) -> str:
    return table if "." in table else f"{catalog}.{schema}.{table}"


def powerbi_uc_metrics_yaml(
    definition: KPIDefinition, catalog: str, schema: str, name: str
) -> str:
    """UC Metrics YAML, one metric view document per source table.

    A metric view aggregates one source, so measures over different fact tables
    cannot share one: each source table gets its own document (``---``
    separated), in the order the tables first appear. A gap gets a ``# GAP``
    comment instead of an ``expr`` (an ``expr`` holding nothing would deploy as
    a wrong-but-valid-looking metric).
    """
    by_source: Dict[Optional[str], List[KPI]] = {}
    for kpi in definition.kpis:
        if _source(kpi):
            by_source.setdefault(kpi.source_table or None, []).append(kpi)
    docs = []
    for table, kpis in by_source.items() or [(None, [])]:
        lines = ["version: '0.1'", ""]
        lines.append(f"# --- UC Metrics for PowerBI measures from {name} ---")
        lines.append("")
        if table:
            lines += [f"source: {_uc_source(table, catalog, schema)}", ""]
        lines.append("measures:")
        for kpi in kpis:
            advanced = _source(kpi)
            sql = advanced.get("transpiled_sql") or None
            shown = display_name(kpi)
            if not (advanced.get("is_transpilable") and sql):
                reason = advanced.get("transpilability_reason") or "no SQL"
                lines.append(
                    f"  # GAP: {shown} was not translated ({reason}); no measure emitted"
                )
                lines.append("")
                continue
            lines.append(f"  - name: {uc_identifier(shown)}")
            lines.append(f"    expr: {sql}")
            lines.append(f"    # {kpi.description or shown}")
            lines.append("")
        docs.append("\n".join(lines))
    return "\n---\n".join(docs)


def powerbi_dax_measures(definition: KPIDefinition) -> List[Dict[str, Optional[str]]]:
    """``[{name, expression, description, table}]``: each measure's own DAX.

    The description is kept only when it says more than the name (Power BI's
    INFO.MEASURES returns the name as the description when there is none).
    """
    measures: List[Dict[str, Optional[str]]] = []
    for kpi in definition.kpis:
        source = _source(kpi)
        expression = source.get("dax_expression")
        name = display_name(kpi)
        home = source.get("home_table")
        measures.append(
            {
                "name": name,
                "expression": (
                    expression if isinstance(expression, str) else kpi.formula
                ),
                "description": (
                    kpi.description
                    if kpi.description and kpi.description != name
                    else None
                ),
                "table": home if isinstance(home, str) else kpi.source_table,
            }
        )
    return measures
