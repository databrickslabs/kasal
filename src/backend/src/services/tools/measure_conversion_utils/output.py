"""The Markdown the measure conversion tool returns: a header, then the measures."""

from dataclasses import dataclass
from typing import Dict, Final, Iterable, Mapping, Optional, Sequence

#: Display names of the source connectors.
_SOURCE_NAMES: Final[Dict[str, str]] = {
    "powerbi": "Power BI",
    "yaml": "YAML",
    "tableau": "Tableau",
    "excel": "Excel",
}

#: Display names of the target formats.
_FORMAT_NAMES: Final[Dict[str, str]] = {
    "dax": "DAX",
    "sql": "SQL",
    "uc_metrics": "UC Metrics",
    "yaml": "YAML",
}


@dataclass(frozen=True)
class ConversionSummary:
    """What was converted: from where, to what, and how much of it.

    ``gaps`` are measures that got no SQL (``name`` and ``reason``). They are
    listed in the header, so a partial conversion never reads as a complete one.
    """

    inbound_connector: str
    outbound_format: str
    measure_count: int
    source_id: str
    gaps: Optional[Sequence[Mapping[str, str]]] = None


def conversion_header(summary: ConversionSummary) -> str:
    """The title line and the conversion's coverage."""
    source_name = _SOURCE_NAMES.get(
        summary.inbound_connector, summary.inbound_connector
    )
    format_name = _FORMAT_NAMES.get(summary.outbound_format, summary.outbound_format)
    header = f"# {source_name} Measures → {format_name}\n\n"
    gaps = summary.gaps
    if not gaps:
        return (
            header + f"Converted {summary.measure_count} measures from "
            f"{source_name} source '{summary.source_id}'\n\n"
        )
    header += (
        f"**Partial conversion:** {summary.measure_count - len(gaps)} of "
        f"{summary.measure_count} measures from {source_name} source "
        f"'{summary.source_id}' were translated. {len(gaps)} gap(s) have no SQL "
        "and need a manual translation:\n"
    )
    header += "".join(f"- {g['name']}: {g['reason']}\n" for g in gaps)
    return header + "\n"


def format_dax_measures(measures: Iterable[Mapping[str, object]]) -> str:
    """Each DAX measure as a heading, its formula and its description."""
    formatted = ""
    for measure in measures:
        formatted += f"## {measure['name']}\n\n"
        formatted += f"```dax\n{measure['name']} = \n{measure['expression']}\n```\n\n"
        if measure.get("description"):
            formatted += f"*{measure['description']}*\n\n"
    return formatted


def untranslated_sql(gap_reason: object) -> str:
    """The SQL comment that stands in for a measure with no translation."""
    return (
        f"-- GAP: not translated ({gap_reason or 'no SQL produced'}). No SQL emitted."
    )
