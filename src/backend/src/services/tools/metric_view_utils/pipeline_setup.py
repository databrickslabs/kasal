"""What ``MetricViewPipeline`` is given, and the state it derives from that before a run.

``PipelineOptions`` names the optional inputs of the pipeline (the model facts the caller
extracted besides the measures, the M tables and the config). The functions here are the
pure parts of the constructor: normalising the measure mapping, the run's initial
limitations, the model's table names and the enrichment joins merged from relationships.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from typing import TypedDict

from .data_classes import TableInfo


class PipelineOptions(TypedDict, total=False):
    """The optional keyword inputs of ``MetricViewPipeline``; each defaults to off/none."""

    inner_dim_joins: bool
    scan_data: dict | None
    unflatten_tables: bool
    relationships_enrichment: dict | None
    llm_config: dict | None
    inactive_relationships: list[dict] | None
    m2n_relationships: list[dict] | None
    refresh_policy_tables: list[dict] | None
    no_summarize_columns: list[dict] | None
    rls_tables: set[str] | None
    mquery_expressions: dict | None
    relationships: list[dict] | None
    source_columns: dict[str, list[str]] | None
    source_column_types: dict[str, dict[str, str]] | None


_OPTION_NAMES = PipelineOptions.__optional_keys__

# Model facts recorded as-is in the run's limitations: (option, limitation key).
_LIMITATION_OPTIONS = (
    ("m2n_relationships", "m2n_relationships"),
    ("refresh_policy_tables", "refresh_policies"),
    ("no_summarize_columns", "summarization_warnings"),
)


def check_options(owner: str, options: Mapping[str, object]) -> None:
    """Refuse a keyword that is not an option, as Python does for a named parameter."""
    for name in options:
        if name not in _OPTION_NAMES:
            raise TypeError(
                f"{owner}.__init__() got an unexpected keyword argument '{name}'"
            )


def normalize_mapping(mapping: Iterable[dict]) -> None:
    """Give every measure entry the names the pipeline reads, in place.

    An older extract names the DAX "expression" and the home "table_name".
    """
    for entry in mapping:
        if not entry.get("dax_expression") and entry.get("expression"):
            entry["dax_expression"] = entry["expression"]
        if not entry.get("proposed_allocation") and entry.get("table_name"):
            entry["proposed_allocation"] = entry["table_name"]
        entry.setdefault("original_name", entry.get("measure_name", ""))


def initial_limitations(
    inactive_rels: list[dict], options: PipelineOptions, config: dict
) -> dict[str, object]:
    """The limitations known before a run: the model facts the views cannot express."""
    limitations: dict[str, object] = {}
    if inactive_rels:
        limitations["inactive_relationships"] = inactive_rels
    for option, key in _LIMITATION_OPTIONS:
        value = options.get(option)
        if value:
            limitations[key] = value
    rls_tables = options.get("rls_tables")
    if rls_tables:
        limitations["rls_tables"] = sorted(rls_tables)
    # Perspectives & field parameters (Agent 9)
    for key in ("perspectives", "field_parameters"):
        value = config.get(key, [])
        if value:
            limitations[key] = value
    return limitations


def model_table_names(
    mquery_tables: Mapping[str, TableInfo],
    config: dict,
    relationships: list[dict] | None,
) -> set[str]:
    """The model's tables: the loaded ones, the configured ones and the ends of every
    relationship."""
    return (
        set(mquery_tables)
        | {str(t) for t in config.get("model_tables") or [] if t}
        | {
            str(end)
            for rel in relationships or []
            for end in (rel.get("from_table"), rel.get("to_table"))
            if end
        }
    )


def _base_table_name(source: str) -> str:
    """Normalise any source string to the leaf physical table name.

    Handles both simple dotted refs and inline SQL with FROM clauses,
    plus flattened '__'-separated names. Used for same-table dedup.
    """
    from_hits = re.findall(r"\bFROM\s+([\w.`]+)", source, re.IGNORECASE)
    tbl = from_hits[-1].strip("`") if from_hits else source.strip()
    tbl = tbl.rsplit(".", 1)[-1]  # last dot-segment
    tbl = tbl.rsplit("__", 1)[-1]  # last dunder-segment
    return tbl.lower()


def _add_auto_joins(existing: list[dict], auto_joins: Iterable[dict]) -> None:
    """Append each auto join whose alias and base table no existing join covers."""
    existing_aliases = {j["name"] for j in existing}
    existing_base_tables = {
        _base_table_name(j["source"]) for j in existing if j.get("source")
    }
    for j in auto_joins:
        if j["name"] in existing_aliases:
            continue
        if _base_table_name(j.get("source", "")) in existing_base_tables:
            continue
        existing.append(j)
        existing_aliases.add(j["name"])
        existing_base_tables.add(_base_table_name(j.get("source", "")))


def merge_enrichment_joins(
    configured: Mapping[str, list[dict]], relationships_enrichment: dict | None
) -> dict:
    """The configured enrichment joins plus the auto ones from the PBI relationships.

    Hardcoded joins take precedence -- auto entries are only added when no existing
    hardcoded entry covers the same alias (or the same base table). Deduplication
    against DAX-detected joins happens later in _process_table().
    """
    joins = dict(configured)
    for tbl_key, auto_joins in (relationships_enrichment or {}).items():
        _add_auto_joins(joins.setdefault(tbl_key, []), auto_joins)
    return joins
