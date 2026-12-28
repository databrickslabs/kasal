"""Builders and stand-in callbacks shared by the process_table suites."""

from unittest.mock import MagicMock

from src.services.tools.metric_view_utils.data_classes import (
    TableInfo,
    TranslationResult,
)
from src.services.tools.metric_view_utils.dax_translator import DaxTranslator
from src.services.tools.metric_view_utils.table_processor import TableProcessorContext


def make_table_info(**fields) -> TableInfo:
    """A fact TableInfo; keyword arguments override its fields."""
    values = {
        "table_name": "fact_test",
        "source_table": "cat.sch.fact_test",
        "is_fact": True,
        "aggregate_columns": [{"name": "amount", "source_col": "amount"}],
        "group_by_columns": ["region", "product_key"],
        "calculated_columns": [],
        "full_sql": "",
        "raw_transpiled_sql": "",
        "static_filters": [],
        "dim_source_tables": {},
    }
    values.update(fields)
    return TableInfo(**values)


def join_detector_finding_nothing():
    detector = MagicMock()
    detector.detect.return_value = []
    detector.detect_fact_joins.return_value = []
    detector.get_dim_dimensions.return_value = []
    return detector


def make_context(**fields) -> TableProcessorContext:
    """A TableProcessorContext over empty inputs; keyword arguments override them."""
    values = {
        "config": {},
        "mquery_tables": {},
        "translator": DaxTranslator(),
        "join_detector": join_detector_finding_nothing(),
        "scan_data": {},
        "enrichment_joins": {},
        "inactive_rels": [],
        "unflatten_tables": False,
        "llm_config": {},
        "calc_groups": [],
        "inner_dim_joins": False,
        "dimension_exclusions": {},
        "cross_table_measures": [],
        "filter_warnings": [],
        "limitations": {},
    }
    values.update(fields)
    return TableProcessorContext(**values)


def build_switch_measure_fn(defn, filter_sets=None):
    return TranslationResult(
        measure_name=defn["name"],
        original_name=defn.get("original_name", defn["name"]),
        sql_expr=defn.get("raw_expr", ""),
        is_translatable=True,
        skip_reason="",
        dax_expression="",
        confidence="high",
        category="switch_decomposition",
    )


def resolve_var_chain_fn(expr):
    return expr


def extract_divide_args_fn(expr):
    import re

    m = re.search(r"DIVIDE\s*\(", expr, re.IGNORECASE)
    if not m:
        return None
    start = m.end()
    depth = 1
    pos = start
    comma_pos = None
    while pos < len(expr) and depth > 0:
        if expr[pos] == "(":
            depth += 1
        elif expr[pos] == ")":
            depth -= 1
            if depth == 0:
                break
        elif expr[pos] == "," and depth == 1 and comma_pos is None:
            comma_pos = pos
        pos += 1
    if comma_pos is None:
        return None
    return (
        m.start(),
        pos + 1,
        expr[start:comma_pos].strip(),
        expr[comma_pos + 1 : pos].strip(),
    )


def clean_unresolved_vars_fn(sql):
    return sql


def validate_filter_consistency_fn(measures):
    return []


PROCESS_TABLE_CALLBACKS = {
    "build_switch_measure_fn": build_switch_measure_fn,
    "resolve_var_chain_fn": resolve_var_chain_fn,
    "extract_divide_args_fn": extract_divide_args_fn,
    "clean_unresolved_vars_fn": clean_unresolved_vars_fn,
    "validate_filter_consistency_fn": validate_filter_consistency_fn,
}
