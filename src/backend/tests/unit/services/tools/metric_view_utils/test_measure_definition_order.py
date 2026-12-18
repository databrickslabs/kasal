"""A measure that reads another with ``MEASURE(x)`` is written after ``x``.

Unity Catalog resolves ``MEASURE(x)`` only against the measures defined before it. The YAML writer
emits its sections in a fixed order (base, DAX-translated, SWITCH-decomposed, aggregated
columns), so a DAX measure that reads a SWITCH-decomposed one came first and the deploy failed:
``multi_fact_ft_planning_ft_qse`` (``sl_mega_wrapper_bp`` reads ``MEASURE(sl_kbi_wrapper_bp)``)
with UNRESOLVED_COLUMN. The measures are now written in dependency order; with no forward
reference the order, and the YAML, is unchanged.
"""

import yaml

from src.services.tools.metric_view_utils.data_classes import (
    MetricViewSpec,
    TranslationResult,
)
from src.services.tools.metric_view_utils.measure_order import dependency_runs
from src.services.tools.metric_view_utils.yaml_emitter import emit_yaml


def _measure(name, sql, category="single_table"):
    return TranslationResult(
        measure_name=name,
        original_name=name,
        sql_expr=sql,
        is_translatable=True,
        skip_reason="",
        dax_expression="DAX",
        confidence="high",
        category=category,
    )


def _spec(measures):
    return MetricViewSpec(
        fact_table_key="Fact",
        source_table="c.s.fact",
        view_name="fact",
        comment="",
        joins=[],
        dimensions=[{"name": "country", "expr": "source.country"}],
        measures=measures,
        untranslatable=[],
    )


def _names(yaml_text):
    return [m["name"] for m in yaml.safe_load(yaml_text)["measures"]]


def test_a_dax_measure_reading_a_switch_measure_comes_after_it():
    spec = _spec(
        [
            _measure("sales", "SUM(source.amount)", "base"),
            _measure("mega_wrapper", "MEASURE(kbi_wrapper) * 2"),
            _measure("kbi_wrapper", "SUM(source.amount)", "switch_decomposition"),
        ]
    )
    assert _names(emit_yaml(spec)) == ["sales", "kbi_wrapper", "mega_wrapper"]


def test_without_a_forward_reference_the_yaml_is_unchanged():
    measures = [
        _measure("sales", "SUM(source.amount)", "base"),
        _measure("ratio", "MEASURE(sales) / 2"),
        _measure("kbi_wrapper", "SUM(source.amount)", "switch_decomposition"),
    ]
    assert _names(emit_yaml(_spec(measures))) == ["sales", "ratio", "kbi_wrapper"]
    text = emit_yaml(_spec(list(measures)))
    assert text.count("DAX-Translated Measures (1)") == 1
    assert text.count("SWITCH-Decomposed Measures (1)") == 1


def test_a_forward_reference_inside_one_section_is_ordered_too():
    spec = _spec(
        [
            _measure("sales", "SUM(source.amount)", "base"),
            _measure("a", "MEASURE(b) + 1"),
            _measure("b", "MAX(source.amount)"),
        ]
    )
    assert _names(emit_yaml(spec)) == ["sales", "b", "a"]


def test_a_cycle_keeps_its_given_order_after_what_can_be_ordered():
    a = _measure("a", "MEASURE(b)")
    b = _measure("b", "MEASURE(a)")
    c = _measure("c", "SUM(source.amount)")
    runs = dependency_runs([("dax", [a, b]), ("switch", [c])])
    assert [(kind, [m.measure_name for m in ms]) for kind, ms in runs] == [
        ("switch", ["c"]),
        ("dax", ["a", "b"]),
    ]


def test_without_references_the_buckets_come_back_as_they_are():
    a, b = _measure("a", "SUM(source.amount)"), _measure("b", "MAX(source.amount)")
    c = _measure("c", "MIN(source.amount)")
    runs = dependency_runs([("dax", [a, b]), ("switch", []), ("implicit", [c])])
    assert runs == [("dax", [a, b]), ("implicit", [c])]


def test_runs_split_when_a_later_kind_must_come_first():
    a = _measure("a", "MEASURE(`c`) + MEASURE(b)")
    b = _measure("b", "MAX(source.amount)")
    c = _measure("c", "SUM(source.amount)")
    runs = dependency_runs([("dax", [a, b]), ("switch", [c])])
    assert [(kind, [m.measure_name for m in ms]) for kind, ms in runs] == [
        ("dax", ["b"]),
        ("switch", ["c"]),
        ("dax", ["a"]),
    ]
