"""A measure whose SQL is a placeholder is a gap, on every view (``placeholder_sql``)."""

from __future__ import annotations

import yaml

from src.services.tools.metric_view_utils.data_classes import (
    MetricViewSpec,
    TranslationResult,
)
from src.services.tools.metric_view_utils.dax_translator import DaxTranslator
from src.services.tools.metric_view_utils.emitted_measures import report_unemitted
from src.services.tools.metric_view_utils.placeholder_sql import (
    is_placeholder,
    placeholder_reason,
    usable_resolutions,
)
from src.services.tools.metric_view_utils.yaml_emitter import emit_yaml


def test_the_notes_config_generation_writes_are_placeholders() -> None:
    assert is_placeholder("TODO: fill SQL expression")
    assert is_placeholder("SUM(source.x) - (TODO: fill SQL expression)")
    assert is_placeholder("TODO: complex measure 'X' — DAX: SUM(T[x])")
    assert is_placeholder("1 /* UNRESOLVED: [Margin] */")
    assert "a note config generation left" in placeholder_reason(
        "CASE p WHEN 1 THEN TODO: x END"
    )


def test_real_sql_and_a_todo_value_are_not() -> None:
    assert not is_placeholder("SUM(source.amount)")
    assert not is_placeholder("COUNT_IF(source.status = 'TODO')")
    assert not is_placeholder(None)
    assert not is_placeholder("SUM(source.todo_count)")


def test_a_resolution_that_is_a_note_is_no_resolution() -> None:
    resolutions = {
        "Margin": {"base_expr": "TODO: fill SQL expression", "base_filters": []},
        "Sales": {"base_expr": "SUM(source.amount)", "base_filters": []},
    }
    assert set(usable_resolutions(resolutions)) == {"Sales"}
    assert usable_resolutions(None) == {}
    translator = DaxTranslator({"measure_resolutions": resolutions})
    assert set(translator._measure_resolutions) == {"Sales"}


def _measure(name: str, sql: str) -> TranslationResult:
    return TranslationResult(
        measure_name=name,
        original_name=name.title(),
        sql_expr=sql,
        is_translatable=True,
        skip_reason="",
        dax_expression=f"[{name}]",
        confidence="high",
        category="single_table",
    )


def _spec() -> MetricViewSpec:
    return MetricViewSpec(
        fact_table_key="Sales",
        source_table="main.mf.sales",
        view_name="mv_sales",
        comment="",
        joins=[],
        dimensions=[{"name": "region", "expr": "source.region"}],
        measures=[
            _measure("amount", "SUM(source.amount)"),
            _measure("margin", "SUM(source.amount) - TODO: fill SQL expression"),
            _measure("margin_share", "MEASURE(margin) / NULLIF(MEASURE(amount), 0)"),
        ],
        untranslatable=[],
        fact_columns=["amount", "region"],
    )


def test_the_writer_leaves_a_placeholder_and_what_reads_it_out_of_any_view() -> None:
    text = emit_yaml(_spec())
    assert "TODO" not in text
    names = {m["name"] for m in yaml.safe_load(text)["measures"]}
    assert names == {"amount"}


def test_each_measure_left_out_gets_its_reason() -> None:
    spec = _spec()
    moved = report_unemitted({"Sales": spec}, lambda _key, s: emit_yaml(s))
    assert sorted(moved["Sales"]) == ["margin", "margin_share"]
    reasons = {m.measure_name: m.skip_reason for m in spec.untranslatable}
    assert reasons["margin"].startswith("its SQL is a placeholder (a note")
    assert reasons["margin_share"] == "depends on [Margin], which is not translated"
