"""Bare names in a translated single-fact measure must be names the view has.

A translation that leaves a DAX variable behind writes it as a bare name (``A / NULLIF(C, 0)``);
the warehouse refuses the view with UNRESOLVED_COLUMN. The guard moves such a measure to the
untranslated list with the names, and keeps every measure that reads only the view's own names.
"""

from src.services.tools.metric_view_utils.data_classes import (
    MetricViewSpec,
    TranslationResult,
)
from src.services.tools.metric_view_utils.sql_identifiers import (
    refuse_unresolved_names,
    unknown_identifiers,
)


def _measure(
    name: str, sql: str | None, category: str = "single_table"
) -> TranslationResult:
    return TranslationResult(
        measure_name=name,
        original_name=name,
        sql_expr=sql,
        is_translatable=sql is not None,
        skip_reason="",
        dax_expression="",
        confidence="high",
        category=category,
    )


def _spec(measures: list[TranslationResult], **kw) -> MetricViewSpec:
    return MetricViewSpec(
        fact_table_key="facts",
        source_table="main.s.facts",
        view_name="facts_view",
        comment="",
        joins=[],
        dimensions=kw.get("dimensions", [{"name": "kind", "expr": "source.kind"}]),
        measures=measures,
        untranslatable=[],
        source_sql="",
        parameters=kw.get("parameters", []),
        fact_columns=kw.get("fact_columns", ["amount", "kind", "total"]),
        derived_source_columns=[],
    )


def test_an_unresolved_variable_name_is_the_unknown_identifier() -> None:
    assert unknown_identifiers("A / NULLIF(C, 0)", ["amount"]) == ["A", "C"]


def test_a_measure_reading_only_the_views_names_is_kept() -> None:
    spec = _spec(
        [
            _measure("total", "SUM(source.amount)"),
            _measure("open", "SUM(source.amount) FILTER (WHERE kind = 'open')"),
            _measure("ratio", "MEASURE(total) / NULLIF(MEASURE(open), 0)"),
        ]
    )
    assert refuse_unresolved_names(spec) == {}
    assert [m.measure_name for m in spec.measures] == ["total", "open", "ratio"]
    assert spec.untranslatable == []


def test_a_measure_with_an_unresolved_name_is_moved_to_the_untranslated_list() -> None:
    spec = _spec(
        [
            _measure("total", "SUM(source.amount)"),
            _measure("bad", "A / NULLIF(C, 0)"),
        ]
    )
    reasons = refuse_unresolved_names(spec)
    assert [m.measure_name for m in spec.measures] == ["total"]
    assert [m.measure_name for m in spec.untranslatable] == ["bad"]
    bad = spec.untranslatable[0]
    assert bad.sql_expr is None and bad.is_translatable is False
    assert "reads A, C, which the view's source does not have" in bad.skip_reason
    assert reasons == {"bad": bad.skip_reason}


def test_a_base_measure_is_never_refused_here() -> None:
    spec = _spec([_measure("value", "A + 1", category="base")])
    assert refuse_unresolved_names(spec) == {}
    assert [m.measure_name for m in spec.measures] == ["value"]


def test_a_parameter_and_a_derived_column_are_names_of_the_view() -> None:
    spec = _spec(
        [_measure("picked", "CASE WHEN mode_param = 'a' THEN SUM(source.amount) END")],
        parameters=[{"name": "mode_param"}],
    )
    assert refuse_unresolved_names(spec) == {}
    spec = _spec(
        [_measure("derived", "SUM(source.amount) * rate_pct")],
    )
    spec.derived_source_columns = ["rate_pct"]
    assert refuse_unresolved_names(spec) == {}


def test_nothing_is_refused_while_the_view_columns_are_unknown() -> None:
    spec = _spec([_measure("bad", "A / NULLIF(C, 0)")], fact_columns=[])
    assert refuse_unresolved_names(spec) == {}
    assert [m.measure_name for m in spec.measures] == ["bad"]
