"""A column is matched and written the way the source spells it (source_column_spelling.py).

Made-up model: fact ``F2`` whose source view projects ``grp``, ``y`` and ``amount``.
"""

from src.services.tools.metric_view_utils.data_classes import (
    MetricViewSpec,
    TranslationResult,
)
from src.services.tools.metric_view_utils.source_column_spelling import (
    spell_source_refs,
    spellings,
)
from src.services.tools.metric_view_utils.yaml_emitter import emit_yaml


def _measure(name, sql):
    return TranslationResult(
        measure_name=name,
        original_name=name,
        sql_expr=sql,
        is_translatable=True,
        skip_reason="",
        dax_expression="DAX",
        confidence="high",
        category="single_table",
    )


def _spec(measures, dimensions=None):
    return MetricViewSpec(
        fact_table_key="F2",
        source_table="c.s.f2",
        view_name="f2",
        comment="",
        joins=[],
        dimensions=dimensions or [{"name": "grp", "expr": "source.grp"}],
        measures=measures,
        untranslatable=[],
        fact_columns=["grp", "y", "amount"],
    )


def test_a_reference_is_written_as_the_column_is_spelled_whatever_its_case():
    known = spellings(["grp", "y", "amount"])
    assert spell_source_refs("SUM(source.Y)", known) == "SUM(source.y)"
    assert spell_source_refs("source.AMOUNT * 2", known) == "source.amount * 2"


def test_a_name_that_is_not_a_known_column_is_left_as_written():
    known = spellings(["grp", "y"])
    assert spell_source_refs("SUM(source.Z)", known) == "SUM(source.Z)"
    # a longer name that starts with a known column is a different name
    assert spell_source_refs("SUM(source.Ytotal)", known) == "SUM(source.Ytotal)"


def test_a_measure_on_a_column_the_source_spells_in_lower_case_is_kept():
    spec = _spec(
        [_measure("total_y", "SUM(source.Y)"), _measure("amt", "SUM(source.amount)")]
    )
    dropped: dict[str, str] = {}
    text = emit_yaml(spec, dropped=dropped)
    assert "name: total_y" in text
    assert "SUM(source.y)" in text
    assert dropped == {}


def test_a_dimension_read_in_another_case_is_written_as_the_source_spells_it():
    spec = _spec(
        [_measure("amt", "SUM(source.amount)")],
        dimensions=[{"name": "grp", "expr": "source.GRP"}],
    )
    text = emit_yaml(spec)
    assert "expr: source.grp" in text


def test_a_column_the_fact_does_not_have_is_still_refused_with_its_name():
    spec = _spec(
        [_measure("bad", "SUM(source.Z)"), _measure("amt", "SUM(source.amount)")]
    )
    dropped: dict[str, str] = {}
    text = emit_yaml(spec, dropped=dropped)
    assert "name: bad" not in text
    assert dropped == {"bad": "References unknown source columns: {'Z'}"}
