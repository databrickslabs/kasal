"""CALCULATE filters that REPLACE the query's filter on a column.

``CALCULATE(SUM(Fact[a]), Fact[b] = 1)`` replaces any filter on ``Fact[b]`` (the grouping or a
slicer), so Power BI shows the b=1 total on every row. The metric view's SQL predicate is ANDed
with the grouping, so the view shows it only where b is 1. The generator says so in the comment
of such a measure, when the column is a dimension of the same view, and the migration report
lists those measures from the emitted YAML.
"""

import pytest

from src.services.tools.metric_view_utils.data_classes import (
    MetricViewSpec,
    TranslationResult,
)
from src.services.tools.metric_view_utils.metadata_generator import MetadataGenerator
from src.services.tools.metric_view_utils.replacing_filters import (
    caveat_text,
    replacing_columns,
    replacing_filter,
    replacing_filter_section,
)
from src.services.tools.metric_view_utils.report_emitter import emit_migration_report
from src.services.tools.metric_view_utils.yaml_measure_render import render_dax_measures


def _spec(dimensions, joins=()):
    return MetricViewSpec(
        fact_table_key="Fact",
        source_table="cat.sch.fact",
        view_name="fact_view",
        comment="",
        joins=[dict(j) for j in joins],
        dimensions=[dict(d) for d in dimensions],
        measures=[],
        untranslatable=[],
    )


def _measure(name, dax):
    return TranslationResult(
        measure_name=name,
        original_name=name,
        sql_expr="SUM(source.a)",
        is_translatable=True,
        skip_reason="",
        dax_expression=dax,
        confidence="high",
        category="single_table",
    )


def _caveat(spec, dax):
    found = replacing_filter(spec, dax)
    return None if found is None else caveat_text(found)


class TestReplacingColumns:
    @pytest.mark.parametrize(
        ("dax", "expected"),
        [
            ("CALCULATE(SUM(Fact[a]), Fact[b] = 1)", ["b"]),
            ("CALCULATE(SUM(Fact[a]), Fact[b] IN {1, 2})", ["b"]),
            ("CALCULATE(SUM(Fact[a]), Fact[IsActive])", ["IsActive"]),
            ("CALCULATE(SUM(Fact[a]), Fact[b] = 1 && Fact[c] = 2)", ["b", "c"]),
            ("CALCULATE(SUM(Fact[a]), 'Fact'[b] = 1)", ["b"]),
            ('CALCULATE(SUM(Fact[a]), Fact[b] = "x, y")', ["b"]),
            ("VAR x = CALCULATE(SUM(Fact[a]), Fact[b] = 1) RETURN x", ["b"]),
        ],
    )
    def test_a_boolean_column_filter_replaces(self, dax, expected):
        assert replacing_columns(dax, "Fact") == expected

    @pytest.mark.parametrize(
        "dax",
        [
            "CALCULATE(SUM(Fact[a]), KEEPFILTERS(Fact[b] = 1))",  # intersects
            "CALCULATE(SUM(Fact[a]), FILTER(Fact, Fact[b] = 1))",  # intersects
            "CALCULATE(SUM(Fact[a]), ALL(Fact))",  # a context removal, another gap
            "CALCULATE(SUM(Fact[a]), TRUE())",  # no column
            "CALCULATE(SUM(Fact[a]), [Other Measure])",  # a measure, not a column
            "CALCULATE(SUM(Fact[a]), Other[x] = 1)",  # another table
            "CALCULATE(SUM(Fact[a]))",  # no filter argument
            "SUM(Fact[a])",  # no CALCULATE at all
            "/* CALCULATE(SUM(Fact[a]), Fact[z] = 1) */ SUM(Fact[a])",  # a comment
            '"CALCULATE(SUM(Fact[a]), Fact[z] = 1)"',  # a string
        ],
    )
    def test_an_intersecting_or_absent_filter_does_not_replace(self, dax):
        assert replacing_columns(dax, "Fact") == []


class TestCaveat:
    def test_a_replacing_filter_on_a_dimension_of_the_view_is_caveated(self):
        spec = _spec([{"name": "b", "expr": "source.b"}])
        text = _caveat(spec, "CALCULATE(SUM(Fact[a]), Fact[b] = 1)")
        assert text is not None
        assert (
            "Grouped or filtered by b, Power BI shows this value on every row; this view "
            "shows it only where b matches" in text
        )

    def test_the_caveat_does_not_name_calculate(self):
        # the emitted YAML carries the caveat; raw DAX keywords stay out of it
        spec = _spec([{"name": "b", "expr": "source.b"}])
        assert "CALCULATE" not in (
            _caveat(spec, "CALCULATE(SUM(Fact[a]), Fact[b] = 1)") or ""
        )

    def test_a_filter_on_a_column_that_is_not_a_dimension_has_no_caveat(self):
        spec = _spec([{"name": "region", "expr": "source.region"}])
        assert _caveat(spec, "CALCULATE(SUM(Fact[a]), Fact[b] = 1)") is None

    def test_an_intersecting_filter_on_a_dimension_has_no_caveat(self):
        spec = _spec([{"name": "b", "expr": "source.b"}])
        assert (
            _caveat(spec, "CALCULATE(SUM(Fact[a]), KEEPFILTERS(Fact[b] = 1))") is None
        )
        assert (
            _caveat(spec, "CALCULATE(SUM(Fact[a]), FILTER(Fact, Fact[b] = 1))") is None
        )

    def test_a_filter_on_a_joined_table_is_caveated_by_its_joined_dimension(self):
        spec = _spec(
            [{"name": "year", "expr": "calendar.year"}], joins=[{"name": "calendar"}]
        )
        text = _caveat(spec, "CALCULATE(SUM(Fact[a]), calendar[year] = 2024)")
        assert text is not None and "by year" in text

    def test_a_dimension_expression_with_backticks_matches(self):
        spec = _spec([{"name": "b", "expr": "source.`b`"}])
        assert _caveat(spec, "CALCULATE(SUM(Fact[a]), Fact[b] = 1)") is not None


class TestRenderedYaml:
    """The caveat is written where the YAML is, and the findings say which measures got it."""

    @staticmethod
    def _render(spec, measures):
        lines: list[str] = []
        findings: list = []
        render_dax_measures(
            lines,
            measures,
            {},
            MetadataGenerator(),
            "_bp",
            None,
            spec,
            findings,
        )
        return "\n".join(lines), findings

    def test_the_comment_carries_the_caveat_and_the_finding_is_recorded(self):
        spec = _spec([{"name": "b", "expr": "source.b"}])
        text, findings = self._render(
            spec, [_measure("m_on_b", "CALCULATE(SUM(Fact[a]), Fact[b] = 1)")]
        )
        assert "replacing filter: Power BI's filter on b replaces" in text
        assert [name for name, _ in findings] == ["m_on_b"]

    def test_a_measure_without_a_replacing_filter_is_not_recorded(self):
        spec = _spec([{"name": "b", "expr": "source.b"}])
        text, findings = self._render(spec, [_measure("m_plain", "SUM(Fact[a])")])
        assert "replacing filter" not in text and findings == []

    def test_a_dimension_dropped_before_the_yaml_is_not_caveated(self):
        # the report and the YAML both come from the view as emitted
        spec = _spec([])
        text, findings = self._render(
            spec, [_measure("m_on_b", "CALCULATE(SUM(Fact[a]), Fact[b] = 1)")]
        )
        assert "replacing filter" not in text and findings == []


class TestReport:
    def test_the_section_lists_the_caveated_measures_with_their_count(self):
        spec = _spec([{"name": "b", "expr": "source.b"}])
        rows = [
            (spec.view_name, m.measure_name, replacing_filter(spec, m.dax_expression))
            for m in [
                _measure("m_on_b", "CALCULATE(SUM(Fact[a]), Fact[b] = 1)"),
                _measure("m_plain", "SUM(Fact[a])"),
                _measure("m_kept", "CALCULATE(SUM(Fact[a]), KEEPFILTERS(Fact[b] = 1))"),
            ]
            if replacing_filter(spec, m.dax_expression) is not None
        ]
        text = "\n".join(replacing_filter_section(rows))
        assert "## CALCULATE Filters That Replace the Query's Filter" in text
        assert "1 measure filter a column by a CALCULATE" in text
        assert "| fact_view | m_on_b | b | b |" in text
        assert "m_plain" not in text and "m_kept" not in text

    def test_no_section_without_rows(self):
        assert replacing_filter_section([]) == []

    def test_the_migration_report_takes_the_emitted_rows_only(self):
        spec = _spec([{"name": "b", "expr": "source.b"}])
        spec.measures = [_measure("m_on_b", "CALCULATE(SUM(Fact[a]), Fact[b] = 1)")]
        none = emit_migration_report({"Fact": spec}, {}, {}, replacing_rows=[])
        assert "## CALCULATE Filters That Replace the Query's Filter" not in none
        rows = [
            (
                "fact_view",
                "m_on_b",
                replacing_filter(spec, spec.measures[0].dax_expression),
            )
        ]
        shown = emit_migration_report({"Fact": spec}, {}, {}, replacing_rows=rows)
        assert "1 measure filter a column by a CALCULATE" in shown
