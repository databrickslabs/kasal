"""A translated measure the YAML writer leaves out is reported as untranslated."""

from src.services.tools.metric_view_utils.data_classes import (
    MetricViewSpec,
    TranslationResult,
)
from src.services.tools.metric_view_utils.dependency_graph import (
    build_dependency_graph,
)
from src.services.tools.metric_view_utils.emitted_measures import (
    NOT_WRITTEN,
    report_unemitted,
)
from src.services.tools.metric_view_utils.sql_measure_sanitizer import (
    detect_silent_wrong,
)
from src.services.tools.metric_view_utils.yaml_emitter import emit_yaml


def _measure(name, sql, dax="DAX", window=None):
    return TranslationResult(
        measure_name=name,
        original_name=name,
        sql_expr=sql,
        is_translatable=True,
        skip_reason="",
        dax_expression=dax,
        confidence="high",
        category="single_table",
        window_spec=window,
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


WRITTEN = """version: '1.1'
source: c.s.fact
dimensions:
  - name: country
    expr: source.country
measures:
  - name: sales
    expr: SUM(source.amount)
"""


def test_a_measure_missing_from_the_written_view_moves_to_the_open_list():
    window = {"order": "fiscper_key", "range": "current", "offset": -1000}
    spec = _spec(
        [
            _measure("sales", "SUM(source.amount)"),
            _measure("sales_py", "MEASURE(sales)", window=window),
            _measure("margin", "SUM(source.margin)"),
            _measure("column_sum", "SUM(source.x)", dax=""),  # not a Power BI measure
        ]
    )
    moved = report_unemitted({"Fact": spec}, lambda key, s: WRITTEN)
    assert moved == {"Fact": ["sales_py", "margin"]}
    assert [m.measure_name for m in spec.measures] == ["sales", "column_sum"]
    reasons = {m.measure_name: m.skip_reason for m in spec.untranslatable}
    assert "prior year" in reasons["sales_py"] and "fiscper_key" in reasons["sales_py"]
    assert reasons["margin"] == NOT_WRITTEN
    assert all(m.sql_expr is None for m in spec.untranslatable)


def test_a_view_that_cannot_be_read_changes_nothing():
    spec = _spec([_measure("sales", "SUM(source.amount)")])
    assert report_unemitted({"Fact": spec}, lambda key, s: "measures: [") == {}
    assert len(spec.measures) == 1


def test_the_dependency_order_follows_the_input_not_the_hash_seed():
    measures = [
        {"measure_name": name, "dax_expression": dax}
        for name, dax in (
            ("Zeta", "SUM(T[a])"),
            ("Alpha", "SUM(T[b])"),
            ("Ratio", "DIVIDE([Zeta], [Alpha])"),
            ("Mid", "SUM(T[c])"),
        )
    ]
    order = build_dependency_graph(measures)["topo_order"]
    assert order.index("Zeta") < order.index("Alpha") < order.index("Mid")
    assert order.index("Ratio") > order.index("Alpha")


def test_an_aggregate_inside_an_aggregate_is_rejected_before_deploy():
    assert detect_silent_wrong("SUM(MEASURE(share) * source.weight)")
    assert detect_silent_wrong("SUM(CASE WHEN source.k = 'a' THEN SUM(source.v) END)")
    for fine in (
        "MEASURE(share) * SUM(source.weight) / NULLIF(SUM(source.sales) * 100, 0)",
        "SUM(COALESCE(source.v, 0))",
        "COUNT(DISTINCT CASE WHEN source.k = 'a' THEN source.id END)",
        "SUM(source.v) FILTER (WHERE source.k IN ('a', 'b'))",
    ):
        assert not detect_silent_wrong(fine), fine


def _calendar_window_spec(fact_columns):
    """A calendar joined on a date the fact lacks; the prior-year window orders by a key the
    pipeline builds on the calendar's period (TRY_CAST(<calendar>.fiscper AS INT))."""
    window = {"order": "fiscper_key", "range": "current", "offset": -1000}
    spec = _spec(
        [
            _measure("sales", "SUM(source.amount)"),
            _measure("sales_py", "MEASURE(sales)", window=window),
            _measure("growth", "MEASURE(sales) - MEASURE(sales_py)"),
        ]
    )
    spec.joins = [
        {
            "name": "dim_cal",
            "source": "c.s.dim_cal",
            "join_on": "source.date_key = dim_cal.date_key",
        }
    ]
    spec.dimensions += [
        {"name": "fiscper", "expr": "dim_cal.fiscper"},
        {"name": "fiscper_key", "expr": "TRY_CAST(dim_cal.fiscper AS INT)"},
    ]
    spec.fact_columns = list(fact_columns)
    return spec


def test_the_writer_keeps_a_window_whose_period_key_wraps_a_dropped_calendar_column():
    # The writer runs before the source column guard. It dropped the wrapped key with the
    # calendar join, so the window and every measure reading it were reported as not written
    # although the fact has the period itself.
    spec = _calendar_window_spec(["country", "amount", "fiscper"])
    text = emit_yaml(spec)
    assert "dim_cal" not in text.split("dimensions:")[1]
    assert "TRY_CAST(source.fiscper AS INT)" in text
    assert report_unemitted({"Fact": spec}, lambda _key, s: emit_yaml(s)) == {}
    assert [m.measure_name for m in spec.measures] == ["sales", "sales_py", "growth"]


def test_the_writer_reports_the_window_when_the_fact_lacks_the_period():
    spec = _calendar_window_spec(["country", "amount"])
    moved = report_unemitted({"Fact": spec}, lambda _key, s: emit_yaml(s))
    assert moved == {"Fact": ["sales_py", "growth"]}
    gone = {m.measure_name: m.skip_reason for m in spec.untranslatable}
    assert "fiscper_key" in gone["sales_py"]
    assert gone["growth"] == "depends on [sales_py], which is not translated"


def test_a_measure_that_reads_one_the_view_does_not_have_names_it():
    # The reader's own SQL is fine; the measure it calls is a gap (refused, or never translated).
    refused = _measure("in_pipeline", None)
    refused.original_name, refused.is_translatable = "In Pipeline", False
    spec = _spec(
        [
            _measure("sales", "SUM(source.amount)"),
            _measure("outlook", "MEASURE(sales) + MEASURE(in_pipeline)"),
        ]
    )
    spec.untranslatable.append(refused)
    moved = report_unemitted({"Fact": spec}, lambda key, s: WRITTEN)
    assert moved == {"Fact": ["outlook"]}
    reasons = {m.measure_name: m.skip_reason for m in spec.untranslatable}
    assert reasons["outlook"] == "depends on [In Pipeline], which is not translated"


def _writer_with_reasons(key, spec):
    """The writer as the pipeline calls it: the YAML and the reasons it dropped measures for."""
    dropped: dict[str, str] = {}
    return emit_yaml(spec, dropped=dropped), dropped


def test_a_measure_the_writer_drops_gives_the_writers_reason():
    # Made-up model: the measure reads a joined table ``calendar`` the view does not declare.
    spec = _spec(
        [
            _measure("sales", "SUM(source.amount)"),
            _measure(
                "in_2024", "SUM(source.amount) FILTER (WHERE calendar.year = 2024)"
            ),
        ]
    )
    spec.fact_columns = ["amount", "country"]
    moved = report_unemitted({"Fact": spec}, _writer_with_reasons)
    assert moved == {"Fact": ["in_2024"]}
    reasons = {m.measure_name: m.skip_reason for m in spec.untranslatable}
    assert reasons["in_2024"] == (
        "not written to the view: References undeclared join alias: calendar"
    )


def test_a_measure_the_writer_drops_without_a_reason_keeps_the_generic_one():
    spec = _spec(
        [
            _measure("sales", "SUM(source.amount)"),
            _measure("margin", "SUM(source.margin)"),
        ]
    )
    moved = report_unemitted({"Fact": spec}, lambda key, s: (WRITTEN, {}))
    assert moved == {"Fact": ["margin"]}
    reasons = {m.measure_name: m.skip_reason for m in spec.untranslatable}
    assert reasons["margin"] == NOT_WRITTEN
