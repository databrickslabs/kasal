"""Numeric selectors become numeric metric view parameters; dead selector reads do not count.

Names are invented: a disconnected numeric selector ``Pick_Num[Index]``, a text selector
``Pick_Horizon[Horizon]`` (with a label ``Pick_Horizon[Name]`` that no branch uses), a dimension
``Customers[Segment]`` related to the fact ``Orders``, and the measures ``Revenue MTD`` / ``Revenue YTD``.
"""

from src.services.tools.metric_view_utils.data_classes import (
    MetricViewSpec,
    TranslationResult,
)
from src.services.tools.metric_view_utils.dax_translator import DaxTranslator
from src.services.tools.metric_view_utils.selection_measures import selector_difference
from src.services.tools.metric_view_utils.slicer_parameter_dax import (
    _literal,
    live_selector_refs,
)
from src.services.tools.metric_view_utils.slicer_parameter_model import (
    SelectorParameter,
)
from src.services.tools.metric_view_utils.slicer_parameter_yaml import (
    parameter_block_lines,
)
from src.services.tools.metric_view_utils.slicer_parameters import (
    SlicerReport,
    SlicerScope,
    connected_tables,
    finish_view,
    plan_view,
)

RELATIONSHIPS = [{"from_table": "Orders", "to_table": "Customers"}]


def _row(name, dax, table="Orders"):
    return {
        "measure_name": name,
        "original_name": name,
        "dax_expression": dax,
        "proposed_allocation": table,
    }


def _mapping(extra=()):
    rows = [
        _row("Revenue MTD", "SUM(Orders[Amount])"),
        _row("Revenue YTD", "SUM(Orders[Amount])"),
    ]
    rows.extend(extra)
    return rows


def _run(rows, relationships=RELATIONSHIPS):
    """Plan, translate the rows as process_table would, then finish (as the pipeline does)."""
    translator = DaxTranslator({})
    translator.set_model_relationships(relationships)
    translator.set_fact_joins([])
    plan = plan_view(
        "Orders",
        rows,
        rows,
        SlicerScope(
            connected=connected_tables(relationships),
            taken_names=set(),
            llm_enabled=False,
            trivial_only=False,
        ),
    )
    spec = MetricViewSpec(
        fact_table_key="Orders",
        source_table="cat.sch.orders",
        view_name="orders_view",
        comment="Orders",
        joins=[],
        dimensions=[],
        measures=[],
        untranslatable=[],
        fact_columns=["Amount", "Region"],
    )
    for row in plan.process_rows:
        result = translator.translate(row, "Orders")
        (spec.measures if result.is_translatable else spec.untranslatable).append(
            result
        )
    report = SlicerReport()
    finish_view(plan, spec, translator, report)
    return plan, spec, report


def _named(spec, name) -> TranslationResult:
    return next(m for m in spec.measures if m.measure_name == name)


def _param(spec, name):
    return next(p for p in spec.parameters if p["name"] == name)


def test_numeric_choice_without_alternate_defaults_to_a_number_no_option_carries():
    rows = _mapping(
        [
            _row(
                "Revenue Pick",
                "SWITCH(SELECTEDVALUE(Pick_Num[Index]), 1, [Revenue MTD], 2, [Revenue YTD])",
            )
        ]
    )
    _, spec, report = _run(rows)
    assert report.best["Revenue Pick"][0] == "rule"
    param = _param(spec, "pick_num_index")
    assert param["data_type"] == "int"
    assert param["default"] == -1
    assert param["allowed_values"] == ["1", "2"]
    measure = _named(spec, "revenue_pick")
    assert measure.sql_expr.startswith("CASE pick_num_index WHEN 1 THEN")
    assert "WHEN 2 THEN" in measure.sql_expr
    # The stated difference names the selector, its cases and the default nothing selected takes.
    assert "Pick_Num[Index]" in measure.stated_difference
    assert "(the cases 1, 2)" in measure.stated_difference
    assert "the default -1 stands for it" in measure.stated_difference


def test_numeric_alternate_is_the_default_and_no_null_read_is_needed():
    rows = _mapping(
        [
            _row(
                "Revenue Pick",
                "SWITCH(SELECTEDVALUE(Pick_Num[Index], 2), 1, [Revenue MTD], 2, [Revenue YTD])",
            )
        ]
    )
    _, spec, _ = _run(rows)
    param = _param(spec, "pick_num_index")
    assert param["default"] == 2
    assert param["nothing_selected"] is False
    assert "stands for it" not in _named(spec, "revenue_pick").stated_difference
    assert "alternate 2" in _named(spec, "revenue_pick").stated_difference


def test_else_branch_answers_when_nothing_is_selected():
    rows = _mapping(
        [
            _row(
                "Revenue Else",
                "SWITCH(SELECTEDVALUE(Pick_Num[Index]), 1, [Revenue MTD], [Revenue YTD])",
            )
        ]
    )
    _, spec, _ = _run(rows)
    sql = _named(spec, "revenue_else").sql_expr
    assert sql.startswith("CASE pick_num_index WHEN 1 THEN")
    assert " ELSE " in sql
    assert _param(spec, "pick_num_index")["default"] == -1


def test_truth_form_over_a_variable_reads_the_number():
    rows = _mapping(
        [
            _row(
                "Revenue Truth",
                "VAR a = SELECTEDVALUE(Pick_Num[Index]) RETURN "
                "SWITCH(TRUE(), a = 1, [Revenue MTD], a = 2, [Revenue YTD])",
            )
        ]
    )
    _, spec, report = _run(rows)
    assert report.best["Revenue Truth"][0] == "rule"
    assert _param(spec, "pick_num_index")["allowed_values"] == ["1", "2"]


def test_a_number_option_that_is_the_default_is_skipped():
    rows = _mapping(
        [
            _row(
                "Revenue Pick",
                "SWITCH(SELECTEDVALUE(Pick_Num[Index]), -1, [Revenue MTD], [Revenue YTD])",
            )
        ]
    )
    _, spec, _ = _run(rows)
    assert _param(spec, "pick_num_index")["default"] == -2


def test_a_bare_numeric_read_outside_a_choice_is_declined():
    rows = _mapping(
        [_row("Revenue Scaled", "[Revenue MTD] * SELECTEDVALUE(Pick_Num[Index])")]
    )
    _, _, report = _run(rows)
    outcome, reason = report.best["Revenue Scaled"]
    assert outcome == "declined"
    assert "no literal is compared" in reason


def test_text_and_number_comparisons_of_one_selector_are_declined():
    rows = _mapping(
        [
            _row(
                "Revenue Mixed",
                'SWITCH(SELECTEDVALUE(Pick_Num[Index]), 1, [Revenue MTD], "2", [Revenue YTD])',
            )
        ]
    )
    _, _, report = _run(rows)
    outcome, reason = report.best["Revenue Mixed"]
    assert outcome == "declined"


def test_unused_label_variable_is_not_a_parameter_and_does_not_refuse_the_measure():
    rows = _mapping(
        [
            _row(
                "Revenue Label",
                "VAR label = SELECTEDVALUE(Pick_Horizon[Name]) "
                'VAR x = SELECTEDVALUE(Pick_Horizon[Horizon], "MTD") '
                'RETURN SWITCH(x, "MTD", [Revenue MTD], "YTD", [Revenue YTD])',
                table="Pick_Horizon",
            )
        ]
    )
    _, spec, report = _run(rows)
    assert report.best["Revenue Label"][0] == "rule"
    names = {p["name"] for p in spec.parameters}
    assert names == {"pick_horizon_horizon"}


def test_unused_read_of_a_connected_table_does_not_refuse_the_measure():
    dax = (
        "VAR seg = SELECTEDVALUE(Customers[Segment]) "
        'VAR x = SELECTEDVALUE(Pick_Horizon[Horizon], "MTD") '
        'RETURN SWITCH(x, "MTD", [Revenue MTD], [Revenue YTD])'
    )
    assert [r.table for r in live_selector_refs(dax)] == ["Pick_Horizon"]
    _, spec, report = _run(_mapping([_row("Revenue Live", dax, table="Pick_Horizon")]))
    assert report.best["Revenue Live"][0] == "rule"


def test_a_live_read_of_a_connected_table_is_still_refused():
    dax = (
        'IF(SELECTEDVALUE(Customers[Segment]) = "A" && '
        'SELECTEDVALUE(Pick_Horizon[Horizon]) = "MTD", [Revenue MTD], [Revenue YTD])'
    )
    _, _, report = _run(_mapping([_row("Revenue Segment", dax, table="Pick_Horizon")]))
    outcome, reason = report.best["Revenue Segment"]
    assert outcome == "declined"
    assert "relationship to the model" in reason


def test_literal_reads_text_and_numbers_in_canonical_form():
    assert _literal('"A"', "x") == ("A", False)
    assert _literal(" 3 ", "x") == ("3", True)
    assert _literal("2.50", "x") == ("2.5", True)
    assert _literal("-1", "x") == ("-1", True)


def test_numeric_parameter_reads_are_null_when_nothing_is_selected():
    param = SelectorParameter(name="pick_num_index", selector="Pick_Num[Index]")
    param.kinds.add(True)
    param.values.extend(["1", "2"])
    param.bare_reads = 1
    assert param.default == "-1"
    assert param.read_sql() == "NULLIF(pick_num_index, -1)"
    assert param.to_dict()["data_type"] == "int"
    assert param.to_dict()["default"] == -1


def test_numeric_parameter_with_fractions_is_a_double_and_a_text_one_stays_text():
    param = SelectorParameter(
        name="p", selector="Pick[K]", values=["1.5"], kinds={True}
    )
    assert param.to_dict()["data_type"] == "double"
    text = SelectorParameter(name="q", selector="Pick[T]", values=["A"], kinds={False})
    assert text.to_dict()["data_type"] == "string"
    assert text.default == ""


def test_yaml_writes_a_numeric_default_bare_and_a_text_default_quoted():
    numeric = {
        "name": "pick_num_index",
        "data_type": "int",
        "default": -1,
        "allowed_values": ["1", "2"],
        "selector": "Pick_Num[Index]",
        "nothing_selected": True,
        "numeric": True,
    }
    text = {
        "name": "pick_horizon_horizon",
        "data_type": "string",
        "default": "MTD",
        "allowed_values": ["MTD", "YTD"],
        "selector": "Pick_Horizon[Horizon]",
        "nothing_selected": False,
    }
    lines = parameter_block_lines(
        [numeric, text],
        ["CASE pick_num_index WHEN 1 THEN 1 END", "pick_horizon_horizon"],
    )
    text_yaml = "\n".join(lines)
    assert "    data_type: int\n    default: -1" in text_yaml
    assert "default: \"'MTD'\"" in text_yaml


def test_stated_difference_of_a_numeric_selector_names_its_cases_and_default():
    text = selector_difference(
        [
            {
                "name": "pick_num_index",
                "selector": "Pick_Num[Index]",
                "allowed_values": ["1", "2"],
                "default": -1,
                "nothing_selected": True,
                "numeric": True,
            }
        ]
    )
    assert "(the cases 1, 2)" in text
    assert "the default -1 stands for it" in text
