"""Selection measures (option ``selection_measures``): slicer readers, measure pickers and switches
on the query's filters, each translated with a stated difference.

Names are invented: a fact ``Orders`` (``Amount``, ``Region``, ``Units``), a dimension ``Customers``
(``Segment``) with a relationship, a disconnected selector ``Pick_Metric[Metric]``.
"""

import json

import pytest
import yaml

from src.services.tools.metric_view_utils.data_classes import (
    MetricViewSpec,
    TranslationResult,
)
from src.services.tools.metric_view_utils.dax_translator import DaxTranslator
from src.services.tools.metric_view_utils.pipeline import MetricViewPipeline
from src.services.tools.metric_view_utils.selection_grouping import (
    PREFIX,
    parse_grouping,
    parse_test,
)
from src.services.tools.metric_view_utils.selection_measures import (
    inherit_differences,
    resolve_dependents,
    selection_mode,
)
from src.services.tools.metric_view_utils.slicer_parameter_dax import DispatchDecline
from src.services.tools.metric_view_utils.slicer_parameters import (
    SlicerReport,
    SlicerScope,
    connected_tables,
    finish_view,
    plan_view,
    rehome_candidates,
)
from src.services.tools.metric_view_utils.yaml_emitter import emit_yaml

RELATIONSHIPS = [{"from_table": "Orders", "to_table": "Customers"}]


def _row(name, dax, table="Orders"):
    return {
        "measure_name": name,
        "original_name": name,
        "dax_expression": dax,
        "proposed_allocation": table,
    }


BASE = [
    _row("Revenue", "SUM(Orders[Amount])"),
    _row("Units", "SUM(Orders[Units])"),
]


def _run(extra, relationships=RELATIONSHIPS, inject=None):
    """Plan, translate as process_table would (``inject``: extra translated results, as an LLM
    would give), finish, resolve the dependents. Returns the spec and the report."""
    rows = BASE + list(extra)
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
        fact_columns=["Amount", "Region", "Units"],
    )
    for row in plan.process_rows:
        result = translator.translate(row, "Orders")
        (spec.measures if result.is_translatable else spec.untranslatable).append(
            result
        )
    for result in inject or []:
        spec.untranslatable[:] = [
            u for u in spec.untranslatable if u.original_name != result.original_name
        ]
        spec.measures.append(result)
    report = SlicerReport()
    done = finish_view(plan, spec, translator, report)
    resolve_dependents(
        spec,
        done,
        resolve_var_chain_fn=MetricViewPipeline._resolve_var_chain,
        extract_divide_args_fn=MetricViewPipeline._extract_divide_args_static,
    )
    return spec, report


def _named(spec, name):
    return next(m for m in spec.measures if m.measure_name == name)


def _gap(spec, original):
    return next(u for u in spec.untranslatable if u.original_name == original)


# ── the option ───────────────────────────────────────────────────────────


def test_parameter_is_the_default():
    assert selection_mode({}) == "parameter"
    assert selection_mode(None) == "parameter"


def test_off_and_the_old_switch():
    assert selection_mode({"selection_measures": "off"}) == "off"
    assert selection_mode({"selection_measures": " Parameter "}) == "parameter"
    assert selection_mode({"slicer_parameters": False}) == "off"
    assert selection_mode({"slicer_parameters": "true"}) == "parameter"
    # The new option wins over the old switch.
    assert (
        selection_mode({"selection_measures": "parameter", "slicer_parameters": False})
        == "parameter"
    )
    assert selection_mode({"selection_measures": False}) == "off"


def test_any_other_value_is_refused():
    with pytest.raises(ValueError, match="selection_measures"):
        selection_mode({"selection_measures": "approximate"})


# ── SELECTEDVALUE readers and measure pickers ────────────────────────────


PICKER = _row(
    "Picked Metric",
    'SWITCH(SELECTEDVALUE(Pick_Metric[Metric]), "Revenue", [Revenue], "Units", [Units], [Revenue])',
)


def test_a_picker_is_a_case_whose_default_is_nothing_selected():
    spec, report = _run([PICKER])
    measure = _named(spec, "picked_metric")
    assert measure.sql_expr == (
        "CASE pick_metric_metric WHEN 'Revenue' THEN SUM(source.Amount) "
        "WHEN 'Units' THEN SUM(source.Units) ELSE SUM(source.Amount) END"
    )
    (param,) = spec.parameters
    assert param["default"] == ""
    assert param["nothing_selected"] is True
    assert param["allowed_values"] == ["Revenue", "Units"]
    assert report.best["Picked Metric"][0] == "rule"


def test_the_picker_states_under_which_query_it_equals_power_bi():
    spec, _ = _run([PICKER])
    text = _named(spec, "picked_metric").stated_difference
    assert text == (
        "selection: equals Power BI when the report's slicer on Pick_Metric[Metric] has the value "
        "passed as pick_metric_metric (the cases 'Revenue', 'Units'); with no value passed it is "
        "Power BI's result with nothing selected"
    )


def test_an_alternate_is_the_default_and_named_in_the_difference():
    spec, _ = _run(
        [
            _row(
                "Picked Metric",
                'SWITCH(SELECTEDVALUE(Pick_Metric[Metric], "Units"), "Revenue", [Revenue], "Units", [Units])',
            )
        ]
    )
    (param,) = spec.parameters
    assert param["default"] == "Units"
    assert param["nothing_selected"] is False
    assert "alternate 'Units'" in _named(spec, "picked_metric").stated_difference


def test_a_read_without_an_alternate_in_an_expression_is_blank_when_nothing_is_selected():
    spec, report = _run(
        [
            _row(
                "Revenue Picked Region",
                "CALCULATE(SUM(Orders[Amount]), Orders[Region] = SELECTEDVALUE(Pick_Region[Region]))",
            ),
            _row(
                "Region Pick Echo",
                'IF(SELECTEDVALUE(Pick_Region[Region]) = "East", 1, 0)',
            ),
        ]
    )
    measure = _named(spec, "revenue_picked_region")
    assert "NULLIF(pick_region_region, '')" in measure.sql_expr
    assert measure.stated_difference.startswith(PREFIX)
    assert report.best["Revenue Picked Region"][0] == "translated"


def test_reads_with_different_alternates_are_refused_with_the_reason():
    spec, report = _run(
        [
            _row(
                "Picked A",
                'SWITCH(SELECTEDVALUE(Pick_Metric[Metric], "Revenue"), "Revenue", [Revenue], "Units", [Units])',
            ),
            _row(
                "Picked B",
                'SWITCH(SELECTEDVALUE(Pick_Metric[Metric]), "Revenue", [Revenue], "Units", [Units])',
            ),
        ]
    )
    for name in ("Picked A", "Picked B"):
        outcome, reason = report.best[name]
        assert outcome == "declined"
        assert "different alternates" in reason
    assert spec.parameters == []


def test_an_option_that_is_the_empty_text_is_refused():
    _, report = _run(
        [
            _row(
                "Picked Blank",
                'SWITCH(SELECTEDVALUE(Pick_Metric[Metric]), "", [Revenue], "Units", [Units])',
            )
        ]
    )
    outcome, reason = report.best["Picked Blank"]
    assert outcome == "declined"
    assert "empty text" in reason


def test_a_dependent_translates_once_its_base_is_and_inherits_the_difference():
    spec, _ = _run([PICKER, _row("Picked Metric Doubled", "[Picked Metric] * 2")])
    dependent = _named(spec, "picked_metric_doubled")
    assert dependent.sql_expr == "MEASURE(picked_metric) * 2"
    inherit_differences({"Orders": spec})
    base = _named(spec, "picked_metric").stated_difference
    assert dependent.stated_difference == (
        f"{PREFIX}through [Picked Metric]: {base[len(PREFIX):]}"
    )


def test_inherited_difference_follows_a_chain_and_keeps_an_own_difference():
    spec, _ = _run(
        [
            PICKER,
            _row("Picked Metric Doubled", "[Picked Metric] * 2"),
            _row("Picked Metric Plus", "[Picked Metric Doubled] + 1"),
        ]
    )
    plus = _named(spec, "picked_metric_plus")
    plus.stated_difference = "to-date total: correct only when grouped by day"
    inherit_differences({"Orders": spec})
    assert plus.stated_difference.startswith("to-date total")
    assert "through [Picked Metric Doubled]" in plus.stated_difference


# ── switches on the query's filters ──────────────────────────────────────


def test_tests_are_read_with_their_column_table_and_not():
    test = parse_test("ISINSCOPE('Customers'[Segment])")
    assert (test.function, test.table, test.column, test.negated) == (
        "ISINSCOPE",
        "Customers",
        "Segment",
        False,
    )
    assert parse_test("NOT(ISFILTERED(Customers))").negated is True
    assert parse_test("NOT HASONEVALUE(Orders[Region])").column == "Region"
    with pytest.raises(DispatchDecline, match="not one ISFILTERED"):
        parse_test("ISFILTERED(Orders[Region]) && ISFILTERED(Customers[Segment])")


def test_a_test_inside_an_expression_is_refused():
    with pytest.raises(DispatchDecline, match="inside an expression"):
        parse_grouping("[Revenue] * IF(ISFILTERED(Orders[Region]), 1, 2)")
    _, report = _run(
        [_row("Revenue Scaled", "[Revenue] * IF(ISFILTERED(Orders[Region]), 1, 2)")]
    )
    assert report.best["Revenue Scaled"][0] == "declined"


def test_a_switch_whose_branches_translate_becomes_a_parameter_per_test():
    spec, report = _run(
        [
            _row(
                "Revenue By Level",
                "SWITCH(TRUE(), ISINSCOPE(Customers[Segment]), [Units], [Revenue])",
            )
        ]
    )
    measure = _named(spec, "revenue_by_level")
    assert measure.sql_expr == (
        "CASE WHEN isinscope_customers_segment = 1 THEN SUM(source.Units) "
        "ELSE SUM(source.Amount) END"
    )
    assert spec.parameters == [
        {
            "name": "isinscope_customers_segment",
            "data_type": "int",
            "default": 0,
            "kind": "grouping",
            "selector": "ISINSCOPE(Customers[Segment])",
            "allowed_values": ["0", "1"],
        }
    ]
    assert measure.stated_difference == (
        "selection: a metric view cannot test the query's filters; with every parameter at its "
        "default 0 this equals Power BI where the query does not group by Customers[Segment] "
        "(the grand total, or a level above Customers[Segment]). Elsewhere Power BI takes another "
        "branch: where the query groups by Customers[Segment], pass isinscope_customers_segment => 1"
    )
    assert report.best["Revenue By Level"] == ("rule", "query's filters: parameter")


def test_not_selects_the_branch_where_the_function_is_false():
    spec, _ = _run(
        [
            _row(
                "Revenue Unfiltered",
                "IF(NOT ISFILTERED(Orders[Region]), [Revenue], [Units])",
            )
        ]
    )
    assert _named(spec, "revenue_unfiltered").sql_expr == (
        "CASE WHEN isfiltered_orders_region = 0 THEN SUM(source.Amount) ELSE SUM(source.Units) END"
    )


def test_hasonevalue_is_never_read_from_the_data():
    spec, _ = _run(
        [
            _row(
                "Revenue One Region",
                "IF(HASONEVALUE(Orders[Region]), [Units], [Revenue])",
            )
        ]
    )
    measure = _named(spec, "revenue_one_region")
    assert "COUNT" not in measure.sql_expr.upper()
    assert "hasonevalue_orders_region = 1" in measure.sql_expr
    assert "more than one value of Orders[Region]" in measure.stated_difference


def test_a_branch_that_does_not_translate_leaves_the_grand_total_branch():
    spec, report = _run(
        [
            _row(
                "Revenue Rank Or Total",
                "SWITCH(TRUE(), ISINSCOPE(Customers[Segment]), "
                "RANKX(ALL(Customers[Segment]), [Revenue]), [Revenue])",
            )
        ]
    )
    measure = _named(spec, "revenue_rank_or_total")
    assert measure.sql_expr == "SUM(source.Amount)"
    assert spec.parameters == []
    text = measure.stated_difference
    assert text.startswith(f"{PREFIX}the branch Power BI takes at the grand total")
    assert "the query does not group by Customers[Segment]" in text
    assert (
        "RANKX(ALL(Customers[Segment]), [Revenue]) (taken where the query groups by"
        in text
    )
    assert report.best["Revenue Rank Or Total"] == (
        "rule",
        "query's filters: grand_total",
    )


def test_a_blank_grand_total_stays_a_gap():
    spec, report = _run(
        [
            _row(
                "Revenue Rank Only",
                "IF(HASONEVALUE(Customers[Segment]), RANKX(ALL(Customers[Segment]), [Revenue]))",
            )
        ]
    )
    outcome, reason = report.best["Revenue Rank Only"]
    assert outcome == "declined"
    assert "at the grand total the measure is BLANK" in reason
    # A RANKX keeps the generic reason, which untranslated_reasons later names with the
    # static_ranks hint.
    assert _gap(spec, "Revenue Rank Only").skip_reason == "No matching pattern"


def test_a_blank_grand_total_without_a_rank_names_the_reason_on_the_gap():
    spec, _ = _run(
        [
            _row(
                "Region Listed",
                "IF(HASONEVALUE(Orders[Region]), "
                'CONCATENATEX(VALUES(Orders[Region]), Orders[Region], ","))',
            )
        ]
    )
    reason = _gap(spec, "Region Listed").skip_reason
    assert "selection measure (query's filters)" in reason
    assert "at the grand total the measure is BLANK" in reason


def test_a_translation_from_the_data_is_not_kept_for_a_refused_test():
    # What an LLM might answer: "one value" from the data. On a column that is NULL on every
    # row that is true at the grand total, where Power BI's test is false.
    guess = TranslationResult(
        measure_name="revenue_rank_only",
        original_name="Revenue Rank Only",
        sql_expr="CASE WHEN COUNT(DISTINCT source.Region) = 1 THEN SUM(source.Amount) END",
        is_translatable=True,
        skip_reason="",
        dax_expression="",
        confidence="low",
        category="single_table",
    )
    spec, _ = _run(
        [
            _row(
                "Revenue Rank Only",
                "IF(HASONEVALUE(Customers[Segment]), RANKX(ALL(Customers[Segment]), [Revenue]))",
            )
        ],
        inject=[guess],
    )
    assert all(m.original_name != "Revenue Rank Only" for m in spec.measures)
    assert _gap(spec, "Revenue Rank Only").sql_expr is None


def test_the_parameter_route_replaces_a_translation_from_the_data():
    guess = TranslationResult(
        measure_name="revenue_one_region",
        original_name="Revenue One Region",
        sql_expr="CASE WHEN COUNT(DISTINCT source.Region) = 1 THEN SUM(source.Units) ELSE SUM(source.Amount) END",
        is_translatable=True,
        skip_reason="",
        dax_expression="",
        confidence="low",
        category="single_table",
    )
    spec, _ = _run(
        [
            _row(
                "Revenue One Region",
                "IF(HASONEVALUE(Orders[Region]), [Units], [Revenue])",
            )
        ],
        inject=[guess],
    )
    (measure,) = [m for m in spec.measures if m.original_name == "Revenue One Region"]
    assert "COUNT(DISTINCT" not in measure.sql_expr


def test_grouping_parameters_are_declared_as_int_with_a_default():
    spec, _ = _run(
        [
            _row(
                "Revenue By Level",
                "SWITCH(TRUE(), ISINSCOPE(Customers[Segment]), [Units], [Revenue])",
            )
        ]
    )
    text = emit_yaml(spec)
    params = yaml.safe_load(text)["parameters"]
    assert params == [
        {"name": "isinscope_customers_segment", "data_type": "int", "default": 0}
    ]


def test_without_relationships_tests_are_planned_and_selectors_are_not():
    spec, report = _run(
        [
            _row(
                "Revenue By Level",
                "SWITCH(TRUE(), ISINSCOPE(Customers[Segment]), [Units], [Revenue])",
            ),
            PICKER,
        ],
        relationships=[],
    )
    assert report.best["Revenue By Level"][0] == "rule"
    assert "Picked Metric" not in report.best


def test_a_holder_measure_that_tests_the_filters_moves_to_the_view_it_reads():
    rows = [
        _row("Revenue", "SUM(Orders[Amount])"),
        _row(
            "Revenue By Level",
            "SWITCH(TRUE(), ISINSCOPE(Customers[Segment]), [Revenue], [Revenue])",
            table="Measures",
        ),
    ]
    moved = rehome_candidates(rows, {"Orders"}, connected={"Orders", "Customers"})
    assert moved == {"Revenue By Level": "Orders"}


# ── the whole generator, on the synthetic benchmark model ────────────────


def _generate(config):
    from unittest.mock import AsyncMock, patch

    from src.services.tools.uc_metric_view_generator_tool import (
        UCMetricViewGeneratorTool,
    )
    from tests.benchmark.offline import load_definition

    definition = load_definition("synthetic_retail")
    merged = json.loads(definition["config_json"] or "{}")
    merged.update(config)
    definition["config_json"] = json.dumps(merged)
    with patch.object(
        UCMetricViewGeneratorTool, "_save_dax_to_conversion_history", AsyncMock()
    ):
        raw = UCMetricViewGeneratorTool()._run(
            **definition, catalog="main", schema_name="kb", use_llm_fallback=False
        )
    return json.loads(raw)


def test_the_generator_translates_the_picker_by_default_and_not_when_off():
    on = json.dumps(_generate({}))
    assert (
        "stated difference: selection: equals Power BI when the report's slicer" in on
    )
    assert "default: \\\"''\\\"" in on
    off = _generate({"selection_measures": "off"})
    assert "metric_selector_metric" not in json.dumps(off["yaml"])


def test_the_tool_option_is_validated_into_the_config():
    from src.services.tools.uc_metric_view_generator_utils.pipeline_config_assembly import (
        apply_config_overlays,
    )

    def overlay(value):
        config: dict = {}
        apply_config_overlays(
            config,
            in_recon_loop=False,
            naming_raw=None,
            implicit_column_measures_raw=None,
            manual_overrides_raw=None,
            selection_measures_raw=value,
        )
        return config

    assert overlay("OFF") == {"selection_measures": "off"}
    assert overlay(None) == {}
    with pytest.raises(ValueError):
        overlay("sometimes")


def test_and_of_two_tests_is_one_condition_over_two_parameters():
    spec, report = _run(
        [
            _row(
                "Revenue Both",
                "IF(ISFILTERED(Orders[Region]) && ISINSCOPE(Customers[Segment]), [Units], [Revenue])",
            )
        ]
    )
    measure = _named(spec, "revenue_both")
    assert measure.sql_expr == (
        "CASE WHEN (isfiltered_orders_region = 1 AND isinscope_customers_segment = 1) "
        "THEN SUM(source.Units) ELSE SUM(source.Amount) END"
    )
    assert {p["name"] for p in spec.parameters} == {
        "isfiltered_orders_region",
        "isinscope_customers_segment",
    }
    assert "equals Power BI where Orders[Region] is neither filtered nor grouped" in (
        measure.stated_difference
    )
    assert report.best["Revenue Both"] == ("rule", "query's filters: parameter")


def test_or_with_not_is_true_at_the_grand_total_and_says_so():
    spec, _ = _run(
        [
            _row(
                "Revenue Either",
                "SWITCH(TRUE(), ISFILTERED(Orders[Region]) || NOT ISINSCOPE(Customers[Segment]), "
                "[Units], [Revenue])",
            )
        ]
    )
    measure = _named(spec, "revenue_either")
    assert measure.sql_expr == (
        "CASE WHEN (isfiltered_orders_region = 1 OR isinscope_customers_segment = 0) "
        "THEN SUM(source.Units) ELSE SUM(source.Amount) END"
    )
    assert "equals Power BI where Orders[Region] is neither filtered nor grouped" in (
        measure.stated_difference
    )


def test_a_compound_condition_that_does_not_translate_keeps_the_grand_total_branch():
    spec, report = _run(
        [
            _row(
                "Revenue Rank Both",
                "SWITCH(TRUE(), ISFILTERED(Orders[Region]) && ISINSCOPE(Customers[Segment]), "
                "RANKX(ALL(Customers[Segment]), [Revenue]), [Revenue])",
            )
        ]
    )
    measure = _named(spec, "revenue_rank_both")
    assert measure.sql_expr == "SUM(source.Amount)"
    assert spec.parameters == []
    assert report.best["Revenue Rank Both"] == ("rule", "query's filters: grand_total")


def test_a_not_of_a_compound_condition_is_refused_with_the_reason():
    with pytest.raises(DispatchDecline, match="NOT of a compound"):
        parse_grouping(
            "IF(NOT (ISFILTERED(Orders[Region]) && ISINSCOPE(Customers[Segment])), [Units], [Revenue])"
        )


def test_a_comparison_over_a_selection_measure_is_re_offered_and_inherits_the_difference():
    spec, _ = _run(
        [
            _row(
                "Revenue By Level",
                "IF(ISINSCOPE(Customers[Segment]), [Units], [Revenue])",
            ),
            _row("Level Flag", "IF([Revenue By Level] > 0, [Units], [Revenue])"),
        ]
    )
    flag = _named(spec, "level_flag")
    assert flag.sql_expr == (
        "CASE WHEN COALESCE(MEASURE(revenue_by_level), 0) > 0 "
        "THEN MEASURE(units) ELSE MEASURE(revenue) END"
    )
    assert (
        flag.stated_difference == ""
    )  # the selection's difference is inherited, not set here
    inherit_differences({"Orders": spec})
    assert flag.stated_difference.startswith(PREFIX)
    assert "through [Revenue By Level]" in flag.stated_difference


def test_an_equality_over_a_selection_measure_is_held_not_translated():
    # DAX reads a BLANK measure as 0 in ``= 0``; the SQL form would take the other branch.
    spec, _ = _run(
        [
            _row(
                "Revenue By Level",
                "IF(ISINSCOPE(Customers[Segment]), [Units], [Revenue])",
            ),
            _row("Level Equal", "IF([Revenue By Level] = 0, [Units], [Revenue])"),
        ]
    )
    assert "level_equal" not in {m.measure_name for m in spec.measures}
    assert any(u.original_name == "Level Equal" for u in spec.untranslatable)


def test_a_condition_on_a_measure_value_is_refused_and_says_why():
    with pytest.raises(DispatchDecline, match="no query context to read"):
        parse_grouping(
            "IF(ISBLANK([Revenue]) || ISFILTERED(Orders[Region]), [Units], [Revenue])"
        )
