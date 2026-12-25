"""A selection measure homed on its main fact for approximation is placed there, labelled.

With ``multi_fact_views: off`` and ``approximation_scope: all`` a measure over several facts is
homed on its main fact (``approximation_homes``). The selection route used to refuse every such
measure ("a view reads one fact"), so none reached a view. Now (``slicer_homed``):

* the CASE over the parameter keeps the main fact's branches, and another fact's branch is NULL,
  with an approximation naming the fact left out;
* a dropped branch that is the measure's essence (the default's branch, or every branch) builds
  no CASE: only a translation whose approximation names the fact is kept;
* a measure that was not homed keeps the cross-fact refusal.
"""

from __future__ import annotations

import json
import re
from unittest.mock import patch

from src.services.tools.metric_view_utils import dax_llm_endpoint
from src.services.tools.metric_view_utils.approximation_homes import slicer_kwargs
from src.services.tools.metric_view_utils.data_classes import (
    MetricViewSpec,
    TableInfo,
    TranslationResult,
)
from src.services.tools.metric_view_utils.dax_translator import DaxTranslator
from src.services.tools.metric_view_utils.mquery_parser import MQueryParser
from src.services.tools.metric_view_utils.pipeline import MetricViewPipeline
from src.services.tools.metric_view_utils.slicer_homed import unlabelled
from src.services.tools.metric_view_utils.slicer_parameters import (
    SlicerReport,
    SlicerScope,
    connected_tables,
    finish_view,
    plan_view,
)

RELATIONSHIPS = [
    {"from_table": fact, "to_table": "Dim_Calendar"}
    for fact in ("Fact_Orders", "Fact_Returns")
]
FACTS = {"Fact_Orders", "Fact_Returns"}


def _row(name: str, dax: str, home: str) -> dict:
    return {
        "measure_name": name,
        "original_name": name,
        "dax_expression": dax,
        "proposed_allocation": home,
    }


BASE = [
    _row("Order Amount", "SUM(Fact_Orders[amount])", "Fact_Orders"),
    _row("Order Qty", "SUM(Fact_Orders[qty])", "Fact_Orders"),
    _row("Return Amount", "SUM(Fact_Returns[amount])", "Fact_Returns"),
]


def _picker(
    name: str, default: str = "Orders", returns: str = "[Return Amount]"
) -> dict:
    return _row(
        name,
        f'SWITCH(SELECTEDVALUE(Picker[Kind], "{default}"), "Orders", [Order Amount], '
        f'"Quantity", [Order Qty], "Returns", {returns})',
        "Fact_Orders",
    )


def _run(rows, homed, extra_translations=()):
    translator = DaxTranslator({})
    translator.set_model_relationships(RELATIONSHIPS)
    translator.set_fact_joins([])
    view_rows = [r for r in rows if r["proposed_allocation"] == "Fact_Orders"]
    plan = plan_view(
        "Fact_Orders",
        view_rows,
        rows,
        SlicerScope(
            connected=connected_tables(RELATIONSHIPS),
            taken_names=set(),
            llm_enabled=True,
            trivial_only=False,
            fact_keys=FACTS,
            homed=homed,
        ),
    )
    spec = MetricViewSpec(
        fact_table_key="Fact_Orders",
        source_table="cat.sch.fact_orders",
        view_name="fact_orders_view",
        comment="",
        joins=[],
        dimensions=[],
        measures=[],
        untranslatable=[],
        fact_columns=["amount", "qty"],
    )
    for row in plan.process_rows:
        result = translator.translate(row, "Fact_Orders")
        (spec.measures if result.is_translatable else spec.untranslatable).append(
            result
        )
    for measure in extra_translations:
        spec.untranslatable[:] = [
            u for u in spec.untranslatable if u.original_name != measure.original_name
        ]
        spec.measures.append(measure)
    report = SlicerReport()
    finish_view(plan, spec, translator, report)
    return plan, spec


def _placed(spec, name):
    return [m for m in spec.measures if m.original_name == name and m.sql_expr]


def _reason(spec, name):
    return " | ".join(
        u.skip_reason for u in spec.untranslatable if u.original_name == name
    )


def test_homed_selection_keeps_the_main_facts_branches_and_names_the_fact_left_out():
    rows = [*BASE, _picker("Picker")]
    _, spec = _run(rows, {"Picker": ["Fact_Returns"]})
    [measure] = _placed(spec, "Picker")
    sql = measure.sql_expr
    assert sql.startswith("CASE ")
    assert "WHEN 'Orders' THEN" in sql and "WHEN 'Returns' THEN NULL" in sql
    # The main fact's branches are translated on its own columns; nothing reads the other fact.
    assert "fact_returns" not in sql.lower()
    assert "Fact_Returns" in measure.approximation
    assert "is not included" in measure.approximation
    assert "'Returns'" in measure.approximation


def test_the_same_measure_not_homed_is_still_declined():
    rows = [*BASE, _picker("Picker")]
    plan, spec = _run(rows, {})
    assert not _placed(spec, "Picker")
    assert "Picker" in plan.cross_fact
    assert "a view reads one fact" in _reason(spec, "Picker")


def test_a_branch_of_a_fact_the_measure_was_not_homed_from_is_declined():
    """Homed away from Fact_Returns only: a third fact's branch is no part to leave out."""
    rows = [
        *BASE,
        _row("Stock Amount", "SUM(Fact_Stock[amount])", "Fact_Stock"),
        _picker("Picker", returns="[Stock Amount]"),
    ]
    translator_facts = FACTS | {"Fact_Stock"}
    plan = plan_view(
        "Fact_Orders",
        [r for r in rows if r["proposed_allocation"] == "Fact_Orders"],
        rows,
        SlicerScope(
            connected=connected_tables(RELATIONSHIPS),
            taken_names=set(),
            llm_enabled=True,
            trivial_only=False,
            fact_keys=translator_facts,
            homed={"Picker": ["Fact_Returns"]},
        ),
    )
    assert "Picker" in plan.cross_fact


def test_the_defaults_branch_on_another_fact_builds_no_case():
    """The default selects the Returns branch: without it a plain query is NULL, not the
    measure. No CASE; with no labelled translation the measure is a gap with that reason.
    """
    rows = [*BASE, _picker("Picker", default="Returns")]
    _, spec = _run(rows, {"Picker": ["Fact_Returns"]})
    assert not _placed(spec, "Picker")
    assert "the default 'Returns' selects reads Fact_Returns" in _reason(spec, "Picker")


def test_an_essence_branch_keeps_only_a_labelled_translation():
    rows = [*BASE, _picker("Picker", default="Returns")]

    def translation(text: str) -> TranslationResult:
        return TranslationResult(
            measure_name="picker",
            original_name="Picker",
            sql_expr="CASE __sel_picker_kind WHEN 'Orders' THEN SUM(source.amount) END",
            is_translatable=True,
            skip_reason="",
            dax_expression="",
            confidence="medium",
            category="llm_translated",
            approximation=text,
        )

    _, unlabelled_spec = _run(rows, {"Picker": ["Fact_Returns"]}, [translation("")])
    assert not _placed(unlabelled_spec, "Picker")
    assert "not an approximation" in _reason(unlabelled_spec, "Picker")

    labelled = translation("the part from Fact_Returns is not included")
    _, spec = _run(rows, {"Picker": ["Fact_Returns"]}, [labelled])
    [kept] = _placed(spec, "Picker")
    assert "picker_kind" in kept.sql_expr
    assert kept.approximation == "the part from Fact_Returns is not included"


def test_unlabelled_names_each_missing_fact():
    measure = TranslationResult(
        "m",
        "M",
        "SUM(source.a)",
        True,
        "",
        "",
        "medium",
        "llm_translated",
        approximation="the part from Fact_A is not included",
    )
    assert unlabelled(measure, ["Fact_A"]) == ""
    assert "Fact_B" in unlabelled(measure, ["Fact_A", "Fact_B"])
    assert unlabelled(measure, []) == ""


def test_slicer_kwargs_carry_the_homed_measures_of_the_view():
    info = TableInfo("Fact_Orders", "cat.sch.f", [], [], [], True, "")
    info.approximation_homes = {"Picker": ["Fact_Returns"]}

    class _Pipeline:
        mquery_tables = {"Fact_Orders": info}
        multi_fact_groups: dict = {}
        all_specs: dict = {}

    assert slicer_kwargs(_Pipeline(), "Fact_Orders") == {
        "homed": {"Picker": ["Fact_Returns"]}
    }
    assert slicer_kwargs(_Pipeline(), "Other") == {}


# ── Through the pipeline: homed by approximation_homes, placed by the selection route ──


async def _decline_all(prompt, system_prompt, model, max_tokens=2000):
    names = re.findall(r"name: (.+)", prompt)
    return {
        "content": json.dumps(
            [
                {
                    "measure_name": n,
                    "success": False,
                    "dax_class": "unsupported",
                    "error": "no",
                }
                for n in names
            ]
        )
    }


def _pipeline_run(config):
    mquery = [
        {
            "table_name": "Ship",
            "validation_passed": "Yes",
            "transpiled_sql": "SELECT region, SUM(units) AS units FROM cat.sch.ship GROUP BY region",
        },
        {
            "table_name": "Returns",
            "validation_passed": "Yes",
            "transpiled_sql": "SELECT region, SUM(qty) AS qty FROM cat.sch.ret GROUP BY region",
        },
    ]
    rows = [
        ("Units", "SUM(Ship[units])", "Ship"),
        ("Qty", "SUM(Returns[qty])", "Returns"),
        (
            "Pick",
            # Reads Ship's column itself, so Ship is its main fact (approximation_homes).
            'SWITCH(SELECTEDVALUE(Picker[Kind], "Ship"), "Ship", SUM(Ship[units]), '
            '"Returns", [Qty])',
            "Measures",
        ),
    ]
    pipeline = MetricViewPipeline(
        mapping=[
            {
                "measure_name": n,
                "original_name": n,
                "dax_expression": d,
                "proposed_allocation": t,
            }
            for n, d, t in rows
        ],
        mquery_tables=MQueryParser().parse_json(mquery),
        config={"selection_measures": "parameter", **config},
        llm_config={"use_llm_fallback": True},
        relationships=[
            {"from_table": "Ship", "to_table": "Region"},
            {"from_table": "Returns", "to_table": "Region"},
        ],
    )
    with patch.object(dax_llm_endpoint, "call_llm", _decline_all):
        specs = pipeline.run()
    return specs, pipeline


def test_a_homed_selection_measure_reaches_its_main_facts_view_labelled():
    specs, pipeline = _pipeline_run({})
    assert pipeline._limitations.get("approximation_homes") == ["Pick"]
    placed = {m.original_name: m for m in specs["Ship"].measures}
    assert "Pick" in placed, [u.skip_reason for u in specs["Ship"].untranslatable]
    pick = placed["Pick"]
    assert "WHEN 'Returns' THEN NULL" in pick.sql_expr
    assert "the part from Returns is not included" in pick.approximation
    assert "Pick" not in {m.original_name for m in specs["Returns"].measures}
