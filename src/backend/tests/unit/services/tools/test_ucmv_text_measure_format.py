"""A measure whose value is text gets no numeric format, and a view the warehouse refuses for it is
healed or left out of the run's definitions.

Unity Catalog refuses ``COLUMN_FORMAT_INCOMPATIBLE_WITH_COLUMN_TYPE`` when a STRING measure carries
a ``number`` format. A Power BI flag measure keeps its ``formatString`` (``0.00``) whatever it
returns, so the format was emitted and the whole view failed; the loop then still wrote it to
the definitions the deploy step reads. Made-up model and names.
"""

import json
from unittest.mock import AsyncMock

import pytest
import yaml

from src.services.tools.metric_view_utils.data_classes import TranslationResult
from src.services.tools.metric_view_utils.measure_value_type import (
    NOTE,
    boolean_valued,
    compatible_format,
    text_valued,
)
from src.services.tools.metric_view_utils.metadata_generator import MetadataGenerator
from src.services.tools.metric_view_utils.reconciliation.loop import (
    LoopResult,
    refused_views,
)
from src.services.tools.metric_view_utils.yaml_measure_render import render_dax_measures
from src.services.tools.uc_metric_view_generator_utils import reconciliation_gate
from src.services.tools.ucmv_iterative_recon import run_iterative_ucmv_generation
from src.services.tools.ucmv_recon_heal import heal_view


@pytest.mark.parametrize(
    "sql, dax",
    [
        (
            "CASE WHEN MONTH(MAX(source.d)) = MONTH(CURRENT_DATE()) THEN 'Y' ELSE 'N' END",
            "",
        ),
        (
            "(CASE WHEN SUM(source.x) > 0 THEN 'up' WHEN SUM(source.x) < 0 THEN 'down' END)",
            "",
        ),
        ("'fixed text'", ""),
        ("CONCAT('Q', CAST(MAX(source.q) AS STRING))", ""),
        ("CAST(MAX(source.q) AS STRING)", ""),
        ("MAX(source.region) || '-' || MAX(source.city)", ""),
        ("COALESCE(MAX(source.label), 'none')", ""),
        ("IF(SUM(source.x) > 0, 'Y', NULL)", ""),
        ("MEASURE(flag)", ""),
        ("", 'IF(MONTH(MAX(Sales[d])) = MONTH(TODAY()), "Y", "N")'),
        ("", 'FORMAT(SUM(Sales[x]), "0.0")'),
        ("", '"Q" & MAX(Sales[q])'),
        ("", 'SWITCH(TRUE(), [A] > 0, "up", [A] < 0, "down", "flat")'),
    ],
)
def test_text_valued(sql, dax):
    assert text_valued(sql, dax, {"flag"})


@pytest.mark.parametrize(
    "sql, dax",
    [
        ("SUM(source.x)", ""),
        ("CASE WHEN SUM(source.x) > 0 THEN SUM(source.x) ELSE 0 END", ""),
        ("CASE WHEN MAX(source.s) = 'Y' THEN 1 ELSE 0 END", ""),
        ("MEASURE(amount) / NULLIF(MEASURE(units), 0)", ""),
        ("COUNT(DISTINCT source.id) FILTER (WHERE source.kind = 'A')", ""),
        ("SUM(source.flags) & 4", ""),  # a bitwise AND in SQL, not a concatenation
        ("MEASURE(amount)", ""),
        ("", "SUM(Sales[x])"),
        ("", "IF(SUM(Sales[x]) > 0, 1, 0)"),
    ],
)
def test_not_text_valued(sql, dax):
    assert not text_valued(sql, dax, {"flag"})


@pytest.mark.parametrize(
    "sql, dax",
    [
        ("CASE WHEN MOD(FLOOR(MAX(source.yr)), 4) = 0 THEN TRUE ELSE FALSE END", ""),
        ("CASE WHEN SUM(source.x) > 0 THEN true ELSE false END", ""),
        ("IF(SUM(source.x) > 0, TRUE, FALSE)", ""),
        ("TRUE", ""),
        ("", "IF(SUM(Sales[x]) > 0, TRUE, FALSE)"),
        ("", "SWITCH(TRUE(), [A] > 0, TRUE(), FALSE())"),
    ],
)
def test_boolean_valued(sql, dax):
    assert boolean_valued(sql, dax)
    assert compatible_format({"type": "number"}, sql, dax) == (None, True)


@pytest.mark.parametrize(
    "sql, dax",
    [
        ("CASE WHEN SUM(source.x) > 0 THEN 1 ELSE 0 END", ""),
        ("SUM(source.x)", ""),
        ("MAX(source.flag)", ""),
        ("", "IF(SUM(Sales[x]) > 0, 1, 0)"),
        ("", "IF(SUM(Sales[x]) > 0, TRUE, 1)"),
    ],
)
def test_not_boolean_valued(sql, dax):
    assert not boolean_valued(sql, dax)
    fmt = {"type": "number"}
    assert compatible_format(fmt, sql, dax) == (fmt, False)


def test_a_boolean_measure_gets_no_number_format_when_its_source_format_is_numeric():
    lines = ["measures:"]
    render_dax_measures(
        lines,
        [
            _measure(
                "is_leap_year",
                "Is Leap Year",
                "CASE WHEN MOD(FLOOR(MAX(source.yr)), 4) = 0 THEN TRUE ELSE FALSE END",
                "IF(MOD(MAX(Calendar[Year]), 4) = 0, TRUE, FALSE)",
            )
        ],
        {},
        MetadataGenerator(pbi_format_strings={"Is Leap Year": "0"}),
        "_bp",
        None,
    )
    measure = yaml.safe_load("\n".join(lines))["measures"][0]
    assert measure["name"] == "is_leap_year"
    assert "format" not in measure
    assert "no display format" in measure["comment"]


TMDL_FORMATS = {"Amount": "#,0.00", "Big Order Flag": "0.00", "Flag Label": "0"}


def _measure(name, original, sql, dax):
    return TranslationResult(
        measure_name=name,
        original_name=original,
        sql_expr=sql,
        is_translatable=True,
        skip_reason="",
        dax_expression=dax,
        confidence="high",
        category="llm_translated",
    )


def _rendered() -> dict:
    """The DAX-translated measures as the YAML holds them, with Power BI's format strings."""
    measures = [
        _measure("amount", "Amount", "SUM(source.amount)", "SUM(Sales[amount])"),
        # What the LLM wrote for IF(SUM(Sales[amount]) > 100, "Y", "N").
        _measure(
            "big_order_flag",
            "Big Order Flag",
            "CASE WHEN SUM(source.amount) > 100 THEN 'Y' ELSE 'N' END",
            'IF(SUM(Sales[amount]) > 100, "Y", "N")',
        ),
        # Text through MEASURE() of a text measure.
        _measure(
            "flag_label", "Flag Label", "MEASURE(big_order_flag)", "[Big Order Flag]"
        ),
    ]
    lines = ["measures:"]
    render_dax_measures(
        lines,
        measures,
        {},
        MetadataGenerator(pbi_format_strings=TMDL_FORMATS),
        "_bp",
        None,
    )
    return {m["name"]: m for m in yaml.safe_load("\n".join(lines))["measures"]}


def test_a_text_measure_gets_no_number_format_and_says_so():
    measures = _rendered()
    for name in ("big_order_flag", "flag_label"):
        assert "format" not in measures[name], name
        assert NOTE.strip(" ·") in measures[name]["comment"], name
    # A number keeps the Power BI format.
    assert measures["amount"]["format"]["type"] == "number"
    assert NOTE.strip(" ·") not in measures["amount"]["comment"]


FLAG_VIEW = """version: '1.1'
source: cat.sch.sales
dimensions:
  - name: region
    expr: source.region
measures:
  - name: amount
    expr: SUM(source.amount)
    format:
      type: number
  - name: same_month_flag
    expr: CASE WHEN MONTH(MAX(source.d)) = MONTH(CURRENT_DATE()) THEN 'Y' ELSE 'N' END
    format:
      type: number
      decimal_places:
        type: max
        places: 2
"""
FORMAT_ERROR = (
    "error: [COLUMN_FORMAT_INCOMPATIBLE_WITH_COLUMN_TYPE] Column 'same_month_flag' has numeric "
    "format which is incompatible with column type STRING. SQLSTATE: 42K09"
)


def test_the_heal_drops_the_format_the_warehouse_names_and_keeps_the_measure():
    text, removed = heal_view(FLAG_VIEW, FORMAT_ERROR)
    measures = {m["name"]: m for m in yaml.safe_load(text)["measures"]}
    assert set(measures) == {"amount", "same_month_flag"}
    assert "format" not in measures["same_month_flag"]
    assert measures["amount"]["format"] == {"type": "number"}
    assert removed == ["format of measure same_month_flag (the value is not a number)"]
    # Nothing to drop when the named column has no format.
    assert heal_view(text, FORMAT_ERROR) == (None, [])


class _Generator:
    def __init__(self, views):
        self.views = views

    def _run(self, **kwargs):
        return json.dumps({"yaml": dict(self.views)})


class _Deployer:
    """Refuses a numeric format on the flag; refuses the view ``Broken`` always."""

    def _run(self, yaml_specs_json, **kwargs):
        results = {}
        for key, text in json.loads(yaml_specs_json).items():
            spec = yaml.safe_load(text)
            flag = next(
                (
                    m
                    for m in spec.get("measures") or []
                    if m["name"] == "same_month_flag"
                ),
                None,
            )
            if key == "Broken":
                results[key] = {"status": "error", "message": "[INTERNAL_ERROR] boom"}
            elif flag is not None and "format" in flag:
                results[key] = {"status": "error", "message": FORMAT_ERROR[7:]}
            else:
                results[key] = {"status": "deployed"}
        return json.dumps({"deployment_results": results})


class _Reconciler:
    def _run(self, **kwargs):
        return json.dumps({"views": {}, "overall": {"cells_total": 0}})


def _loop(views) -> dict:
    return run_iterative_ucmv_generation(
        generator=_Generator(views),
        deployer=_Deployer(),
        reconciler=_Reconciler(),
        gen_kwargs={"dataset_id": "ds", "workspace_id": "ws"},
        deploy_kwargs={"catalog": "c", "schema_name": "s", "warehouse_id": "wh"},
        max_cycles=1,
    )


BROKEN_VIEW = "version: '1.1'\nsource: cat.sch.other\nmeasures:\n  - name: n\n    expr: COUNT(*)\n"


def test_the_loop_answer_holds_the_healed_view_and_refuses_the_unhealed_one():
    out = _loop({"Flags": FLAG_VIEW, "Broken": BROKEN_VIEW})
    healed = yaml.safe_load(out["yaml"]["Flags"])
    flag = next(m for m in healed["measures"] if m["name"] == "same_month_flag")
    assert "format" not in flag
    # The view the warehouse refused and no heal could fix is not a definition of the run.
    assert "Broken" not in out["yaml"]
    assert "INTERNAL_ERROR" in out["deploy_refused"]["Broken"]["error"]
    assert out["deploy_refused"]["Broken"]["yaml"] == BROKEN_VIEW
    assert any(
        "1 metric view(s) refused" in w and "Broken" in w for w in out["warnings"]
    )
    # The review list still names its measure, as not deployed.
    broken = [
        line for line in out["review_csv"].splitlines() if line.startswith("Broken,")
    ]
    assert broken and "not_deployed" in broken[0] and ",n," in broken[0]


def test_a_loop_that_deployed_nothing_keeps_its_yaml_to_fix():
    result = LoopResult(
        final_yaml={"v": "x"},
        stop_reason="deploy_failed",
        final_failures={"v": "error"},
    )
    assert refused_views(result) == {}


def test_a_view_compared_in_its_best_cycle_is_not_refused():
    result = LoopResult(
        final_yaml={"v": "x", "w": "y", "source_layer:t": "z"},
        stop_reason="max_cycles",
        final_failures={"v": "error: a", "w": "error: b", "source_layer:t": "c"},
        best_by_view={"v": {"cycle": 1}},
    )
    assert refused_views(result) == {"w": "error: b"}


def test_the_stored_definitions_leave_the_refused_view_empty():
    class _Tool:
        def __init__(self):
            self._save_dax_to_conversion_history = AsyncMock()

    tool = _Tool()
    loop_out = {
        "yaml": {"Flags": "version: 1.1\n"},
        "deploy_refused": {"Broken": {"error": "error: boom", "yaml": BROKEN_VIEW}},
    }
    reconciliation_gate.store_final_definitions(tool, loop_out, {}.get)
    kwargs = vars(tool._save_dax_to_conversion_history.await_args.args[0])
    # An empty definition in the newest row removes the earlier rows' one from the run's files.
    assert kwargs["yaml_output"] == {"Flags": "version: 1.1\n", "Broken": ""}
