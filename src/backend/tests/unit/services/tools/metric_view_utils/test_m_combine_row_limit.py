"""A Table.Combine whose members keep only their first N rows (a row-limit parameter that has a
value) is read with all rows, and every measure on the table is an APPROXIMATION; with
``approximations: off`` the table stays without a source and gives the exact reason. The
members come from Fabric TMDL, where Power Query is written between three backticks.
Made-up model: a planning table over an actuals query and a budget query."""

import base64
from types import SimpleNamespace

import pytest

from src.services.powerbi.pipeline_config import parse_tmdl_expressions
from src.services.tools.metric_view_utils.approximations import inherit
from src.services.tools.metric_view_utils.m_combine import read_combined_table
from src.services.tools.metric_view_utils.mquery_handoff import build_ucmv_mquery
from src.services.tools.metric_view_utils.mquery_parser import MQueryParser
from src.services.tools.metric_view_utils.source_approximation import (
    apply_option,
    label_measures,
)

from .test_m_combine import ACTUALS, BUDGET, COLUMNS, PLANNING, _generate

FENCE = "`" * 3
LABEL = (
    "the model limits each source query to the first 1000 rows (RowLimit = 1000); "
    "the view reads all rows; equal to Power BI only where RowLimit is not set"
)


def _fenced(name: str, m: str) -> str:
    body = "\n".join("\t\t" + line for line in m.split("\n"))
    return (
        f"expression {name} = {FENCE}\n{body}\n\t\t{FENCE}\n"
        "\tlineageTag: 0f0f0f0f-0000-0000-0000-00000000000a\n"
        "\tqueryGroup: Staging\n\n"
    )


def _tmdl_expressions(row_limit: str = "1000") -> dict[str, str]:
    text = (
        _fenced("actuals_query", ACTUALS)
        + _fenced("'budget query'", BUDGET)
        + f'expression RowLimit = {row_limit} meta [IsParameterQuery=true, Type="Number", '
        "IsParameterQueryRequired=true]\n\tlineageTag: 0f0f0f0f-0000-0000-0000-00000000000b\n\n"
        "expression Mesh = let Source = Databricks.Catalogs(\"example.com\", \"/sql/1.0/x\", []) in Source\n"
    )
    part = {
        "path": "definition/expressions.tmdl",
        "payload": base64.b64encode(text.encode()).decode(),
    }
    return parse_tmdl_expressions([part])


def _entries(expressions, warnings=None):
    admin = {"Planning": {"mquery_expression": PLANNING, "columns": COLUMNS}}
    return build_ucmv_mquery(admin, expressions, warnings)


class TestRead:
    def test_tmdl_members_compile_and_the_row_limit_value_is_read(self):
        exprs = _tmdl_expressions()
        assert exprs["RowLimit"].startswith("1000 meta")
        read = read_combined_table(PLANNING, exprs, COLUMNS)
        assert read is not None and read.sql is not None, read and read.reason
        assert "LIMIT" not in read.sql.upper()
        assert [member for member, _ in read.row_limits] == ["actuals_query"]
        assert read.approximation == LABEL
        assert read.exact_reason == (
            "Table.Combine member actuals_query: step 'Kept First Rows' (Table.FirstN) "
            "keeps only the rows that come first (RowLimit = 1000)"
        )

    def test_with_the_parameter_unset_the_read_is_exact(self):
        read = read_combined_table(PLANNING, _tmdl_expressions("null"), COLUMNS)
        assert read is not None and read.sql is not None
        assert read.row_limits == () and read.approximation == ""


class TestHandoff:
    def test_the_entry_carries_the_label_and_the_exact_reason(self):
        warnings: list[str] = []
        entry = _entries(_tmdl_expressions(), warnings)[0]
        assert entry["whole_source"] is True
        assert entry["source_approximation"] == LABEL
        assert entry["exact_refusal"].startswith(
            "its Table.Combine of actuals_query, budget query is not reproduced: "
            "Table.Combine member actuals_query: step 'Kept First Rows' (Table.FirstN)"
        )
        assert f"APPROXIMATION: {LABEL}" in warnings[0]
        info = MQueryParser().parse_json(_entries(_tmdl_expressions()))["Planning"]
        assert info.source_approximation == LABEL and info.source_refusal == ""

    def test_with_the_option_off_the_entry_is_the_refusal(self):
        entries = _entries(_tmdl_expressions())
        assert apply_option(entries, {"approximations": "label"}) == entries
        off = apply_option(entries, {"approximations": "off"})[0]
        assert "whole_source" not in off and off["transpiled_sql"].startswith("let")
        info = MQueryParser().parse_json([off])["Planning"]
        assert info.source_refusal == entries[0]["exact_refusal"]
        assert info.source_approximation == ""


@pytest.fixture(scope="module")
def labelled():
    return _generate(_entries(_tmdl_expressions()), {})


class TestDecisionOrder:
    """exact if the limit does not bind -> a declared value -> an approximation."""

    def _one(self, config):
        return apply_option(_entries(_tmdl_expressions()), config)[0]

    def test_a_limit_that_does_not_bind_is_exact(self):
        entry = self._one({"source_row_counts": {"actuals_query": 1000}})
        assert entry["whole_source"] is True
        assert "source_approximation" not in entry
        assert "source_stated_difference" not in entry
        # Exact with the option off too: nothing is approximated.
        off = apply_option(
            _entries(_tmdl_expressions()),
            {"approximations": "off", "source_row_counts": {"actuals_query": 12}},
        )[0]
        assert off["whole_source"] is True and "source_refusal" not in off

    def test_a_limit_that_binds_stays_an_approximation(self):
        entry = self._one({"source_row_counts": {"actuals_query": 1001, "budget query": 5}})
        assert entry["source_approximation"] == LABEL

    def test_a_declared_null_value_is_exact_with_a_stated_difference(self):
        for config in (
            {"m_parameter_values": {"RowLimit": None}},
            {"m_parameter_values": {"RowLimit": 0}, "approximations": "off"},
        ):
            entry = self._one(config)
            assert "source_approximation" not in entry and entry["whole_source"] is True
            assert entry["source_stated_difference"] == (
                "equal to Power BI where RowLimit is not set, the value declared in "
                "m_parameter_values; this copy of the model has RowLimit = 1000 and keeps "
                "only the first rows"
            )

    def test_a_declared_positive_value_is_a_limit_checked_with_that_value(self):
        binding = self._one({"m_parameter_values": {"RowLimit": 50}})
        assert binding["source_approximation"].startswith(
            "the model limits each source query to the first 50 rows (RowLimit = 50)"
        )
        loose = self._one(
            {"m_parameter_values": {"RowLimit": 5000}, "source_row_counts": {"actuals_query": 4000}}
        )
        assert "source_approximation" not in loose and "source_stated_difference" not in loose


class TestLabels:
    def _specs(self):
        def m(name, dax):
            # The fields a real TranslationResult always has (inherit reads MEASURE() refs).
            return SimpleNamespace(
                measure_name=name.lower().replace(" ", "_"), original_name=name,
                sql_expr=None, dax_expression=dax, helper_of=None,
                approximation="", stated_difference="",
            )

        planning = SimpleNamespace(
            fact_table_key="Planning",
            measures=[m("Plan Total", "SUM(Planning[amount])")],
        )
        sales = SimpleNamespace(
            fact_table_key="Sales",
            measures=[
                m("Cover", "DIVIDE(SUM(Sales[v]), [Plan Total])"),
                m("Direct", "SUM('Planning'[amount]) - SUM(Sales[v])"),
                m("Own", "SUM(Sales[v])"),
            ],
        )
        return {"Planning": planning, "Sales": sales}

    def test_the_label_reaches_readers_of_the_table_and_dependents(self):
        specs = self._specs()
        tables = {"Planning": SimpleNamespace(source_approximation=LABEL)}
        assert label_measures(specs, tables) == ["Planning", "Sales"]
        inherit(specs)
        got = {m.original_name: m.approximation for s in specs.values() for m in s.measures}
        assert got["Plan Total"] == LABEL and got["Direct"] == LABEL
        assert got["Cover"] == f"through [Plan Total]: {LABEL}"
        assert got["Own"] == ""

    def test_a_declared_value_is_a_stated_difference_not_a_label(self):
        specs = self._specs()
        tables = {"Planning": SimpleNamespace(source_stated_difference="declared")}
        label_measures(specs, tables)
        plan = specs["Planning"].measures[0]
        assert plan.stated_difference == "declared" and plan.approximation == ""


class TestGenerator:
    def test_the_table_gets_a_source_and_its_measures_are_approximations(self, labelled):
        assert labelled["stats"]["Planning"]["translated"] == 3
        yaml = labelled["yaml"]["Planning"]
        assert "UNION ALL" in yaml
        assert f"APPROXIMATION: {LABEL}" in yaml
        listed = labelled["limitations"]["approximations"]
        names = {row["original_name"] for row in listed["measures"]}
        assert {"Plan Total", "Plan Actual"} <= names
        assert all(row["approximation"] == LABEL for row in listed["measures"])
        assert listed["by_source"].get("source") == listed["count"]

    def test_with_the_option_off_the_table_stays_a_gap_with_the_reason(self):
        answer = _generate(_entries(_tmdl_expressions()), {"approximations": "off"})
        assert "Planning" not in (answer.get("yaml") or {})
        assert "approximations" not in (answer.get("limitations") or {})
        reasons = " ".join(
            str(item.get("skip_reason") or "") for item in answer["untranslatable_items"]
        )
        assert "step 'Kept First Rows' (Table.FirstN) keeps only the rows" in reasons
        assert "RowLimit = 1000" in reasons

    def test_a_declared_value_gives_exact_measures_with_the_stated_difference(self):
        answer = _generate(
            _entries(_tmdl_expressions()), {"m_parameter_values": {"RowLimit": None}}
        )
        assert answer["stats"]["Planning"]["translated"] == 3
        assert not (answer.get("limitations") or {}).get("approximations", {}).get("count")
        assert "stated difference: equal to Power BI where RowLimit is not set" in (
            answer["yaml"]["Planning"]
        )
