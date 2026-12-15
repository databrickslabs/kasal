"""The names and numbers an LLM translation may write (``llm_answer_checks.py``).

Synthetic tables and DAX. The pipeline tests use a fake model endpoint (the pattern of
``test_llm_answers_same_treatment.py``).
"""

from __future__ import annotations

import json
import re
from unittest.mock import patch

import pytest

from src.services.tools.metric_view_utils import dax_llm_fallback
from src.services.tools.metric_view_utils import llm_answer_checks as checks
from src.services.tools.metric_view_utils.llm_answer_checks import KnownNames
from src.services.tools.metric_view_utils.mquery_parser import MQueryParser
from src.services.tools.metric_view_utils.pipeline import MetricViewPipeline

KNOWN = KnownNames(
    fact=("OrderId", "Status", "Deal Stage", "Value"),
    joins={"owners": ("OwnerId", "Owner"), "calendar": None},
    names=frozenset({"revenue_won", "what_if_uplift"}),
)
DAX = 'CALCULATE(SUM(Deals[Value]), Deals[Status] = "Open")'


# ---- the columns of a table --------------------------------------------------------------


def test_a_plain_select_gives_its_columns_with_both_sides_of_an_alias():
    sql = "SELECT OrderId, `Deal Stage`, net AS `Net Value`, SUM(qty) AS quantity FROM c.s.t GROUP BY 1"
    assert checks.select_columns(sql) == [
        "OrderId", "Deal Stage", "net", "Net Value", "qty", "quantity",
    ]


@pytest.mark.parametrize(
    "sql",
    ["SELECT * FROM c.s.t", "SELECT t.*, 1 AS one FROM c.s.t", "let Source = Sql.Database() in Source", ""],
)
def test_a_list_that_cannot_be_known_is_none(sql):
    assert checks.select_columns(sql) is None


def test_count_star_is_not_every_column_and_a_query_in_the_list_is_not_read():
    assert checks.select_columns("SELECT region, COUNT(*) AS n FROM c.s.t GROUP BY region") == ["region", "n"]
    assert checks.select_columns("SELECT a, (SELECT MAX(x) FROM c.s.u) AS top FROM c.s.t") is None
    assert checks.select_columns("SELECT date, year FROM c.s.calendar") == ["date", "year"]


def test_real_view_columns_win_over_the_parsed_ones():
    table = MQueryParser().parse_json(
        [{"table_name": "Deals", "transpiled_sql": "SELECT a, b FROM c.s.t", "validation_passed": "Yes"}]
    )["Deals"]
    assert checks.table_columns(table) == ["a", "b"]
    assert checks.table_columns(table, ["x", "y"]) == ["x", "y"]
    assert checks.table_columns(None) is None


def test_the_column_line_writes_a_name_with_a_space_in_backticks():
    line = checks.column_line(["Status", "Deal Stage"])
    assert line.endswith("Status, `Deal Stage`")
    assert checks.column_line(None) == "" and checks.column_line([]) == ""


# ---- a name that is not in the view ------------------------------------------------------


@pytest.mark.parametrize(
    ("sql", "named"),
    [
        ("SUM(source.Value) FILTER (WHERE LEFT(deal_stage, 1) = '2')", "deal_stage"),
        ("SUM(source.deal_stage)", "source.deal_stage"),
        ("SUM(source.Value) FILTER (WHERE owners.Region = 'N')", "owners.region"),
        ("SUM(deals.Value)", "deals.value"),
    ],
)
def test_an_unknown_name_is_refused_and_named(sql, named):
    reason = checks.identifier_violation(DAX, sql, KNOWN)
    assert reason is not None and named in reason


def test_the_reason_points_at_the_real_column_when_only_the_spelling_differs():
    reason = checks.identifier_violation(DAX, "MAX(deal_stage)", KNOWN)
    assert reason is not None and "(the column is `Deal Stage`)" in reason


@pytest.mark.parametrize(
    "sql",
    [
        "SUM(source.Value) FILTER (WHERE source.Status = 'Open' AND source.`Deal Stage` >= '2')",
        "SUM(Value) FILTER (WHERE status IN ('Open', 'deal_stage'))",
        "SUM(CASE WHEN `Deal Stage` IS NOT NULL THEN CAST(Value AS DECIMAL(18, 2)) ELSE 0 END)",
        "MEASURE(revenue_won) / NULLIF(MEASURE(unknown_measure), 0)",
        "COUNT(DISTINCT owners.Owner) + COUNT(calendar.anything)",
        "SUM(source.Value) * what_if_uplift",
        "SUM(source.Value) FILTER (WHERE source.OrderId BETWEEN 1 AND 9 AND Status LIKE 'O%')",
        "MAX(DATE_TRUNC('MONTH', CURRENT_DATE)) + INTERVAL 1 MONTH",
        "SUM(source.Value) OVER (PARTITION BY Status ORDER BY OrderId ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)",
        "EXTRACT(YEAR FROM MAX(TRY_CAST(source.Status AS DATE)))",
    ],
)
def test_what_the_view_has_and_what_sql_is_made_of_pass(sql):
    assert checks.identifier_violation(DAX, sql, KNOWN) is None


def test_a_column_the_dax_names_is_allowed_whatever_the_parsed_list_says():
    dax = "SUM(Deals[Computed Margin])"
    assert checks.identifier_violation(dax, "SUM(source.`Computed Margin`)", KNOWN) is None


def test_unknown_columns_are_not_checked():
    assert checks.identifier_violation(DAX, "SUM(source.anything) + SUM(other)", None) is None
    no_fact = KnownNames(fact=None, joins={"owners": ("Owner",)})
    assert checks.identifier_violation(DAX, "SUM(source.anything) + SUM(other)", no_fact) is None
    # A join whose columns are known is still checked.
    assert "owners.nope" in (checks.identifier_violation(DAX, "MAX(owners.nope)", no_fact) or "")


def test_known_names_matches_a_join_to_its_table_by_name():
    tables = MQueryParser().parse_json(
        [
            {"table_name": "Deals", "transpiled_sql": "SELECT Id, `Deal Stage` FROM c.s.d", "validation_passed": "Yes"},
            {"table_name": "Owners", "transpiled_sql": "SELECT Id, Owner FROM c.s.o", "validation_passed": "Yes"},
            {"table_name": "Wide", "transpiled_sql": "SELECT * FROM c.s.w", "validation_passed": "Yes"},
        ]
    )
    known = checks.known_names(
        "Deals", [{"name": "owners"}, {"name": "wide"}, {"name": "elsewhere"}], tables, {}, ["M1"]
    )
    assert known.fact == ("Id", "Deal Stage")
    assert known.joins == {"owners": ("Id", "Owner"), "wide": None, "elsewhere": None}
    assert known.names == frozenset({"m1"})


# ---- a number for a measure that is not one ----------------------------------------------


@pytest.mark.parametrize("sql", ["0.0091", "(25) / 100", " 1 "])
def test_a_constant_for_a_dax_that_reads_something_is_refused(sql):
    assert checks.constant_violation("SELECTEDVALUE(P[p]) / 100", sql) is not None
    assert checks.constant_violation("[Sales] * 2", sql) is not None


def test_a_constant_for_a_constant_dax_and_a_real_expression_pass():
    assert checks.constant_violation("25 / 100", "0.25") is None
    assert checks.constant_violation("[Sales] * 2", "MEASURE(sales) * 2") is None
    assert checks.constant_violation("[Sales]", "") is None


# ---- through the pipeline ----------------------------------------------------------------

_MQUERY = [
    {
        "table_name": "Deals",
        "transpiled_sql": "SELECT DealId, Status, `Deal Stage`, Value FROM cat.sch.deals",
        "validation_passed": "Yes",
    }
]
_WON = ("Won", 'CALCULATE(SUMX(Deals, Deals[Value]), FILTER(Deals, Deals[Status] = "Won"))')
_PIPE = (
    "In Pipeline",
    'CALCULATE(SUMX(Deals, Deals[Value]), FILTER(Deals, Deals[Status] = "Open" '
    "&& VALUE(LEFT(Deals[Deal Stage], 1)) >= 2))",
)
_TOTAL = ("Outlook", "[Won] + [In Pipeline]")


class _Endpoint:
    def __init__(self, answers: dict[str, str]):
        self.answers = answers
        self.prompts: list[str] = []

    async def __call__(self, prompt, system_prompt, model, max_tokens=2000):
        self.prompts.append(prompt)
        body = [
            {"measure_name": name, "success": name in self.answers, "sql_expr": self.answers.get(name),
             "confidence": "high", "error": None if name in self.answers else "not for this test"}
            for name in re.findall(r"name: (.+)", prompt)
        ]
        return {"content": json.dumps(body), "usage": {}}


def _run(answers: dict[str, str]):
    mapping = [
        {"measure_name": n, "original_name": n, "dax_expression": d, "proposed_allocation": "Deals"}
        for n, d in (_WON, _PIPE, _TOTAL)
    ]
    endpoint = _Endpoint(answers)
    pipeline = MetricViewPipeline(
        mapping=mapping,
        mquery_tables=MQueryParser().parse_json(_MQUERY),
        config={},
        llm_config={"use_llm_fallback": True, "translation_mode": "regex_first"},
    )
    with patch.object(dax_llm_fallback, "_call_llm", endpoint):
        spec = pipeline.run()["Deals"]
    return {m.original_name: m for m in [*spec.measures, *spec.untranslatable]}, endpoint


_OUTLOOK_SQL = "MEASURE(won) + MEASURE(in_pipeline)"


def test_an_invented_column_is_a_gap_and_its_reader_names_it():
    invented = "SUM(source.Value) FILTER (WHERE source.Status = 'Open' AND CAST(LEFT(deal_stage, 1) AS INT) >= 2)"
    measures, endpoint = _run({"In Pipeline": invented, "Outlook": _OUTLOOK_SQL})
    assert "`Deal Stage`" in endpoint.prompts[0]  # the model is told the real name
    pipe, outlook = measures["In Pipeline"], measures["Outlook"]
    assert not pipe.is_translatable and pipe.sql_expr is None
    assert "the SQL reads deal_stage, which is not a column of the source" in pipe.skip_reason
    assert not outlook.is_translatable
    assert outlook.skip_reason == "depends on [In Pipeline], which is not translated"


def test_the_real_column_in_backticks_is_translated_with_its_reader():
    real = "SUM(source.Value) FILTER (WHERE source.Status = 'Open' AND CAST(LEFT(source.`Deal Stage`, 1) AS INT) >= 2)"
    measures, _ = _run({"In Pipeline": real, "Outlook": _OUTLOOK_SQL})
    assert measures["In Pipeline"].is_translatable
    assert measures["Outlook"].is_translatable


def test_a_bare_number_for_a_measure_that_reads_columns_is_refused():
    measures, _ = _run({"Outlook": "1250000.0"})
    assert not measures["Outlook"].is_translatable
    assert "the SQL is a constant and the DAX is not" in measures["Outlook"].skip_reason
