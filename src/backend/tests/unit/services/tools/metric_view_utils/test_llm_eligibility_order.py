"""A measure the rules cannot translate validly is offered to the LLM, and the LLM's answer
passes the same guards.

Before, the measure-arithmetic step took ``CALCULATE([Sales Amount], <filter>)`` and left
``CALCULATE(MEASURE(sales_amount), ...)`` as its SQL. The guard against silently wrong SQL
removed it, but only on the finished view: after the LLM step, so the LLM was never asked.
"""

from __future__ import annotations

import json
import re
from unittest.mock import patch

from src.services.tools.metric_view_utils import dax_llm_fallback
from src.services.tools.metric_view_utils.mquery_parser import MQueryParser
from src.services.tools.metric_view_utils.pipeline import MetricViewPipeline

_MQUERY = [
    {
        "table_name": "Sales",
        "transpiled_sql": (
            "SELECT channel, product_id, SUM(quantity) AS quantity, "
            "SUM(sales_amount) AS sales_amount FROM cat.sch.sales "
            "GROUP BY channel, product_id"
        ),
        "validation_passed": "Yes",
    }
]


def _measure(name: str, dax: str) -> dict:
    return {
        "measure_name": name,
        "original_name": name,
        "dax_expression": dax,
        "proposed_allocation": "Sales",
    }


_SALES = _measure("Sales Amount", "SUM(Sales[sales_amount])")
_BIG = _measure("Big Orders", "CALCULATE([Sales Amount], Sales[quantity] >= 10)")
_BIG_SHARE = _measure("Big Orders %", "DIVIDE([Big Orders], [Sales Amount])")
_ALL = _measure("Sales All Channels", "CALCULATE([Sales Amount], ALL(Sales[channel]))")


class _FakeLlm:
    """Stands in for the model endpoint: records each prompt, answers from a table."""

    def __init__(self, answers: dict[str, dict]):
        self.answers = answers
        self.prompts: list[str] = []

    @property
    def asked(self) -> list[str]:
        return [n for p in self.prompts for n in re.findall(r"name: (.+)", p)]

    async def __call__(self, prompt, system_prompt, model, max_tokens=2000):
        self.prompts.append(prompt)
        names = re.findall(r"name: (.+)", prompt)
        body = [
            {"measure_name": n, **self.answers.get(n, {"success": False})}
            for n in names
        ]
        return {"content": json.dumps(body), "usage": {}}


def _run(measures: list[dict], llm: _FakeLlm | None):
    pipeline = MetricViewPipeline(
        mapping=[dict(m) for m in measures],
        mquery_tables=MQueryParser().parse_json(_MQUERY),
        config={},
        llm_config={"use_llm_fallback": True} if llm else None,
    )
    with patch.object(dax_llm_fallback, "_call_llm", llm or _FakeLlm({})):
        spec = pipeline.run()["Sales"]
    translated = {m.original_name: m for m in spec.measures}
    open_ = {m.original_name: m for m in spec.untranslatable}
    return translated, open_


def _ok(sql: str) -> dict:
    return {"success": True, "sql_expr": sql, "dax_class": "filtered"}


def test_a_measure_whose_rule_sql_the_guard_rejects_is_offered_to_the_llm():
    llm = _FakeLlm({})
    _, open_ = _run([_SALES, _BIG, _ALL], llm)
    assert {"Big Orders", "Sales All Channels"} <= set(llm.asked)
    # ... with what was wrong with the rule's SQL.
    assert "A RULE-BASED TRANSLATION WAS REJECTED (untranslated DAX" in llm.prompts[0]
    # The LLM declined both: they stay open, nothing is emitted.
    assert {"Big Orders", "Sales All Channels"} <= set(open_)


def test_the_llm_translation_of_a_rejected_measure_is_emitted():
    sql = "SUM(source.sales_amount) FILTER (WHERE source.quantity >= 10)"
    translated, _ = _run([_SALES, _BIG], _FakeLlm({"Big Orders": _ok(sql)}))
    assert translated["Big Orders"].sql_expr == sql
    assert translated["Big Orders"].category == "llm_translated"


def test_a_measure_that_reads_it_is_resolved_after_the_llm_step():
    sql = "SUM(source.sales_amount) FILTER (WHERE source.quantity >= 10)"
    llm = _FakeLlm({"Big Orders": _ok(sql)})
    translated, _ = _run([_SALES, _BIG, _BIG_SHARE], llm)
    assert translated["Big Orders %"].sql_expr == (
        "MEASURE(big_orders) / NULLIF(MEASURE(sales_amount), 0)"
    )


def test_an_llm_answer_with_dax_left_in_it_is_rejected():
    answer = _ok("CALCULATE(MEASURE(sales_amount), source.quantity >= 10)")
    translated, open_ = _run([_SALES, _BIG], _FakeLlm({"Big Orders": answer}))
    assert "Big Orders" not in translated
    assert open_["Big Orders"].skip_reason.startswith("LLM translation rejected")
    assert open_["Big Orders"].sql_expr is None


def test_an_llm_answer_for_a_removal_is_the_measure_with_the_window_the_dax_asks_for():
    # ALL(Sales[channel]) ignores the channel filter: the answer is the plain SUM, and the
    # view places the range-all window over channel (as for a rule). Before, the plain SUM was
    # refused because the LLM could not express a window; the refusal of a kept filter on the
    # removed column is in test_llm_answers_same_treatment.py.
    answer = _ok("SUM(source.sales_amount)")
    translated, _ = _run([_SALES, _ALL], _FakeLlm({"Sales All Channels": answer}))
    measure = translated["Sales All Channels"]
    assert measure.sql_expr == "SUM(source.sales_amount)"
    assert measure.window_spec == [{"order": "channel", "range": "all"}]


def test_without_the_llm_the_measure_is_a_gap_with_the_guards_reason():
    translated, open_ = _run([_SALES, _BIG, _BIG_SHARE], None)
    assert "Big Orders" not in translated and "Big Orders %" not in translated
    assert open_["Big Orders"].skip_reason.startswith(
        "TODO — not emitted (would be silently wrong/invalid: untranslated DAX"
    )
