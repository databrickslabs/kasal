"""A measure the model declined because the measure it reads was not yet translated, in the same
batch, is offered once more after that batch (``translate_batch_with_llm``)."""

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
            "SELECT channel, SUM(quantity) AS quantity, SUM(sales_amount) AS sales_amount "
            "FROM cat.sch.sales GROUP BY channel"
        ),
        "validation_passed": "Yes",
    }
]

# Not a rule's shape: the model translates it.
_TOTAL_DAX = "SUM(Sales[sales_amount]) / SUM(Sales[quantity]) + 1"
_TWICE_DAX = "[A Total] * 2"


class _Endpoint:
    def __init__(self):
        self.prompts: list[str] = []

    async def __call__(self, prompt, system_prompt, model, max_tokens=2000):
        self.prompts.append(prompt)
        available = prompt.split("## Available MEASURE() references (already translated)\n", 1)[1]
        available = available.split("\n", 1)[0]
        body = []
        for name in re.findall(r"name: (.+)", prompt):
            if name == "A Total":
                ok, sql = True, "SUM(source.sales_amount) / NULLIF(SUM(source.quantity), 0) + 1"
            elif name == "Twice" and "a_total" in available:
                ok, sql = True, "MEASURE(a_total) * 2"
            else:
                ok, sql = False, None
            body.append(
                {"measure_name": name, "success": ok, "sql_expr": sql, "dax_class": "composed",
                 "confidence": "high", "explanation": "", "error": None if ok else "not available"}
            )
        return {"content": json.dumps(body), "usage": {}}


def test_a_declined_dependent_in_the_same_batch_is_retried_once_the_dependency_is_translated():
    endpoint = _Endpoint()
    mapping = [
        {"measure_name": "Total", "original_name": "Total", "dax_expression": "SUM(Sales[sales_amount])", "proposed_allocation": "Sales"},
        {"measure_name": "Qty", "original_name": "Qty", "dax_expression": "SUM(Sales[quantity])", "proposed_allocation": "Sales"},
        {"measure_name": "A Total", "original_name": "A Total", "dax_expression": _TOTAL_DAX, "proposed_allocation": "Sales"},
        {"measure_name": "Twice", "original_name": "Twice", "dax_expression": _TWICE_DAX, "proposed_allocation": "Sales"},
    ]
    pipeline = MetricViewPipeline(
        mapping=mapping,
        mquery_tables=MQueryParser().parse_json(_MQUERY),
        config={},
        llm_config={"use_llm_fallback": True},
    )
    with patch.object(dax_llm_fallback, "_call_llm", endpoint):
        spec = pipeline.run()["Sales"]
    measures = {m.original_name: m for m in [*spec.measures, *spec.untranslatable]}
    # Both were offered in one batch; the second call carries only the declined measure.
    assert len(endpoint.prompts) == 2
    assert "name: Twice" in endpoint.prompts[1] and "name: A Total" not in endpoint.prompts[1]
    assert measures["Twice"].is_translatable
    assert measures["Twice"].sql_expr == "MEASURE(a_total) * 2"
