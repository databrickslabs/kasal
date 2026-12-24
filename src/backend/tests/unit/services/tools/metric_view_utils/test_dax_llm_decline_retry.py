"""The one extra exact offer to a declined measure (``dax_llm_decline_retry``) through the exact
round against a fake endpoint. Made-up model: fact ``Orders`` (columns q, y, t, region).
"""

from __future__ import annotations

import asyncio
import json
import re
from unittest.mock import patch

from src.services.tools.metric_view_utils import dax_llm_endpoint, dax_llm_fallback
from src.services.tools.metric_view_utils.data_classes import TranslationResult
from src.services.tools.metric_view_utils.dax_llm_decline_retry import (
    RetryBudget,
    eligible,
)
from src.services.tools.metric_view_utils.llm_answer_checks import KnownNames

_COLUMNS = ("q", "y", "t", "region")
_PLAIN = "CALCULATE(SUMX(Orders, Orders[q]))"


def _m(name: str, dax: str = _PLAIN, reason: str = "", dax_class: str | None = None):
    return TranslationResult(
        measure_name=re.sub(r"\W+", "_", name.lower()).strip("_"),
        original_name=name,
        sql_expr=None,
        is_translatable=False,
        skip_reason=reason,
        dax_expression=dax,
        confidence="",
        category="single_table",
        dax_class=dax_class,
    )


class _Endpoint:
    """Answers each measure asked by name from ``script``: one answer per time it is asked (the
    last repeats). Records the prompts, so a test can see how each call was made."""

    def __init__(self, script: dict[str, list[dict]]):
        self.script = script
        self.prompts: list[str] = []
        self.asked: dict[str, int] = {}

    async def __call__(self, prompt, system_prompt, model, max_tokens=2000):
        self.prompts.append(prompt)
        out = []
        for name in re.findall(r"^\d+\. name: (.+)$", prompt, re.MULTILINE):
            turn = self.asked.get(name, 0)
            self.asked[name] = turn + 1
            answers = self.script[name]
            answer = dict(answers[min(turn, len(answers) - 1)])
            answer.setdefault("success", bool(answer.get("sql_expr")))
            out.append(
                {
                    "measure_name": name,
                    "dax_class": "unsupported",
                    "confidence": "high",
                    "explanation": "",
                    **answer,
                }
            )
        return {"content": json.dumps(out), "usage": {}}


def _run(measures, endpoint, budget_cap=None):
    known = KnownNames(fact=_COLUMNS, other_facts=frozenset({"Returns"}))
    patches = [
        patch.object(dax_llm_endpoint, "call_llm", endpoint),
        patch.object(dax_llm_fallback, "_dax_llm_batch_size", lambda: 12),
    ]
    if budget_cap is not None:
        patches.append(
            patch(
                "src.services.tools.metric_view_utils.dax_llm_decline_retry.DECLINE_RETRY_CAP",
                budget_cap,
            )
        )
    for p in patches:
        p.start()
    try:
        asyncio.run(
            dax_llm_fallback.translate_batch_with_llm(
                measures,
                "Orders",
                set(),
                {},
                view_columns=frozenset(_COLUMNS),
                known_names=known,
                measure_dax={m.original_name: m.dax_expression for m in measures},
            )
        )
    finally:
        for p in patches:
            p.stop()
    return {m.original_name: m for m in measures}


# -- which declines are offered once more ---------------------------------------------------------


def test_an_unsupported_decline_with_no_structural_requirement_is_eligible():
    m = _m("Plain", reason="LLM declined [unsupported] — no UC metric-view equivalent")
    m.dax_class = "unsupported"
    assert eligible(m, {})


def test_structural_declines_are_not_eligible():
    for cls in ("display_layer", "out_of_scope", "architecture_change"):
        m = _m("X", reason=f"LLM declined [{cls}] — some reason")
        m.dax_class = cls
        assert not eligible(m, {}), cls


def test_a_structural_requirement_or_a_never_a_number_reason_is_not_eligible():
    m = _m("X", reason="LLM declined [unsupported] — no equivalent")
    m.dax_class = "unsupported"
    assert not eligible(m, {"x": {"kind": "second_fact", "on": "Returns"}})
    assert not eligible(m, {"x": {"kind": "time_intelligence", "on": "Date"}})
    ranked = _m("Rank Y", reason="LLM declined [unsupported] — a rank over a measure")
    ranked.dax_class = "unsupported"
    assert not eligible(ranked, {})


def test_a_refused_answer_a_translated_measure_and_a_routed_one_are_not_eligible():
    refused = _m("R", reason="LLM translation rejected: DAX left in the SQL")
    refused.dax_class = "unsupported"
    assert not eligible(refused, {})
    translated = _m("T", reason="")
    translated.is_translatable = True
    assert not eligible(translated, {})
    routed = _m(
        "Y", reason="LLM declined [unsupported] — x; filter_removal route tried once"
    )
    routed.dax_class = "unsupported"
    assert not eligible(routed, {})


# -- the retry ------------------------------------------------------------------------------------


def test_a_declined_measure_is_offered_once_more_alone_and_translated_on_the_retry():
    endpoint = _Endpoint(
        {
            "Plain": [
                {"success": False, "error": "no"},
                {"sql_expr": "SUM(source.q)"},
            ]
        }
    )
    got = _run([_m("Plain")], endpoint)
    assert got["Plain"].is_translatable
    assert got["Plain"].sql_expr == "SUM(source.q)"
    assert len(endpoint.prompts) == 2
    retry_prompt = endpoint.prompts[1]
    assert "RETRY: an earlier answer declined this measure" in retry_prompt
    assert retry_prompt.count("name: Plain") == 1


def test_a_second_decline_keeps_the_first_reason_and_records_both():
    endpoint = _Endpoint(
        {
            "Plain": [
                {"success": False, "error": "first"},
                {"success": False, "error": "second"},
            ]
        }
    )
    got = _run([_m("Plain")], endpoint)
    reason = got["Plain"].skip_reason
    assert not got["Plain"].is_translatable
    assert reason.startswith("LLM declined")
    assert "declined twice: LLM declined" in reason
    assert reason.count("LLM declined") == 2
    assert got["Plain"].dax_class == "unsupported"


def test_a_structural_decline_is_not_retried():
    endpoint = _Endpoint(
        {"Plain": [{"success": False, "dax_class": "display_layer", "error": "label"}]}
    )
    got = _run([_m("Plain")], endpoint)
    assert len(endpoint.prompts) == 1
    assert "declined twice" not in got["Plain"].skip_reason


def test_the_retry_budget_caps_the_retries_of_a_view():
    budget = RetryBudget(cap=1)
    assert budget.take()
    assert not budget.take()
    assert budget.used == 1
    endpoint = _Endpoint(
        {
            "A": [{"success": False, "error": "no"}],
            "B": [{"success": False, "error": "no"}],
        }
    )
    got = _run(
        [_m("A"), _m("B", dax="CALCULATE(SUMX(Orders, Orders[y]))")],
        endpoint,
        budget_cap=1,
    )
    # One batch call, then exactly one retry (for A, the first in order); B is not retried.
    assert len(endpoint.prompts) == 2
    assert "declined twice" in got["A"].skip_reason
    assert "declined twice" not in got["B"].skip_reason
