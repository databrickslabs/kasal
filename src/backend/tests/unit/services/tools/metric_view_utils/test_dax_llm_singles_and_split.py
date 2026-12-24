"""The single-measure fallback carries the family's context, a truncated batch answer is split
before it falls back to singles, and the singles' answers enter the run cache in input order.
Made-up model: fact ``Orders`` (columns q, y, t, region)."""

from __future__ import annotations

import asyncio
import json
import re
from collections import OrderedDict
from unittest.mock import patch

from src.services.tools.metric_view_utils import dax_llm_endpoint, dax_llm_fallback
from src.services.tools.metric_view_utils.data_classes import TranslationResult
from src.services.tools.metric_view_utils.dax_llm_batch_round import BatchRound
from src.services.tools.metric_view_utils.llm_answer_checks import KnownNames

_COLUMNS = ("q", "y", "t", "region")
_SINGLE_MARK = "Translate this DAX measure to Spark SQL"


def _m(name: str, dax: str) -> TranslationResult:
    return TranslationResult(
        measure_name=re.sub(r"\W+", "_", name.lower()).strip("_"),
        original_name=name,
        sql_expr=None,
        is_translatable=False,
        skip_reason="no rule",
        dax_expression=dax,
        confidence="",
        category="single_table",
    )


class _Endpoint:
    """A fake model. ``batch_answers`` (name -> answer) answers batch prompts; a batch prompt
    with more than ``garble_above`` measures gets an unparseable answer (a truncation). Single
    prompts get ``single_answer``. Every prompt is recorded."""

    def __init__(self, batch_answers=None, garble_above=None, single_answer=None):
        self.batch_answers = batch_answers or {}
        self.garble_above = garble_above
        self.single_answer = single_answer or {
            "success": True,
            "sql_expr": "SUM(source.q)",
        }
        self.prompts: list[str] = []

    async def __call__(self, prompt, system_prompt, model, max_tokens=2000):
        self.prompts.append(prompt)
        if _SINGLE_MARK in prompt:
            answer = dict(self.single_answer, dax_class="filtered", confidence="high")
            return {"content": json.dumps(answer), "usage": {}}
        names = re.findall(r"^\d+\. name: (.+)$", prompt, re.MULTILINE)
        if self.garble_above is not None and len(names) > self.garble_above:
            return {
                "content": '[{"measure_name": "A", "sql_expr": "SUM(sour',
                "usage": {},
            }
        out = [
            {
                "measure_name": n,
                "dax_class": "filtered",
                "confidence": "high",
                "explanation": "",
                **self.batch_answers[n],
            }
            for n in names
            if n in self.batch_answers
        ]
        return {"content": json.dumps(out), "usage": {}}


def _run(measures, endpoint, measure_dax=None, base_names=("base_sales",)):
    known = KnownNames(fact=_COLUMNS, other_facts=frozenset({"Returns"}))
    dax_map = {m.original_name: m.dax_expression for m in measures}
    dax_map.update(measure_dax or {})
    with (
        patch.object(dax_llm_endpoint, "call_llm", endpoint),
        patch.object(dax_llm_fallback, "_dax_llm_batch_size", lambda: 12),
    ):
        asyncio.run(
            dax_llm_fallback.translate_batch_with_llm(
                measures,
                "Orders",
                set(base_names),
                {"Base Sales": "base_sales"},
                view_columns=frozenset(_COLUMNS),
                known_names=known,
                measure_dax=dax_map,
            )
        )
    return {m.original_name: m for m in measures}


def test_a_single_measure_is_asked_with_the_families_references_and_untranslated_reads():
    total = _m("Total", "[Base Sales] * 2 + [Missing Thing]")
    endpoint = _Endpoint(
        batch_answers={}
    )  # the batch leaves Total out: it goes to singles
    _run(
        [total],
        endpoint,
        measure_dax={"Missing Thing": "SUM(Orders[y])"},
    )
    single_prompts = [p for p in endpoint.prompts if _SINGLE_MARK in p]
    assert len(single_prompts) == 1
    prompt = single_prompts[0]
    references = re.search(
        r"## Available MEASURE\(\) references \(already translated\)\n(.*)\n", prompt
    )
    assert references and "base_sales" in references.group(1)
    assert "Measures these DAX read that have NO translation" in prompt
    assert "[Missing Thing]" in prompt
    assert total.is_translatable and total.sql_expr == "SUM(source.q)"


def test_a_truncated_batch_answer_is_split_in_halves_before_any_measure_goes_alone():
    measures = [
        _m("A", "SUM(Orders[q])"),
        _m("B", "SUM(Orders[y])"),
        _m("C", "SUM(Orders[t])"),
    ]
    endpoint = _Endpoint(
        batch_answers={
            "A": {"success": True, "sql_expr": "SUM(source.q)"},
            "B": {"success": True, "sql_expr": "SUM(source.y)"},
            "C": {"success": True, "sql_expr": "SUM(source.t)"},
        },
        garble_above=1,
    )
    got = _run(measures, endpoint)
    assert all(got[n].is_translatable for n in ("A", "B", "C"))
    batch_prompts = [p for p in endpoint.prompts if _SINGLE_MARK not in p]
    # 3 measures (garbled), then [A] and [B, C] (B, C garbled as a pair), then [B] and [C].
    assert len(batch_prompts) == 5
    assert not any(_SINGLE_MARK in p for p in endpoint.prompts)


def test_an_empty_answer_from_a_failed_call_is_not_split():
    measures = [_m("A", "SUM(Orders[q])"), _m("B", "SUM(Orders[y])")]

    class _Down(_Endpoint):
        async def __call__(self, prompt, system_prompt, model, max_tokens=2000):
            self.prompts.append(prompt)
            return {"content": None, "error": "down"}

    endpoint = _Down()
    got = _run(measures, endpoint)
    assert not any(m.is_translatable for m in got.values())
    # One batch call, then one call per measure alone; no halving of a call that failed.
    assert len(endpoint.prompts) == 3


def test_singles_enter_the_run_cache_in_input_order_whatever_order_the_calls_finish_in():
    measures = [
        _m("A", "SUM(Orders[q])"),
        _m("B", "SUM(Orders[y])"),
        _m("C", "SUM(Orders[t])"),
    ]
    delays = {"A": 0.03, "B": 0.02, "C": 0.01}  # the last measure finishes first

    async def slow_one(m, names, store, listed, missing, note):
        await asyncio.sleep(delays[m.original_name])
        store[run._cache_key(m)] = {
            "success": False,
            "error": "no",
            "dax_class": "unsupported",
        }
        return m

    run = BatchRound(
        table_key="Orders",
        model="x",
        table_context="",
        feedback=None,
        domain_context="",
        time_intel_enabled=False,
        measure_dax={m.original_name: m.dax_expression for m in measures},
        known_names=None,
        apply=lambda *a, **k: None,
        base_names=set(),
        original_to_snake={},
        batch_size=12,
        translate_one=slow_one,
    )
    run.run_cache = OrderedDict()
    asyncio.run(run._singles(measures, measures))
    assert list(run.run_cache.keys()) == [run._cache_key(m) for m in measures]
