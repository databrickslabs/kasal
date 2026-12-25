"""The single-measure LLM path (used when a batch answer is unreadable or leaves a measure
out) interprets an answer exactly as the batch path does: the same guards, the same reasons.
"""

from __future__ import annotations

import json
from unittest.mock import AsyncMock, patch

import pytest

from src.services.tools.metric_view_utils import dax_llm_endpoint
from src.services.tools.metric_view_utils.data_classes import TranslationResult
from src.services.tools.metric_view_utils.dax_llm_fallback import (
    translate_batch_with_llm,
    translate_with_llm,
)
from src.services.tools.metric_view_utils.dax_llm_prompt_builders import (
    _build_batch_user_prompt,
)
from src.services.tools.metric_view_utils.sql_measure_sanitizer import (
    not_emitted_reason,
)


def _open(name, dax, reason="No matching pattern"):
    return TranslationResult(
        measure_name=name.lower().replace(" ", "_"),
        original_name=name,
        sql_expr=None,
        is_translatable=False,
        skip_reason=reason,
        dax_expression=dax,
        confidence="none",
        category="unassigned",
    )


def _answer(sql):
    return {
        "content": json.dumps(
            {"success": True, "sql_expr": sql, "dax_class": "filtered"}
        ),
        "usage": {},
    }


async def _single(measure, sql, **kwargs):
    with patch.object(
        dax_llm_endpoint, "call_llm", AsyncMock(return_value=_answer(sql))
    ):
        return await translate_with_llm(
            measure, "Sales", {"sales"}, {"Sales": "sales"}, **kwargs
        )


@pytest.mark.asyncio
async def test_dax_left_in_the_sql_is_rejected_with_the_reason():
    m = _open("Online", 'CALCULATE([Sales], Sales[channel] = "Online")')
    await _single(m, "CALCULATE(MEASURE(sales), source.channel = 'Online')")
    assert not m.is_translatable and m.sql_expr is None
    assert m.skip_reason == (
        "LLM translation rejected: untranslated DAX (SUMX/FILTER/CALCULATE)"
    )


@pytest.mark.asyncio
async def test_a_sql_window_function_is_rejected():
    m = _open("Prev", "CALCULATE([Sales], PREVIOUSMONTH(Calendar[date]))")
    await _single(m, "LAG(SUM(source.x)) OVER (ORDER BY source.month)")
    assert not m.is_translatable
    assert "SQL window function (OVER)" in m.skip_reason


@pytest.mark.asyncio
async def test_a_measure_the_dax_does_not_read_is_rejected_on_this_path_too():
    m = _open("Online", 'CALCULATE([Sales], Sales[channel] = "Online")')
    await _single(m, "MEASURE(other) FILTER (WHERE source.channel = 'Online')")
    assert not m.is_translatable
    assert "MEASURE() of a measure the DAX does not reference" in m.skip_reason


@pytest.mark.asyncio
async def test_a_valid_answer_is_taken():
    m = _open("Online", 'CALCULATE([Sales], Sales[channel] = "Online")')
    sql = "SUM(source.x) FILTER (WHERE source.channel = 'Online')"
    await _single(m, sql)
    assert m.is_translatable and m.sql_expr == sql and m.skip_reason == ""
    assert m.category == "llm_translated"


@pytest.mark.asyncio
async def test_a_measure_missing_from_the_batch_answer_is_guarded_on_the_retry():
    m = _open("Online", 'CALCULATE([Sales], Sales[channel] = "Online")')
    replies = [
        {"content": "[]", "usage": {}},  # the batch answer leaves the measure out
        _answer("CALCULATE(MEASURE(sales), source.channel = 'Online')"),
    ]
    with patch.object(dax_llm_endpoint, "call_llm", AsyncMock(side_effect=replies)):
        await translate_batch_with_llm([m], "Sales", {"sales"}, {"Sales": "sales"})
    assert not m.is_translatable
    assert m.skip_reason.startswith("LLM translation rejected")


def test_the_prompt_says_why_the_rule_translation_was_rejected():
    rejected = _open(
        "Online",
        'CALCULATE([Sales], Product[category] = "Bikes")',
        not_emitted_reason("untranslated DAX (SUMX/FILTER/CALCULATE)"),
    )
    plain = _open("Other", "SUMX(Sales, Sales[a] * Sales[b])")
    prompt = _build_batch_user_prompt([rejected, plain], {"sales"})
    assert prompt.count("A RULE-BASED TRANSLATION WAS REJECTED") == 1
    assert "REJECTED (untranslated DAX (SUMX/FILTER/CALCULATE))" in prompt


@pytest.mark.asyncio
@pytest.mark.parametrize("content", ["[]", "[1, 2]", '"text"'])
async def test_an_answer_that_is_not_an_object_is_no_translation(content):
    m = _open("Online", 'CALCULATE([Sales], Sales[channel] = "Online")')
    reply = {"content": content, "usage": {}}
    with patch.object(dax_llm_endpoint, "call_llm", AsyncMock(return_value=reply)):
        await translate_with_llm(m, "Sales", {"sales"}, {"Sales": "sales"})
    assert not m.is_translatable and m.sql_expr is None


@pytest.mark.asyncio
async def test_an_array_of_one_object_is_that_object():
    m = _open("Online", 'CALCULATE([Sales], Sales[channel] = "Online")')
    sql = "SUM(source.x) FILTER (WHERE source.channel = 'Online')"
    reply = {"content": json.dumps([{"success": True, "sql_expr": sql}]), "usage": {}}
    with patch.object(dax_llm_endpoint, "call_llm", AsyncMock(return_value=reply)):
        await translate_with_llm(m, "Sales", {"sales"}, {"Sales": "sales"})
    assert m.is_translatable and m.sql_expr == sql
