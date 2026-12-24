"""The exact LLM round over one view (``dax_llm_batch_round``) against a fake endpoint: families,
the borrowed-filter check, the shape test and the decline routes. Made-up model: fact ``Orders``
(columns q, y, t, region), another fact ``Returns``."""

from __future__ import annotations

import asyncio
import json
import re
from unittest.mock import patch

from src.services.tools.metric_view_utils import dax_llm_endpoint, dax_llm_fallback
from src.services.tools.metric_view_utils.data_classes import TranslationResult
from src.services.tools.metric_view_utils.llm_answer_checks import KnownNames

_COLUMNS = ("q", "y", "t", "region")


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
    """Answers each measure of a prompt from ``script``: name -> list of answers, one per time
    the measure is asked (the last one repeats)."""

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
                    "dax_class": "filtered",
                    "confidence": "high",
                    "explanation": "",
                    **answer,
                }
            )
        return {"content": json.dumps(out), "usage": {}}


def _run(measures, endpoint, approximate=False, known=None, **kw):
    known = known or KnownNames(fact=_COLUMNS, other_facts=frozenset({"Returns"}))
    base: set[str] = set(kw.pop("base_names", set()))
    o2s: dict[str, str] = dict(kw.pop("original_to_snake", {}))
    with (
        patch.object(dax_llm_endpoint, "call_llm", endpoint),
        patch.object(dax_llm_fallback, "_dax_llm_batch_size", lambda: 12),
    ):
        asyncio.run(
            dax_llm_fallback.translate_batch_with_llm(
                measures,
                "Orders",
                base,
                o2s,
                view_columns=frozenset(_COLUMNS),
                known_names=known,
                measure_dax={
                    **kw.pop("other_dax", {}),
                    **{m.original_name: m.dax_expression for m in measures},
                },
                approximate=approximate,
                **kw,
            )
        )
    return {m.original_name: m for m in measures}


# -- 4. a filter borrowed from another measure of the batch ---------------------------------------

_PLAIN = "CALCULATE(SUMX(Orders, Orders[q]))"
_FILTERED = 'CALCULATE(SUM(Orders[y]), Orders[t] IN {"P", "Q"})'
_LEAKED = "SUM(source.q) FILTER (WHERE source.t IN ('P', 'Q'))"


def test_a_filter_borrowed_from_a_neighbour_is_refused_and_the_measure_retried_alone():
    endpoint = _Endpoint(
        {
            "Plain": [{"sql_expr": _LEAKED}, {"sql_expr": "SUM(source.q)"}],
            "Filtered": [
                {"sql_expr": "SUM(source.y) FILTER (WHERE source.t IN ('P', 'Q'))"}
            ],
        }
    )
    got = _run([_m("Plain", _PLAIN), _m("Filtered", _FILTERED)], endpoint)
    assert got["Plain"].is_translatable and got["Plain"].sql_expr == "SUM(source.q)"
    assert got["Filtered"].is_translatable
    retry = endpoint.prompts[1]
    assert re.findall(r"^\d+\. name: (.+)$", retry, re.MULTILINE) == ["Plain"]
    assert "borrowed from a neighbour" in retry


def test_a_measure_that_borrows_again_alone_stays_a_gap_with_the_reason():
    endpoint = _Endpoint(
        {
            "Plain": [{"sql_expr": _LEAKED}],
            "Filtered": [
                {"sql_expr": "SUM(source.y) FILTER (WHERE source.t IN ('P', 'Q'))"}
            ],
        }
    )
    got = _run([_m("Plain", _PLAIN), _m("Filtered", _FILTERED)], endpoint)
    plain = got["Plain"]
    assert not plain.is_translatable and plain.sql_expr is None
    # Alone, nothing is borrowed any more: the shape test refuses the extra filter.
    assert plain.skip_reason.startswith("LLM translation rejected: shape test:")
    assert plain.skip_reason.endswith("(after one retry)")


# -- 3. the shape test -----------------------------------------------------------------------------

_NOT_P = 'CALCULATE(SUM(Orders[y]), Orders[t] <> "P")'


def test_an_answer_failing_the_shape_test_is_retried_once_with_the_failing_case():
    endpoint = _Endpoint(
        {
            "Not P": [
                {"sql_expr": "SUM(source.y) FILTER (WHERE source.t <> 'P')"},
                {
                    "sql_expr": "SUM(source.y) FILTER (WHERE source.t IS NULL OR source.t <> 'P')"
                },
            ],
        }
    )
    got = _run([_m("Not P", _NOT_P)], endpoint)
    assert got["Not P"].is_translatable
    assert "source.t IS NULL" in got["Not P"].sql_expr
    assert len(endpoint.prompts) == 2
    assert "PREVIOUS ANSWER REFUSED: shape test" in endpoint.prompts[1]
    assert "group | " in endpoint.prompts[1]  # the table travels with the retry


# -- 1. families: dependency-first, the MEASURE() names the family reads --------------------------


def test_a_reader_is_sent_after_the_measure_it_reads_and_its_name_is_listed():
    endpoint = _Endpoint(
        {
            "Base": [{"sql_expr": "SUM(source.y) * 1.5"}],
            "Twice": [{"sql_expr": "MEASURE(base) * 2"}],
        }
    )
    many = {
        f"aaa_{i:02d}" for i in range(60)
    }  # 60 names ahead of "base" alphabetically
    got = _run(
        [_m("Twice", "[Base] * 2"), _m("Base", "SUM(Orders[y]) * 1.5")],
        endpoint,
        base_names=many,
        original_to_snake={n: n for n in many},
    )
    assert [re.findall(r"name: (.+)", p) for p in endpoint.prompts] == [
        ["Base"],
        ["Twice"],
    ]
    listed = endpoint.prompts[1].split("(already translated)\n", 1)[1].split("\n", 1)[0]
    assert listed.split(", ")[0] == "base"
    assert got["Twice"].is_translatable


def test_a_measure_reading_an_untranslated_one_is_told_so():
    endpoint = _Endpoint(
        {
            "Share": [
                {
                    "success": False,
                    "error": "needs [Gone]",
                    "needs": {"kind": "missing_measure", "on": "Gone"},
                }
            ]
        }
    )
    got = _run(
        [_m("Share", "DIVIDE([Gone], SUM(Orders[y]))")],
        endpoint,
        other_dax={
            "Gone": "SUM(Orders[g])"
        },  # a measure of the view with no translation
    )
    assert "have NO translation\n[gone]" in endpoint.prompts[0]
    assert "needs the measure [Gone]" in got["Share"].skip_reason
    assert "has no translation in this view" in got["Share"].skip_reason
    assert len(endpoint.prompts) == 1  # no route: no retry


# -- 2. structured declines and their routes ------------------------------------------------------


def test_a_decline_for_filter_removal_is_retried_with_the_window_route():
    dax = "CALCULATE(SUM(Orders[y]), ALL(Geography[country]))"
    endpoint = _Endpoint(
        {
            "All Regions": [
                {
                    "success": False,
                    "error": "removes the region filter",
                    "needs": {"kind": "filter_removal", "on": "Geography[country]"},
                },
                {"sql_expr": "SUM(source.y)"},
            ],
        }
    )
    got = _run([_m("All Regions", dax)], endpoint)
    assert "RANGE-ALL WINDOW ROUTE" in endpoint.prompts[1]
    assert got["All Regions"].is_translatable
    assert got["All Regions"].removed_context  # the pipeline places the window


def test_a_decline_for_a_second_fact_keeps_the_requirement_and_is_not_retried():
    dax = "SUM(Orders[y]) - SUM(Returns[r])"
    endpoint = _Endpoint(
        {
            "Net": [
                {
                    "success": False,
                    "dax_class": "architecture_change",
                    "error": "reads Returns",
                    "needs": {"kind": "second_fact", "on": "Returns"},
                }
            ]
        }
    )
    got = _run([_m("Net", dax)], endpoint)
    reason = got["Net"].skip_reason
    assert reason.startswith("LLM declined")
    assert "needs a second fact, Returns (a view reads one fact" in reason
    assert len(endpoint.prompts) == 1


def test_a_routed_measure_declined_again_says_the_route_was_tried():
    dax = "CALCULATE(SUM(Orders[y]), ALL(Geography[country]))"
    needs = {"kind": "filter_removal", "on": "Geography[country]"}
    endpoint = _Endpoint(
        {"All Regions": [{"success": False, "error": "no", "needs": needs}]}
    )
    got = _run([_m("All Regions", dax)], endpoint)
    assert len(endpoint.prompts) == 2
    assert got["All Regions"].skip_reason.endswith("filter_removal route tried once")
