"""Tests for DAX LLM fallback module."""

import json
from collections import OrderedDict
from unittest.mock import AsyncMock, patch

import pytest

from src.services.tools.metric_view_utils import dax_llm_endpoint
from src.services.tools.metric_view_utils.data_classes import TranslationResult
from src.services.tools.metric_view_utils.dax_llm_fallback import (
    _build_user_prompt,
    _content_hash,
    _parse_response,
    _validate_sql,
    translate_batch_with_llm,
    translate_with_llm,
)
from src.services.tools.metric_view_utils.dax_llm_prompt_builders import (
    _build_batch_user_prompt,
)


def _tr(original_name, dax, measure_name):
    return TranslationResult(
        measure_name=measure_name,
        original_name=original_name,
        sql_expr=None,
        is_translatable=False,
        confidence="low",
        skip_reason="",
        dax_expression=dax,
        category="unassigned",
    )


class TestBatchPromptFeedback:
    def test_feedback_injected_for_matching_measure(self):
        measures = [_tr("Total Sales", "SUM(Sales[Amount])", "total_sales")]
        prompt = _build_batch_user_prompt(
            measures,
            {"base_a"},
            feedback={
                "total_sales": "only 40.0% matched Power BI; [AT/2025007] UCMV=5 vs PBI=9"
            },
        )
        assert "PREVIOUS ATTEMPT MISMATCHED POWER BI" in prompt
        assert "40.0%" in prompt

    def test_feedback_matches_by_original_name_too(self):
        measures = [_tr("Total Sales", "SUM(Sales[Amount])", "total_sales")]
        prompt = _build_batch_user_prompt(
            measures, {"base_a"}, feedback={"Total Sales": "was wrong"}
        )
        assert "FIX IT: was wrong" in prompt

    def test_no_feedback_no_note(self):
        measures = [_tr("Total Sales", "SUM(Sales[Amount])", "total_sales")]
        prompt = _build_batch_user_prompt(measures, {"base_a"})
        assert "PREVIOUS ATTEMPT" not in prompt


class TestHelpers:
    def test_content_hash_deterministic(self):
        h1 = _content_hash("SUM(Sales[Amount])")
        h2 = _content_hash("SUM(Sales[Amount])")
        assert h1 == h2

    def test_content_hash_different(self):
        h1 = _content_hash("SUM(Sales[Amount])")
        h2 = _content_hash("SUM(Sales[Cost])")
        assert h1 != h2

    def test_build_user_prompt(self):
        prompt = _build_user_prompt(
            "Total Sales",
            "SUM(Sales[Amount])",
            {"base_a", "base_b"},
            {"Total Sales": "total_sales"},
        )
        assert "Total Sales" in prompt
        assert "SUM(Sales[Amount])" in prompt
        assert "MEASURE()" in prompt

    def test_parse_response_valid_json(self):
        resp = (
            '{"success": true, "sql_expr": "SUM(source.amount)", "confidence": "high"}'
        )
        parsed = _parse_response(resp)
        assert parsed["success"] is True
        assert parsed["sql_expr"] == "SUM(source.amount)"

    def test_parse_response_markdown_wrapped(self):
        resp = '```json\n{"success": true, "sql_expr": "SUM(source.x)"}\n```'
        parsed = _parse_response(resp)
        assert parsed["success"] is True

    def test_parse_response_invalid(self):
        parsed = _parse_response("not json at all")
        assert parsed["success"] is False

    def test_validate_sql_clean(self):
        assert (
            _validate_sql("SUM(source.amount) / NULLIF(SUM(source.count), 0)") is True
        )

    def test_validate_sql_has_dax(self):
        assert _validate_sql("SELECTEDVALUE(Table[Col])") is False
        assert _validate_sql("ALLSELECTED(Table)") is False

    def test_validate_sql_measure_ref_ok(self):
        assert _validate_sql("MEASURE(total_sales) - MEASURE(total_cost)") is True


class TestTranslateWithLLM:
    @pytest.mark.asyncio
    async def test_llm_failure_returns_unchanged(self):
        m = TranslationResult(
            measure_name="test",
            original_name="Test",
            sql_expr=None,
            is_translatable=False,
            skip_reason="No matching pattern",
            dax_expression="ALLSELECTED(T[col])",
            confidence="none",
            category="unassigned",
        )
        with patch(
            "src.services.tools.metric_view_utils.dax_llm_endpoint.call_llm",
            new_callable=AsyncMock,
            return_value={"content": None, "error": "unavailable"},
        ):
            result = await translate_with_llm(m, "fact_test", set(), {})
        assert result.is_translatable is False

    @pytest.mark.asyncio
    async def test_successful_translation(self):
        m = TranslationResult(
            measure_name="test",
            original_name="Test",
            sql_expr=None,
            is_translatable=False,
            skip_reason="No matching pattern",
            dax_expression="ALLSELECTED(T[col])",
            confidence="none",
            category="unassigned",
        )
        mock_response = {
            "content": json.dumps(
                {
                    "success": True,
                    "sql_expr": "SUM(source.col)",
                    "confidence": "medium",
                    "explanation": "Translated ALLSELECTED to SUM",
                }
            ),
            "usage": {"total_tokens": 100},
        }
        with patch(
            "src.services.tools.metric_view_utils.dax_llm_endpoint.call_llm",
            new_callable=AsyncMock,
            return_value=mock_response,
        ):
            result = await translate_with_llm(m, "fact_test", {"base_a"}, {})
        assert result.is_translatable is True
        assert result.sql_expr == "SUM(source.col)"
        assert result.category == "llm_translated"

    @pytest.mark.asyncio
    async def test_llm_returns_dax_constructs_rejected(self):
        m = TranslationResult(
            measure_name="test",
            original_name="Test",
            sql_expr=None,
            is_translatable=False,
            skip_reason="No matching pattern",
            dax_expression="complex DAX",
            confidence="none",
            category="unassigned",
        )
        mock_response = {
            "content": json.dumps(
                {
                    "success": True,
                    "sql_expr": "SELECTEDVALUE(source.col)",
                    "confidence": "low",
                }
            ),
            "usage": {},
        }
        with patch(
            "src.services.tools.metric_view_utils.dax_llm_endpoint.call_llm",
            new_callable=AsyncMock,
            return_value=mock_response,
        ):
            result = await translate_with_llm(m, "fact_test", set(), {})
        assert result.is_translatable is False  # Rejected by validation

    @pytest.mark.asyncio
    async def test_cache_hit(self):
        m = TranslationResult(
            measure_name="test",
            original_name="Test",
            sql_expr=None,
            is_translatable=False,
            skip_reason="No matching pattern",
            dax_expression="SUM(T[x])",
            confidence="none",
            category="unassigned",
        )
        # Pre-populate a run-scoped cache. The key now includes the (empty)
        # table_context, matching translate_with_llm's derivation.
        run_cache: OrderedDict[str, dict] = OrderedDict()
        cache_key = _content_hash("SUM(T[x])" + "\x00" + "")
        run_cache[cache_key] = {
            "success": True,
            "sql_expr": "SUM(source.x)",
            "confidence": "high",
        }

        result = await translate_with_llm(
            m,
            "fact_test",
            set(),
            {},
            cache=run_cache,
        )
        assert result.is_translatable is True
        assert result.sql_expr == "SUM(source.x)"


class TestTranslateBatchWithLLM:
    @pytest.mark.asyncio
    async def test_skips_artifacts(self):
        measures = [
            TranslationResult(
                measure_name="fmt",
                original_name="Fmt",
                sql_expr=None,
                is_translatable=False,
                skip_reason="FORMAT function (display-only)",
                dax_expression="FORMAT(x, '#')",
                confidence="none",
                category="unassigned",
            ),
        ]
        result = await translate_batch_with_llm(measures, "fact_test", set(), {})
        assert result[0].is_translatable is False

    @pytest.mark.asyncio
    async def test_llm_error_leaves_measures_unchanged(self):
        measures = [
            TranslationResult(
                measure_name="test",
                original_name="Test",
                sql_expr=None,
                is_translatable=False,
                skip_reason="No matching pattern",
                dax_expression="complex DAX",
                confidence="none",
                category="unassigned",
            ),
        ]
        with patch(
            "src.services.tools.metric_view_utils.dax_llm_endpoint.call_llm",
            new_callable=AsyncMock,
            return_value={"content": None, "error": "unavailable"},
        ):
            result = await translate_batch_with_llm(measures, "fact_test", set(), {})
        assert result[0].is_translatable is False

    @pytest.mark.asyncio
    async def test_selectedvalue_switch_reaches_the_llm(self):
        """Regression: SELECTEDVALUE / SELECTEDVALUE+SWITCH measures must NOT be
        artifact-filtered before the LLM.

        The regex quick-reject correctly refuses to translate these (they aren't a
        single regex pattern), landing them in `untranslatable` with a
        SELECTEDVALUE+SWITCH skip_reason. Before the fix, `_ARTIFACT_KEYWORDS`
        then dropped them so the skill-corpus LLM never saw them — they emitted as
        TODO. They are real parameterized business measures the corpus was built
        to handle, so they must reach the LLM.
        """
        measures = [
            TranslationResult(
                measure_name="f_start_date",
                original_name="F_Start_date",
                sql_expr=None,
                is_translatable=False,
                skip_reason="SELECTEDVALUE+SWITCH (parameterized)",
                dax_expression=(
                    "var a = SELECTEDVALUE(Selector_Time_Period[Index]) "
                    "var b = SWITCH(TRUE(), a=1, CALCULATE(MIN(C_Dim_calendar[Date])))"
                ),
                confidence="none",
                category="unassigned",
            ),
            TranslationResult(
                measure_name="guarded",
                original_name="Guarded",
                sql_expr=None,
                is_translatable=False,
                skip_reason="SELECTEDVALUE (requires slicer context)",
                dax_expression="IF(ISBLANK(SELECTEDVALUE(dim[col])), BLANK(), [Revenue])",
                confidence="none",
                category="unassigned",
            ),
        ]
        seen = []

        async def fake_call(prompt, sysp, model, max_tokens=2000):
            seen.append(prompt)
            # Batch path: respond with a JSON ARRAY echoing each measure name.
            return {
                "content": json.dumps(
                    [
                        {
                            "measure_name": "F_Start_date",
                            "success": True,
                            "sql_expr": "SUM(source.amount)",
                            "confidence": "medium",
                        },
                        {
                            "measure_name": "Guarded",
                            "success": True,
                            "sql_expr": "SUM(source.amount)",
                            "confidence": "medium",
                        },
                    ]
                ),
                "usage": {},
            }

        with patch(
            "src.services.tools.metric_view_utils.dax_llm_endpoint.call_llm",
            new=fake_call,
        ):
            result = await translate_batch_with_llm(measures, "fact_test", set(), {})

        # Both SELECTEDVALUE measures were sent to the LLM (not artifact-filtered):
        # one batch call carries BOTH, and both got translated.
        assert len(seen) == 1
        assert "F_Start_date" in seen[0] and "Guarded" in seen[0]
        assert all(m.is_translatable for m in result)


class TestBatchConcurrency:
    """translate_batch_with_llm sends ONE LLM call per batch (not one-at-a-time).

    Regression: the old per-measure loop re-sent the ~14k-token skill corpus on
    every measure, blowing the workspace tokens-per-minute rate limit. Batching
    amortises the corpus + shared fact-table context across all measures in a
    batch, and batches run sequentially so cross-measure MEASURE() references
    still resolve between them.
    """

    def _mk(self, i):
        return TranslationResult(
            original_name=f"M{i}",
            measure_name=f"m{i}",
            dax_expression=f"SUM(t[c{i}])",
            sql_expr="",
            is_translatable=False,
            skip_reason="",
            confidence="",
            category="",
        )

    def test_all_translated_in_batches(self):
        import asyncio
        import re
        import time

        from src.services.tools.metric_view_utils import dax_llm_fallback as d

        measures = [self._mk(i) for i in range(14)]  # 2 batches at batch_size=12

        async def fake_call(prompt, sys, model, max_tokens=2000):
            await asyncio.sleep(0.05)
            # Batch path: echo one result object per measure named in the prompt.
            names = re.findall(r"name: (M\d+)", prompt)
            return {
                "content": json.dumps(
                    [
                        {
                            "measure_name": n,
                            "success": True,
                            "sql_expr": "SUM(source.c)",
                            "confidence": "high",
                        }
                        for n in names
                    ]
                ),
                "usage": {},
            }

        async def go():
            with patch.object(dax_llm_endpoint, "call_llm", new=fake_call):
                t = time.monotonic()
                out = await d.translate_batch_with_llm(
                    measures, "tbl", set(), {}, model="m"
                )
                return out, time.monotonic() - t

        out, dur = asyncio.run(go())
        assert sum(1 for m in out if m.is_translatable) == 14
        # Per-measure would be ~14*0.05=0.70s; batched(12) is 2 calls ~0.10s.
        assert dur < 0.45, f"expected batched execution, got {dur:.2f}s"

    def test_artifacts_skipped(self):
        import asyncio

        from src.services.tools.metric_view_utils import dax_llm_fallback as d

        m = self._mk(1)
        m.skip_reason = "FORMAT string artifact"
        called = False

        async def fake_call(*a):
            nonlocal called
            called = True
            return {"content": '{"success": true, "sql_expr": "x"}'}

        async def go():
            with patch.object(dax_llm_endpoint, "call_llm", new=fake_call):
                return await d.translate_batch_with_llm(
                    [m], "tbl", set(), {}, model="m"
                )

        asyncio.run(go())
        assert called is False  # artifact never sent to the LLM


class TestLLMFirstCorpus:
    """LLM-first translator: skill corpus + dax_class + cached system prompt."""

    def test_corpus_loaded_and_in_prompt(self):
        from src.services.tools.metric_view_utils import dax_llm_fallback as d

        # The 10 skill files are vendored → corpus non-empty and in the system prompt.
        assert len(dax_llm_endpoint._SKILL_CORPUS) > 1000
        assert "PATTERNS" in d._SYSTEM_PROMPT
        assert "dax_class" in d._SYSTEM_PROMPT  # 7-category contract present

    def test_system_message_is_cache_marked_when_corpus_present(self):
        from src.services.tools.metric_view_utils import dax_llm_fallback as d

        msg = dax_llm_endpoint._system_message(d._SYSTEM_PROMPT)
        # With a corpus, the system content is a structured block with cache_control.
        assert isinstance(msg["content"], list)
        assert msg["content"][0]["cache_control"] == {"type": "ephemeral"}

    def test_dax_class_captured_on_success(self):
        import asyncio
        import json

        from src.services.tools.metric_view_utils import dax_llm_fallback as d
        from src.services.tools.metric_view_utils.data_classes import TranslationResult

        m = TranslationResult(
            original_name="M",
            measure_name="m",
            dax_expression="SUM(t[c])",
            sql_expr="",
            is_translatable=False,
            skip_reason="",
            confidence="",
            category="",
        )
        fake = json.dumps(
            {
                "success": True,
                "sql_expr": "SUM(source.c)",
                "dax_class": "translatable_direct",
                "confidence": "high",
            }
        )

        async def go():
            with patch.object(
                dax_llm_endpoint,
                "call_llm",
                new=AsyncMock(return_value={"content": fake, "usage": {}}),
            ):
                return await d.translate_with_llm(m, "t", set(), {}, model="x")

        out = asyncio.run(go())
        assert out.is_translatable and out.dax_class == "translatable_direct"
        assert out.category == "llm_translated"  # emission routing unchanged

    def test_topo_priority_orders_batch(self):
        import asyncio
        import json

        from src.services.tools.metric_view_utils import dax_llm_fallback as d
        from src.services.tools.metric_view_utils.data_classes import TranslationResult

        # child references parent; topo puts parent first so child resolves.
        parent = TranslationResult(
            original_name="Parent",
            measure_name="parent",
            dax_expression="SUM(t[a])",
            sql_expr="",
            is_translatable=False,
            skip_reason="",
            confidence="",
            category="",
        )
        child = TranslationResult(
            original_name="Child",
            measure_name="child",
            dax_expression="[Parent]*2",
            sql_expr="",
            is_translatable=False,
            skip_reason="",
            confidence="",
            category="",
        )
        seen_order = []

        async def fake_call(prompt, sysp, model, max_tokens=2000):
            # record which measure ran (prompt carries the name). With batch_size=1
            # each measure is its own batch call, so call order == candidate order.
            name = "Parent" if "Parent" in prompt and "Child" not in prompt else "Child"
            seen_order.append(name)
            return {
                "content": json.dumps(
                    [
                        {
                            "measure_name": name,
                            "success": True,
                            "sql_expr": "SUM(source.a)",
                            "dax_class": "translatable_direct",
                        }
                    ]
                ),
                "usage": {},
            }

        async def go():
            # Force one measure per batch so topo ordering yields distinct calls.
            with (
                patch.object(dax_llm_endpoint, "call_llm", new=fake_call),
                patch.object(d, "_dax_llm_batch_size", return_value=1),
            ):
                # child listed first, but topo_priority puts parent (rank 0) before child (rank 1)
                await d.translate_batch_with_llm(
                    [child, parent],
                    "t",
                    set(),
                    {},
                    model="x",
                    topo_priority={"Parent": 0, "Child": 1},
                )

        asyncio.run(go())
        # parent must be attempted before child
        assert seen_order.index("Parent") < seen_order.index("Child")


class TestTableContext:
    """Per-measure fact-table context in the user prompt (not the cached prefix)."""

    def test_context_in_prompt(self):
        from src.services.tools.metric_view_utils.dax_llm_fallback import (
            _build_user_prompt,
        )

        p = _build_user_prompt(
            "Total",
            "SUM(Sales[amt])",
            set(),
            {},
            table_context="- source table: cat.sch.fact_sales\n- fact source columns: amt, qty",
        )
        assert "cat.sch.fact_sales" in p
        assert "Fact table context" in p
        assert "do not invent column names" in p

    def test_context_absent_when_empty(self):
        from src.services.tools.metric_view_utils.dax_llm_fallback import (
            _build_user_prompt,
        )

        p = _build_user_prompt("Total", "SUM(Sales[amt])", set(), {})
        assert "Fact table context" not in p

    def test_same_dax_different_context_caches_separately(self):
        import asyncio
        import json
        from collections import OrderedDict

        from src.services.tools.metric_view_utils import dax_llm_fallback as d
        from src.services.tools.metric_view_utils.data_classes import TranslationResult

        def mk():
            return TranslationResult(
                original_name="M",
                measure_name="m",
                dax_expression="SUM(t[c])",
                sql_expr="",
                is_translatable=False,
                skip_reason="",
                confidence="",
                category="",
            )

        calls = {"n": 0}

        async def fake_call(prompt, sysp, model):
            calls["n"] += 1
            return {
                "content": json.dumps({"success": True, "sql_expr": "SUM(source.c)"}),
                "usage": {},
            }

        async def go():
            cache = OrderedDict()
            with patch.object(dax_llm_endpoint, "call_llm", new=fake_call):
                await d.translate_with_llm(
                    mk(), "t", set(), {}, cache=cache, table_context="ctx-A"
                )
                await d.translate_with_llm(
                    mk(), "t", set(), {}, cache=cache, table_context="ctx-B"
                )

        asyncio.run(go())
        # different table context → two distinct cache keys → two LLM calls
        assert calls["n"] == 2


class TestDomainContextInjection:
    """Customer-supplied free-text domain context is appended to the translation
    prompt (both single and batch) and omitted cleanly when absent."""

    def test_single_prompt_includes_domain_context(self):
        prompt = _build_user_prompt(
            "Sales",
            "SUM(x)",
            {"a"},
            {},
            table_context="tc",
            domain_context="CTS = cost to supply; fiscal calendar is 4-4-5",
        )
        assert "Domain context" in prompt
        assert "CTS = cost to supply" in prompt

    def test_batch_prompt_includes_domain_context(self):
        m = _tr("Sales", "SUM(x)", "sales")
        prompt = _build_batch_user_prompt(
            [m], {"a"}, table_context="tc", domain_context="POH = production overhead"
        )
        assert "Domain context" in prompt
        assert "POH = production overhead" in prompt

    def test_no_domain_context_omits_the_block(self):
        m = _tr("Sales", "SUM(x)", "sales")
        assert "Domain context" not in _build_batch_user_prompt(
            [m], {"a"}, table_context="tc"
        )
        assert "Domain context" not in _build_user_prompt("Sales", "SUM(x)", {"a"}, {})


class TestTimeIntelligenceRule:
    """Time-intelligence is translatable via window functions, but WHETHER to do
    it this run is gated on reconciliation (the validator) via a per-run directive."""

    def test_sql_rules_describe_the_window_form(self):
        from src.services.tools.metric_view_utils.dax_llm_fallback import _SQL_RULES

        assert "TIME-INTELLIGENCE" in _SQL_RULES
        assert "SAMEPERIODLASTYEAR" in _SQL_RULES
        assert "LAG(" in _SQL_RULES
        # the rule now defers the WHETHER to the per-run directive
        assert "directive" in _SQL_RULES

    def test_rule_reaches_the_system_prompt(self):
        from src.services.tools.metric_view_utils import dax_llm_fallback as m

        assert "TIME-INTELLIGENCE" in m._OUTPUT_CONTRACT

    def test_directive_enabled_tells_model_to_translate(self):
        from src.services.tools.metric_view_utils.dax_llm_prompt_builders import (
            _time_intel_directive,
        )

        d = _time_intel_directive(True)
        assert "ENABLED" in d
        assert "do NOT decline" in d
        assert "SAMEPERIODLASTYEAR" in d

    def test_directive_disabled_tells_model_to_decline(self):
        from src.services.tools.metric_view_utils.dax_llm_prompt_builders import (
            _time_intel_directive,
        )

        d = _time_intel_directive(False)
        assert "NOT validated" in d
        assert "DECLINE" in d
        assert "architecture_change" in d

    def test_batch_prompt_gates_on_the_flag(self):
        m = _tr(
            "PY Sales",
            "CALCULATE([Sales], SAMEPERIODLASTYEAR('Cal'[Date]))",
            "py_sales",
        )
        on = _build_batch_user_prompt(
            [m], {"sales"}, table_context="t", time_intel_enabled=True
        )
        off = _build_batch_user_prompt(
            [m], {"sales"}, table_context="t", time_intel_enabled=False
        )
        assert "ENABLED this run" in on and "do NOT decline" in on
        assert "NOT validated this run" in off and "DECLINE" in off
