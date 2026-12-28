"""The GEPA helpers PromptOptimizationService runs on: judge-model keys, grade parsing, the reflection bridge and the crew-doc pair."""

from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from src.services.prompt_optimization.gepa import reflection as gepa_reflection
from src.services.prompt_optimization.gepa.crew_doc import (
    _parse_crew_doc,
    _serialize_crew_doc,
)
from src.services.prompt_optimization.gepa.grading import _parse_grade_from_text
from src.services.prompt_optimization.gepa.judge_model import _stored_judge_model_to_key


class TestLLMManagerRouting:
    """All LLM calls route through LLMManager — this covers the pure helpers
    that replaced the old URI/env resolver."""

    def test_stored_judge_model_to_key_strips_uri_schemes(self):
        to_key = _stored_judge_model_to_key
        assert to_key("openai:/qwen-30b") == "qwen-30b"
        assert to_key("databricks:/databricks-llama-4-maverick") == (
            "databricks-llama-4-maverick"
        )
        assert to_key("deepseek:/deepseek-v4-pro") == "deepseek-v4-pro"
        assert to_key("bare-kasal-key") == "bare-kasal-key"
        assert to_key(None) is None
        assert to_key("") is None

    def test_parse_grade_from_text(self):
        parse = _parse_grade_from_text
        assert parse("Solid answer.\n7") == pytest.approx(0.7)
        assert parse("thinking 3 things...\nfinal grade: 9") == pytest.approx(0.9)
        # (10, 100] read as a percentage — clamping alone made "40" a perfect 10
        assert parse("40") == pytest.approx(0.4)
        assert parse("no digits here") is None
        assert parse("") is None

    def test_reflection_bridge_overrides_reflection_lm(self, monkeypatch):
        import sys
        import types

        calls = {}
        fake_gepa = types.ModuleType("gepa")

        def original_optimize(**kwargs):
            calls.update(kwargs)
            return "result"

        fake_gepa.optimize = original_optimize
        monkeypatch.setitem(sys.modules, "gepa", fake_gepa)

        gepa_reflection._install_gepa_reflection_bridge()
        assert getattr(fake_gepa.optimize, "_kasal_reflection_bridge", False)
        # Idempotent — a second install must not double-wrap.
        wrapped = fake_gepa.optimize
        gepa_reflection._install_gepa_reflection_bridge()
        assert fake_gepa.optimize is wrapped

        marker = object()
        gepa_reflection._GEPA_REFLECTION_STATE.reflection_fn = marker
        try:
            fake_gepa.optimize(reflection_lm="openai/placeholder")
            assert calls["reflection_lm"] is marker
        finally:
            gepa_reflection._GEPA_REFLECTION_STATE.reflection_fn = None

        # With no override armed, the caller's reflection_lm passes through.
        calls.clear()
        fake_gepa.optimize(reflection_lm="openai/placeholder")
        assert calls["reflection_lm"] == "openai/placeholder"

    def test_preflight_wraps_provider_errors(self):
        with (
            patch.object(
                gepa_reflection,
                "_sync_llm_completion",
                MagicMock(side_effect=RuntimeError("connection refused")),
            ),
            pytest.raises(ValueError, match="failed a test call"),
        ):
            gepa_reflection._preflight_reflection(MagicMock(), "dead-model", None, None)

    def test_reflection_fn_shapes_messages_and_params(self):
        captured = {}

        def fake_completion(loop, messages, model, max_tokens, **kwargs):
            captured.update(
                {
                    "messages": messages,
                    "model": model,
                    "max_tokens": max_tokens,
                    **kwargs,
                }
            )
            return "IMPROVED DOC"

        with patch.object(gepa_reflection, "_sync_llm_completion", fake_completion):
            fn = gepa_reflection._make_reflection_fn(
                MagicMock(), "qwen-30b", None, None
            )
            assert fn("improve this") == "IMPROVED DOC"
        assert captured["model"] == "qwen-30b"
        assert captured["temperature"] == 0.8
        assert captured["max_tokens"] == 6000
        # cache-buster system line + the actual prompt
        assert captured["messages"][0]["role"] == "system"
        assert "reflection request" in captured["messages"][0]["content"]
        assert captured["messages"][1] == {
            "role": "user",
            "content": "improve this",
        }
        # A second call must produce a DIFFERENT cache-buster.
        first_buster = captured["messages"][0]["content"]
        with patch.object(gepa_reflection, "_sync_llm_completion", fake_completion):
            fn = gepa_reflection._make_reflection_fn(
                MagicMock(), "qwen-30b", None, None
            )
            fn("improve this")
        assert captured["messages"][0]["content"] != first_buster


class TestCrewDocSerialization:
    """The serialize/parse pair is the GEPA mutation contract: candidates that
    survive parsing execute for real; everything else free-rejects."""

    @staticmethod
    def _crew():
        agent = SimpleNamespace(
            id="a1",
            role="Researcher",
            goal="Find facts",
            backstory="line1\nline2",
            group_id=None,
        )
        task = SimpleNamespace(
            id="t1",
            description="Do the research",
            expected_output="A table",
            group_id=None,
        )
        return [agent], [task]

    def test_round_trip_preserves_fields_and_keys(self):
        agents, tasks = self._crew()
        doc, keys = _serialize_crew_doc(agents, tasks)
        fields = _parse_crew_doc(doc)
        assert fields is not None
        assert set(fields) == set(keys)
        assert fields["agent.a1.role"] == "Researcher"
        assert fields["task.t1.expected_output"] == "A table"

    def test_multiline_field_survives_via_continuation_lines(self):
        agents, tasks = self._crew()
        doc, _ = _serialize_crew_doc(agents, tasks)
        fields = _parse_crew_doc(doc)
        assert fields["agent.a1.backstory"] == "line1\nline2"

    def test_doc_layout_uses_labeled_sections(self):
        agents, tasks = self._crew()
        doc, _ = _serialize_crew_doc(agents, tasks)
        assert "[AGENT a1]" in doc
        assert "[TASK t1]" in doc
        assert "ROLE: Researcher" in doc
        assert "EXPECTED_OUTPUT: A table" in doc

    def test_label_before_any_entity_is_rejected(self):
        assert _parse_crew_doc("ROLE: orphan") is None

    def test_plain_prose_is_rejected(self):
        assert _parse_crew_doc("Here is a better prompt for you.") is None

    def test_json_blob_is_rejected(self):
        assert _parse_crew_doc('{"instruction": "be better"}') is None

    def test_empty_doc_is_rejected(self):
        assert _parse_crew_doc("") is None
        assert _parse_crew_doc(None) is None

    def test_mutated_doc_with_changed_key_set_detectable(self):
        # A mutation that drops a section parses, but the key set differs —
        # the caller compares against expected_keys and rejects for free.
        agents, tasks = self._crew()
        _, keys = _serialize_crew_doc(agents, tasks)
        partial = "[AGENT a1]\nROLE: Only role"
        fields = _parse_crew_doc(partial)
        assert fields is not None
        assert set(fields) != set(keys)
