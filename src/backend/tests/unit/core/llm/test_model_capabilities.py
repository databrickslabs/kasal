"""Per-model capability, and why it cannot be inferred.

Every value asserted here was MEASURED against a live Databricks workspace on
2026-08-05 by sending an invalid value and reading the enum the endpoint named in
its own error ("Supported values are: ...", "expected one of ..."). That method
matters: provider docs describe the DIRECT API, Databricks serving lags and
diverges, and the two disagreed. OpenAI's docs give ONE reasoning_effort scale;
the served models report FOUR, split per model. Trusting the docs would have
shipped a UI offering values that 400.

The rule these tests defend: capability is per MODEL, never per family. A regex
over a model name looks right and is wrong in both directions —
`claude-(opus|sonnet|haiku)-4-\\d` would send `thinking: {"type": "enabled"}` to
opus-4-7/4-8, which reject it, and a single effort list would send "minimal" to
gpt-5-1, which rejects that.
"""

import pytest

from src.core.llm.model_capabilities import (
    ReasoningStyle,
    allowed_efforts,
    model_capability,
    reasoning_style,
    refused_params,
)


class TestReasoningStyle:
    @pytest.mark.parametrize(
        "model,expected",
        [
            # Anthropic MANUAL: a token budget.
            ("databricks-claude-opus-4-1", ReasoningStyle.TOKEN_BUDGET),
            ("databricks-claude-opus-4-5", ReasoningStyle.TOKEN_BUDGET),
            ("databricks-claude-opus-4-6", ReasoningStyle.TOKEN_BUDGET),
            ("databricks-claude-sonnet-4-5", ReasoningStyle.TOKEN_BUDGET),
            ("databricks-claude-haiku-4-5", ReasoningStyle.TOKEN_BUDGET),
            # Anthropic ADAPTIVE. opus-4-7/4-8 land HERE despite the "4.x"
            # version — the split does not follow the version number, which is
            # exactly why a regex cannot express it.
            ("databricks-claude-opus-4-7", ReasoningStyle.ADAPTIVE_EFFORT),
            ("databricks-claude-opus-4-8", ReasoningStyle.ADAPTIVE_EFFORT),
            ("databricks-claude-opus-5", ReasoningStyle.ADAPTIVE_EFFORT),
            ("databricks-claude-opus-5-5", ReasoningStyle.ADAPTIVE_EFFORT),
            ("claude-opus-5-5", ReasoningStyle.ADAPTIVE_EFFORT),
            ("databricks-claude-fable-5", ReasoningStyle.ADAPTIVE_EFFORT),
            # reasoning_effort, no thinking block.
            ("databricks-gpt-5", ReasoningStyle.REASONING_EFFORT),
            ("databricks-gemini-3-1-pro", ReasoningStyle.REASONING_EFFORT),
            ("databricks-gpt-6-astra", ReasoningStyle.REASONING_EFFORT),
            ("databricks-gpt-6-sol", ReasoningStyle.REASONING_EFFORT),
            ("databricks-gpt-6-luna", ReasoningStyle.REASONING_EFFORT),
            ("databricks-gpt-5-5-pro", ReasoningStyle.REASONING_EFFORT),
            ("databricks-gemini-3-8-flash", ReasoningStyle.REASONING_EFFORT),
            ("databricks-grok-4-6", ReasoningStyle.REASONING_EFFORT),
            ("databricks-glm-5-3", ReasoningStyle.REASONING_EFFORT),
            ("databricks-kimi-k3", ReasoningStyle.REASONING_EFFORT),
            ("databricks-deepseek-v4-pro-0813", ReasoningStyle.REASONING_EFFORT),
            # Thinking arrives with nothing requested.
            ("databricks-inkling", ReasoningStyle.REASONING_EFFORT),
            ("databricks-kimi-k2-7-code", ReasoningStyle.UNPROMPTED),
            # Always reasons; the endpoint rejects every reasoning control.
            ("databricks-gemini-4-argon", ReasoningStyle.UNPROMPTED),
        ],
    )
    def test_style(self, model, expected):
        assert reasoning_style(model) is expected

    @pytest.mark.parametrize(
        "model",
        [
            None,
            "",
            "databricks-llama-4-maverick",
            "databricks-gemma-3-12b",
            # 2.5 exposes nothing; only the 3.x line takes reasoning_effort.
            "databricks-gemini-2-5-flash",
        ],
    )
    def test_models_with_no_reasoning_surface(self, model):
        """None is the safe answer: the caller sends nothing and the model behaves
        exactly as it did before this registry existed."""
        assert reasoning_style(model) is None
        assert allowed_efforts(model) == ()


class TestAllowedEfforts:
    """Effort scales are model-specific; one global list cannot represent them."""

    @pytest.mark.parametrize(
        "model,expected",
        [
            # Endpoint: "expected one of `low`, `medium`, `high`, `xhigh`, `max`".
            ("databricks-claude-opus-5", ("low", "medium", "high", "xhigh", "max")),
            # Databricks documents the same five for Opus 5.5.
            ("databricks-claude-opus-5-5", ("low", "medium", "high", "xhigh", "max")),
            ("databricks-claude-fable-5", ("low", "medium", "high", "xhigh", "max")),
            # "Supported values are: 'minimal', 'low', 'medium', and 'high'."
            ("databricks-gpt-5", ("minimal", "low", "medium", "high")),
            ("databricks-gpt-5-mini", ("minimal", "low", "medium", "high")),
            ("databricks-gpt-5-nano", ("minimal", "low", "medium", "high")),
            # gpt-5-1 swaps "minimal" for "none" — same family, different enum.
            ("databricks-gpt-5-1", ("none", "low", "medium", "high")),
            # The 5-2/5-4/5-6 line adds "xhigh".
            ("databricks-gpt-5-2", ("none", "low", "medium", "high", "xhigh")),
            ("databricks-gpt-5-4-mini", ("none", "low", "medium", "high", "xhigh")),
            ("databricks-gpt-5-6-sol", ("none", "low", "medium", "high", "xhigh")),
            ("databricks-gpt-5-5", ("none", "low", "medium", "high", "xhigh")),
            ("databricks-gpt-5-5-pro", ("medium", "high", "xhigh")),
            ("databricks-gpt-6-astra", ("low", "medium", "high", "xhigh", "max")),
            # Databricks: Sol/Luna accept "none"; Astra rejects it.
            (
                "databricks-gpt-6-sol",
                ("none", "low", "medium", "high", "xhigh", "max"),
            ),
            (
                "databricks-gpt-6-luna",
                ("none", "low", "medium", "high", "xhigh", "max"),
            ),
            ("databricks-gemini-3-8-flash", ("low", "medium", "high")),
            # Measured: the endpoint 400s on reasoning_effort at any value.
            ("databricks-gemini-4-argon", ()),
            ("databricks-gemini-3-1-pro", ("minimal", "low", "medium", "high")),
            ("databricks-grok-4-6", ("low", "medium", "high", "xhigh")),
            ("databricks-glm-5-3", ("low", "high", "max")),
            ("databricks-kimi-k3", ("none", "low", "high", "max")),
            (
                "databricks-inkling",
                ("minimal", "low", "medium", "high", "xhigh", "max"),
            ),
        ],
    )
    def test_scale(self, model, expected):
        assert allowed_efforts(model) == expected

    def test_manual_models_have_no_effort_scale(self):
        """Their depth is the budget; an effort would be an unknown parameter."""
        assert allowed_efforts("databricks-claude-sonnet-4-5") == ()

    def test_the_scales_really_do_differ(self):
        """Guards the whole design: if these ever collapse to one list, the
        per-model lookup was pointless and someone has flattened it."""
        scales = {
            allowed_efforts(m)
            for m in (
                "databricks-claude-opus-5",
                "databricks-gpt-5",
                "databricks-gpt-5-1",
                "databricks-gpt-5-2",
                "databricks-gemini-3-1-pro",
            )
        }
        assert len(scales) == 4


class TestRefusedParams:
    """Ordinary sampling knobs are refused per model too — the reason the Edit
    Model dialog offered `temperature` on a model that answers it with a 400."""

    def test_adaptive_claude_refuses_all_four(self):
        assert set(refused_params("databricks-claude-opus-5")) == {
            "temperature",
            "top_p",
            "frequency_penalty",
            "presence_penalty",
        }

    def test_gpt5_also_refuses_stop(self):
        assert "stop" in refused_params("databricks-gpt-5")

    @pytest.mark.parametrize("model", ["databricks-claude-opus-5-5", "claude-opus-5-5"])
    def test_opus_5_5_refuses_temperature(self, model):
        """Anthropic removed temperature/top_p/top_k on Opus 5.5 (a 400)."""
        from src.core.llm.request_params import model_rejects_temperature

        assert set(refused_params(model)) == {
            "temperature",
            "top_p",
            "frequency_penalty",
            "presence_penalty",
        }
        assert model_rejects_temperature(model) is True


class TestNameMatching:
    @pytest.mark.parametrize(
        "model",
        [
            "databricks-claude-opus-5",  # Kasal key
            "global.anthropic.claude-opus-5",  # served name
            "openai/claude-opus-5",  # provider-prefixed
            "CLAUDE-OPUS-5",  # case
        ],
    )
    def test_the_shapes_a_model_name_arrives_in(self, model):
        assert reasoning_style(model) is ReasoningStyle.ADAPTIVE_EFFORT

    def test_specific_wins_over_generic(self):
        """ "gpt-5-1" contains "gpt-5". Matching the shorter fragment first would
        hand gpt-5-1 an enum that rejects its own values."""
        assert allowed_efforts("databricks-gpt-5-1") != allowed_efforts(
            "databricks-gpt-5"
        )
        assert "none" in allowed_efforts("databricks-gpt-5-1")
        assert "none" not in allowed_efforts("databricks-gpt-5")

    def test_opus_5_5_gets_its_own_record_not_opus_5s(self):
        """ "claude-opus-5" is a substring of "claude-opus-5-5". Opus 5.5 must hit
        its own entry: its evidence is documented, not Opus 5's live probe."""
        opus_5 = model_capability("databricks-claude-opus-5")
        opus_5_5 = model_capability("databricks-claude-opus-5-5")
        assert opus_5 is not None and opus_5_5 is not None
        assert opus_5_5 is not opus_5
        assert opus_5.evidence == "measured"
        assert opus_5_5.evidence == "documented"
        assert model_capability("claude-opus-5-5") is opus_5_5

    @pytest.mark.parametrize("variant", ["sol", "luna"])
    def test_databricks_gpt6_gets_databricks_record(self, variant):
        """ "gpt-6-sol" is a substring of "databricks-gpt-6-sol": the Databricks
        endpoint must hit the Databricks-sourced record, not the direct-OpenAI
        one, and never Astra's (which rejects "none")."""
        databricks = model_capability(f"databricks-gpt-6-{variant}")
        direct = model_capability(f"gpt-6-{variant}")
        astra = model_capability("databricks-gpt-6-astra")
        assert databricks is not None and direct is not None
        assert databricks is not direct
        assert databricks is not astra
        assert "docs.databricks.com" in databricks.source
        assert "developers.openai.com" in direct.source
        assert model_capability(f"databricks/databricks-gpt-6-{variant}") is (
            databricks
        )
        assert "none" not in allowed_efforts("databricks-gpt-6-astra")


class TestEveryEntryIsSourced:
    def test_no_entry_ships_without_evidence(self):
        """These are claims about someone else's API. An unsourced one is a guess,
        and guesses here were wrong twice before the registry existed."""
        for model in (
            "databricks-claude-opus-5",
            "databricks-claude-opus-5-5",
            "databricks-claude-sonnet-4-5",
            "databricks-gpt-5",
            "databricks-gemini-3-1-pro",
            "databricks-inkling",
            "databricks-gpt-6-astra",
            "databricks-gpt-6-sol",
            "databricks-gpt-6-luna",
            "databricks-gemini-3-8-flash",
            "databricks-gemini-4-argon",
            "databricks-glm-5-3",
        ):
            capability = model_capability(model)
            assert capability is not None
            assert capability.source, model
            assert capability.evidence in ("measured", "documented"), model
            assert capability.note, model

    def test_gpt5_is_marked_as_not_returning_text(self):
        """It reasons and bills for it; the trace is simply not retrievable over
        chat completions. Recording that stops it reading as a bug."""
        capability = model_capability("databricks-gpt-5")
        assert capability is not None
        assert capability.returns_text is False


class TestDecember2026Models:
    """Measured 2026-12-15 against the live endpoints, on the route Kasal uses
    (Responses API for GPT-6.1, Unity Gateway for the system.ai.* models)."""

    @pytest.mark.parametrize(
        "model,expected",
        [
            # Databricks documents low/medium/high; xhigh/max are not offered.
            ("databricks-claude-haiku-5-5", ("low", "medium", "high")),
            ("databricks-claude-sonnet-5-5", ("low", "medium", "high", "xhigh", "max")),
            ("system.ai.claude-fable-5-2", ("low", "medium", "high", "xhigh", "max")),
            # Responses API: Sol rejects "none", Terra accepts it.
            ("databricks-gpt-6-1-sol", ("low", "medium", "high", "xhigh", "max")),
            (
                "databricks-gpt-6-1-terra",
                ("none", "low", "medium", "high", "xhigh", "max"),
            ),
            ("databricks-grok-4-7", ("low", "medium", "high", "xhigh")),
            ("system.ai.glm-5-4", ("low", "high", "max")),
            ("system.ai.kimi-k3-1-pro", ("none", "low", "high", "max")),
            (
                "system.ai.deepseek-v4-1-flash-1017",
                ("none", "low", "high", "xhigh", "max"),
            ),
            # The gateway 400s on reasoning_effort at any value, as on Argon.
            ("system.ai.gemini-4-neon", ()),
            ("system.ai.gemini-4-carbon", ()),
            ("system.ai.gemini-4-hydrogen", ()),
        ],
    )
    def test_scale(self, model, expected):
        assert allowed_efforts(model) == expected

    @pytest.mark.parametrize(
        "model",
        [
            "databricks-claude-haiku-5-5",
            "databricks-claude-sonnet-5-5",
            "system.ai.claude-fable-5-2",
            "databricks-gpt-6-1-sol",
            "databricks-gpt-6-1-terra",
            "system.ai.gemini-4-neon",
            "system.ai.gemini-4-carbon",
            "system.ai.gemini-4-hydrogen",
        ],
    )
    def test_temperature_is_never_sent_where_it_400s(self, model):
        from src.core.llm.request_params import model_rejects_temperature

        assert "temperature" in refused_params(model)
        assert model_rejects_temperature(model)

    @pytest.mark.parametrize(
        "model",
        [
            "databricks-grok-4-7",
            "system.ai.glm-5-4",
            "system.ai.kimi-k3-1-pro",
            "system.ai.deepseek-v4-1-flash-1017",
        ],
    )
    def test_temperature_is_kept_where_it_is_accepted(self, model):
        assert "temperature" not in refused_params(model)

    def test_haiku_5_5_takes_adaptive_thinking(self):
        assert reasoning_style("databricks-claude-haiku-5-5") is (
            ReasoningStyle.ADAPTIVE_EFFORT
        )
