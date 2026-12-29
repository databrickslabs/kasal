"""intent_result: what a model's classification becomes before it is routed."""

from src.services.chat.intent_result import cached_intent, normalize_llm_result
from src.services.chat.intent_rules import analyze_message_semantics

TOOLS = [{"title": "Web Search"}, {"title": "Genie"}]


def _normalized(result, message="build a research crew", chat_mode=False):
    normalize_llm_result(
        result, message, analyze_message_semantics(message), TOOLS, chat_mode
    )
    return result


def test_missing_fields_are_filled_and_confidence_clamped():
    result = _normalized({"intent": "generate_crew", "confidence": 1.4})

    assert result["confidence"] == 1.0
    assert result["suggested_prompt"] == "build a research crew"
    assert result["suggested_tools"] == []
    assert "semantic_analysis" in result["extracted_info"]
    assert result["source"] == "llm"


def test_an_unknown_intent_gives_way_to_the_semantic_suggestion():
    result = _normalized({"intent": "launch_rocket", "extracted_info": None})

    assert result["intent"] != "launch_rocket"
    assert isinstance(result["extracted_info"], dict)


def test_only_offered_tools_are_kept():
    result = _normalized(
        {"intent": "generate_crew", "suggested_tools": ["Genie", "Ghost Tool"]}
    )

    assert result["suggested_tools"] == ["Genie"]


def test_chat_mode_forces_a_crew_and_raises_the_confidence():
    result = _normalized(
        {"intent": "generate_task", "confidence": 0.4},
        message="create a task to summarise the news",
        chat_mode=True,
    )

    assert result["intent"] == "generate_crew"
    assert result["confidence"] == 0.95
    assert result["source"] == "llm+surface_override"


def test_a_cached_result_is_overridden_again():
    cached = {"intent": "generate_agent", "confidence": None}

    out = cached_intent("make an agent", cached, chat_mode=True, model="m")

    assert out["intent"] == "generate_crew"
    assert out["confidence"] == 0.95
    assert out["source"] == "cache+surface_override"


def test_a_cached_result_the_rule_agrees_with_is_left_alone():
    cached = {"intent": "generate_crew", "confidence": 0.7}

    out = cached_intent("build a research crew", cached, chat_mode=True, model="m")

    assert out == {"intent": "generate_crew", "confidence": 0.7, "source": "cache"}
