"""The composer never sends a model more of the answer than its limit.

The composer's user message is the whole answer. A run whose deliverable was
about 5 MB (about 1.8 M tokens) sent that to the default model after it
completed; the request was refused by every model and fallback. An answer over
the limit stays readable as markdown and no model is called.
"""

from src.services.a2ui.compose import (
    MAX_COMPOSER_INPUT_CHARS,
    compose_a2ui,
    load_catalog,
)

RICH_QUERY = "build a dashboard of the metrics"


def _recording_llm():
    calls: list[list[dict]] = []

    def llm(messages):
        calls.append(messages)
        return "{}"

    return llm, calls


def test_an_oversized_answer_makes_no_model_call_and_stays_markdown():
    llm, calls = _recording_llm()
    text = "row,value\n" + "x" * (MAX_COMPOSER_INPUT_CHARS + 1)

    surface = compose_a2ui(
        text,
        query=RICH_QUERY,
        llm_call=llm,
        catalog=load_catalog(),
    )

    assert calls == []
    assert surface["dataModel"]["md"] == text


def test_a_rich_answer_under_the_limit_still_reaches_the_composer():
    """Proves the rich path is live for these inputs, so the test above is
    checking the size gate and not an unrelated early return."""
    llm, calls = _recording_llm()
    text = "Revenue by region, as a table: " + "x" * 500

    compose_a2ui(
        text,
        query=RICH_QUERY,
        llm_call=llm,
        catalog=load_catalog(),
        retries=1,
    )

    assert len(calls) == 1
    assert calls[0][1]["content"] == text
