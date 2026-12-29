"""The final answer in a crew's output, for the crew that runs after it.

Agent outputs often carry the whole thinking process followed by "Final Answer:".
Only the answer is passed on as the next crew's context.
"""

from typing import Protocol, runtime_checkable

_MARKER = "Final Answer"


@runtime_checkable
class _Indexable(Protocol):
    """Anything ``results[0]`` works on (a list or tuple of results, usually)."""

    def __getitem__(self, index: int) -> object: ...


def extract_final_answer(results: object) -> str:
    """
    Extract only the final answer from flow results, excluding the thinking process.

    CrewAI agent outputs often include the full thinking process followed by "Final Answer:".
    This function extracts only the final answer portion for cleaner context passing between
    crews in a flow.

    Args:
        results: Flow results which can be:
            - List of dicts with 'content' key
            - CrewOutput/TaskOutput object with 'raw' attribute
            - String
            - Other iterable

    Returns:
        str: The extracted final answer, or the full content if no "Final Answer:" marker found
    """
    if not results:
        return ""
    first_result = results[0] if isinstance(results, _Indexable) else results
    if isinstance(first_result, list):
        # Several content items: the final answer of each, joined.
        return "\n\n".join(_item_answers(first_result))
    return final_answer_part(_result_text(first_result))


def final_answer_part(content: str) -> str:
    """The text after the last "Final Answer:" (or "Final Answer"), else all of it."""
    if f"{_MARKER}:" in content:
        return content.split(f"{_MARKER}:")[-1].strip()
    if _MARKER in content:
        # No colon: drop a leading one (or a newline) after the marker.
        return content.split(_MARKER)[-1].strip().lstrip(":").strip()
    return content


def _item_answers(items: list[object]) -> list[str]:
    """The answer in each ``{"content": ...}`` item; a plain string as it is."""
    answers: list[str] = []
    for item in items:
        if isinstance(item, dict) and "content" in item:
            answers.append(final_answer_part(_text(item["content"])))
        elif isinstance(item, str):
            answers.append(item)
    return answers


def _result_text(result: object) -> str:
    """A result's text: its ``content``, its ``raw`` (Task/CrewOutput), or ``str()``."""
    if isinstance(result, dict) and "content" in result:
        return _text(result["content"])
    raw = getattr(result, "raw", None)
    if raw:
        return str(raw)
    return _text(result)


def _text(value: object) -> str:
    return value if isinstance(value, str) else str(value)
