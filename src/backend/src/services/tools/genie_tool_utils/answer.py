"""The labelled answer the Genie tool returns to the agent.

It surfaces the full Genie chain, so the trace shows the whole story and not
only the final data: the question, a plain-English description of the query,
the generated SQL, the natural-language answer, the result table with its
column headers (as Markdown, which the chat UI also renders as a table and a
chart), suggested follow-ups, and a link that opens the space in Databricks.
"""

from dataclasses import dataclass, field
from typing import Final, List, Literal, Optional, Tuple

from src.services.tools.genie_tool_utils.api_types import (
    GenieMessage,
    GenieQuery,
    GenieQueryResult,
    GenieRow,
)

#: Message fields that may carry the answer when no text attachment does.
_ANSWER_FIELDS: Final[Tuple[Literal["content", "response", "answer", "text"], ...]] = (
    "content",
    "response",
    "answer",
    "text",
)

#: Follow-up questions shown, at most.
_MAX_FOLLOW_UPS: Final = 5


@dataclass(frozen=True)
class AnswerContext:
    """What the answer is about, beyond Genie's own reply."""

    question: Optional[str] = None
    generated_sql: Optional[str] = None
    conversation_url: Optional[str] = None
    max_result_rows: int = 200


@dataclass
class _AttachmentExtras:
    """What the query and suggested-questions attachments add."""

    description: Optional[str] = None
    suggested_questions: List[str] = field(default_factory=list)
    row_count: Optional[int] = None
    truncated: Optional[bool] = None


def _read_query(query: GenieQuery, extras: _AttachmentExtras) -> None:
    if not extras.description and query.get("description"):
        extras.description = query.get("description")
    metadata = query.get("query_result_metadata")
    if isinstance(metadata, dict):
        if metadata.get("row_count") is not None:
            extras.row_count = metadata.get("row_count")
        if metadata.get("is_truncated") is not None:
            extras.truncated = metadata.get("is_truncated")


def _attachment_extras(message: GenieMessage) -> _AttachmentExtras:
    extras = _AttachmentExtras()
    for attachment in message.get("attachments") or []:
        query = attachment.get("query")
        if isinstance(query, dict):
            _read_query(query, extras)
        suggested = attachment.get("suggested_questions")
        if isinstance(suggested, dict) and isinstance(suggested.get("questions"), list):
            extras.suggested_questions.extend(
                [str(x) for x in suggested["questions"] if x]
            )
    return extras


def _lead_sections(
    question: Optional[str], description: Optional[str], generated_sql: Optional[str]
) -> List[str]:
    """The question asked, what the query does, and the SQL Genie ran."""
    parts = []
    if question and str(question).strip():
        parts.append(f"Question:\n{str(question).strip()}")
    if description and str(description).strip():
        parts.append(f"\nWhat the query does:\n{str(description).strip()}")
    if generated_sql and generated_sql.strip():
        parts.append(f"\nSQL Query:\n{generated_sql.strip()}")
    return parts


def _answer_text(message: GenieMessage) -> str:
    """The natural-language answer: a text attachment, else a message field."""
    for attachment in message.get("attachments") or []:
        text = attachment.get("text")
        if isinstance(text, dict) and text.get("content"):
            return text["content"]
    for name in _ANSWER_FIELDS:
        value = message.get(name)
        if value:
            return value
    return ""


def _markdown_cell(value: object) -> str:
    return (
        str(value if value is not None else "").replace("|", "\\|").replace("\n", " ")
    )


def _markdown_table(header_cells: List[str], rows: List[GenieRow]) -> List[str]:
    """Rows as a Markdown table — readable for the agent, and parsed by the
    chat UI into real visual components (a styled table and a bar chart)."""
    ncols = len(header_cells) or max(
        (len(r.get("values", []) or []) for r in rows), default=0
    )
    if not header_cells:
        header_cells = [f"col{i}" for i in range(ncols)]
    lines = [
        "| " + " | ".join(_markdown_cell(h) for h in header_cells) + " |",
        "| " + " | ".join(["---"] * ncols) + " |",
    ]
    for row in rows:
        values = row.get("values", []) or []
        cells = [
            _markdown_cell(values[i].get("str", "")) if i < len(values) else ""
            for i in range(ncols)
        ]
        lines.append("| " + " | ".join(cells) + " |")
    return lines


def _result_sections(
    result: Optional[GenieQueryResult],
    extras: _AttachmentExtras,
    has_answer: bool,
    max_rows: int,
) -> List[str]:
    """The result table, with headers and types from the manifest schema."""
    if not (result and "statement_response" in result):
        return []
    statement = result["statement_response"]
    data = statement.get("result", {}) or {}
    manifest = statement.get("manifest", {}) or {}
    columns = (manifest.get("schema", {}) or {}).get("columns", []) or []
    header_cells = [str(c.get("name") or f"col{i}") for i, c in enumerate(columns)]
    if not ("data_typed_array" in data and data["data_typed_array"]):
        return []

    rows = data["data_typed_array"]
    returned_rows = len(rows)
    # Prefer Genie's authoritative count/truncation flag over the length of
    # the (already-capped) returned array.
    total_rows = extras.row_count if extras.row_count is not None else returned_rows
    truncated = bool(extras.truncated) or returned_rows > max_rows
    if returned_rows > max_rows:
        rows = rows[:max_rows]

    parts = [] if has_answer else [f"\nQuery returned {total_rows} rows."]
    parts.append("\nQuery Results:")
    parts.extend(_markdown_table(header_cells, rows))
    if truncated:
        parts.append(
            f"Showing first {max_rows} of {total_rows} rows. "
            "Consider rephrasing your question to use aggregations "
            "(GROUP BY, SUM, COUNT, AVG, TOP N) to get a complete, summarized answer."
        )
    return parts


def _closing_sections(
    suggested_questions: List[str], conversation_url: Optional[str]
) -> List[str]:
    """Genie's suggested follow-ups, and the deep link to the space."""
    parts = []
    if suggested_questions:
        parts.append("\nSuggested follow-up questions:")
        parts.extend(f"- {q}" for q in suggested_questions[:_MAX_FOLLOW_UPS])
    if conversation_url:
        parts.append(f"\nOpen in Genie: {conversation_url}")
    return parts


def format_genie_answer(
    message: GenieMessage,
    result: Optional[GenieQueryResult],
    context: AnswerContext,
) -> str:
    """The answer for one completed Genie message (see the module docstring)."""
    extras = _attachment_extras(message)
    parts = _lead_sections(context.question, extras.description, context.generated_sql)

    text_response = _answer_text(message)
    has_answer = bool(
        text_response.strip()
        and text_response.strip() != message.get("content", "").strip()
    )
    if has_answer:
        parts.append(f"\nAnswer:\n{text_response}")

    parts.extend(_result_sections(result, extras, has_answer, context.max_result_rows))
    parts.extend(
        _closing_sections(extras.suggested_questions, context.conversation_url)
    )
    return "\n".join(parts) if parts else "No response content found"
