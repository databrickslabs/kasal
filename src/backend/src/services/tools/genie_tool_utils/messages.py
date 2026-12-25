"""Reading the Genie API's replies: ids, message status, and what a reply holds."""

from typing import Dict, Final, FrozenSet, List, Optional

from src.services.tools.genie_tool_utils.api_types import (
    GenieAttachment,
    GenieConversationStart,
    GenieMessage,
    GenieQueryResult,
)

#: What a message status means, for the poll log and the agent.
STATUS_MESSAGES: Final[Dict[str, str]] = {
    "FAILED": "Genie query failed. This may be due to invalid syntax, permission issues, or data access problems.",
    "CANCELLED": "Query was cancelled by the system or user.",
    "QUERY_RESULT_EXPIRED": "Query results have expired. Please retry your question.",
    "EXECUTING_QUERY": "Executing SQL query...",
    "COMPILING_QUERY": "Compiling SQL query...",
    "IN_PROGRESS": "Processing your question...",
}

#: Statuses after which polling stops with an error.
FAILED_STATUSES: Final[FrozenSet[str]] = frozenset(
    {"FAILED", "CANCELLED", "QUERY_RESULT_EXPIRED"}
)


def message_id_of(data: GenieConversationStart) -> Optional[str]:
    """The message id, wherever this API version put it."""
    if "message_id" in data:
        return data["message_id"]
    if "id" in data:
        return data["id"]
    if "message" in data and "id" in data["message"]:
        return data["message"]["id"]
    return None


def conversation_id_of(data: GenieConversationStart) -> Optional[str]:
    """The conversation id, wherever this API version put it."""
    if "conversation_id" in data:
        return data["conversation_id"]
    if "conversation" in data and "id" in data["conversation"]:
        return data["conversation"]["id"]
    return None


def status_text(status: Optional[str]) -> str:
    """A readable line for one poll's status."""
    return STATUS_MESSAGES.get(status or "", f"Status: {status}")


def failure_answer(status: str, message: GenieMessage) -> str:
    """What the agent is told when Genie stops with a failed status.

    Genie's own error (``MessageError.error``) is added when present, so the
    agent and the user see WHY and not only the generic status message.
    """
    error_msg = STATUS_MESSAGES.get(status, f"Query {status.lower()}")
    err = message.get("error")
    if isinstance(err, dict) and err.get("error"):
        error_msg = f"{error_msg}\nGenie error: {err['error']}"
    return error_msg


def query_statements(message: GenieMessage) -> List[Optional[str]]:
    """The SQL of each query attachment, in order (None where there is none).

    The field name varies across Genie API versions (``statement`` or
    ``query``), so either is accepted.
    """
    if "attachments" not in message:
        return []
    return [
        attachment["query"].get("statement") or attachment["query"].get("query")
        for attachment in message["attachments"]
        if "query" in attachment and isinstance(attachment["query"], dict)
    ]


def _is_new_text(attachment: GenieAttachment, question: str) -> bool:
    """A text attachment that says something other than the question itself."""
    if not ("text" in attachment and attachment["text"].get("content")):
        return False
    content = attachment["text"]["content"]
    return bool(content.strip() and content.strip() != question.strip())


def has_meaningful_text(message: GenieMessage, question: str) -> bool:
    """Whether Genie answered in words (not just echoed the question)."""
    if "attachments" not in message:
        return False
    # A list, not a generator: every attachment is read, as it always was.
    return any([_is_new_text(a, question) for a in message["attachments"]])


def has_query_rows(result: Optional[GenieQueryResult]) -> bool:
    """Whether the query result holds at least one row."""
    return (
        result is not None
        and "statement_response" in result
        and "result" in result["statement_response"]
        and "data_typed_array" in result["statement_response"]["result"]
        and len(result["statement_response"]["result"]["data_typed_array"]) > 0
    )


def genie_room_url(host: str, space_id: str) -> str:
    """The link that opens the space in the Databricks Genie UI."""
    base = host if str(host).startswith("http") else f"https://{host}"
    return f"{base}/genie/rooms/{space_id}"
