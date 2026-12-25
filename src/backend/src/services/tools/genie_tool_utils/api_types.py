"""The parts of the Genie Conversation API's JSON that the Genie tool reads.

Every key is optional (``total=False``): the field names differ between API
versions, and the readers in ``messages`` and ``answer`` check for each one.
These are static types only; nothing is validated at runtime.
"""

from typing import List, Optional, TypedDict


class GenieRef(TypedDict, total=False):
    """``{"id": ...}`` — a conversation or message referenced by id."""

    id: str


class GenieConversationStart(TypedDict, total=False):
    """The reply to start-conversation or to a follow-up message."""

    conversation_id: str
    conversation: GenieRef
    message_id: str
    id: str
    message: GenieRef


class GenieConversationRef(TypedDict):
    """Where the tool's question lives: its conversation and message ids."""

    conversation_id: Optional[str]
    message_id: Optional[str]


class GenieText(TypedDict, total=False):
    content: str


class GenieQueryResultMetadata(TypedDict, total=False):
    row_count: int
    is_truncated: bool


class GenieQuery(TypedDict, total=False):
    """A query attachment. The SQL is ``statement`` or ``query`` by API version."""

    description: str
    statement: str
    query: str
    query_result_metadata: GenieQueryResultMetadata


class GenieSuggestedQuestions(TypedDict, total=False):
    questions: List[str]


class GenieAttachment(TypedDict, total=False):
    text: GenieText
    query: GenieQuery
    suggested_questions: GenieSuggestedQuestions


class GenieMessageError(TypedDict, total=False):
    error: str


class GenieMessage(TypedDict, total=False):
    """A message's status and content (GET .../messages/{message_id})."""

    status: str
    error: GenieMessageError
    attachments: List[GenieAttachment]
    content: str
    response: str
    answer: str
    text: str


#: One result cell; the key is literally ``str``.
GenieCell = TypedDict("GenieCell", {"str": str}, total=False)


class GenieRow(TypedDict, total=False):
    values: List[GenieCell]


class GenieColumn(TypedDict, total=False):
    name: str


class GenieSchema(TypedDict, total=False):
    columns: List[GenieColumn]


class GenieManifest(TypedDict, total=False):
    schema: GenieSchema


class GenieResultData(TypedDict, total=False):
    data_typed_array: List[GenieRow]


class GenieStatementResponse(TypedDict, total=False):
    result: GenieResultData
    manifest: GenieManifest


class GenieQueryResult(TypedDict, total=False):
    """A message's SQL result (GET .../messages/{message_id}/query-result)."""

    statement_response: GenieStatementResponse
