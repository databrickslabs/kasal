"""Pure helpers for the Genie tool (``tools/genie_tool.py``).

api_types  the parts of the Genie Conversation API's JSON the tool reads
messages   reading a reply: ids, message status, the SQL, whether rows came back
answer     the labelled answer (question, SQL, answer, result table, follow-ups)
"""

from src.services.tools.genie_tool_utils.answer import (
    AnswerContext,
    format_genie_answer,
)
from src.services.tools.genie_tool_utils.api_types import (
    GenieConversationRef,
    GenieConversationStart,
    GenieMessage,
    GenieQueryResult,
)
from src.services.tools.genie_tool_utils.messages import (
    FAILED_STATUSES,
    STATUS_MESSAGES,
    conversation_id_of,
    failure_answer,
    genie_room_url,
    has_meaningful_text,
    has_query_rows,
    message_id_of,
    query_statements,
    status_text,
)

__all__ = [
    "AnswerContext",
    "FAILED_STATUSES",
    "GenieConversationRef",
    "GenieConversationStart",
    "GenieMessage",
    "GenieQueryResult",
    "STATUS_MESSAGES",
    "conversation_id_of",
    "failure_answer",
    "format_genie_answer",
    "genie_room_url",
    "has_meaningful_text",
    "has_query_rows",
    "message_id_of",
    "query_statements",
    "status_text",
]
