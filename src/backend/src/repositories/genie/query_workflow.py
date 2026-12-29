"""Asking Genie a question end to end: send it, wait for the answer, read it.

``GenieRepository`` inherits :class:`GenieQueryWorkflow`. The workflow only
strings together the repository's own conversation calls, so it reaches them
through ``_GenieMessages``, the part of the repository it needs.
"""

import asyncio
import logging
import time
from typing import Optional, Protocol

from src.schemas.genie import (
    GenieExecutionRequest,
    GenieExecutionResponse,
    GenieGetMessageStatusRequest,
    GenieGetQueryResultRequest,
    GenieMessageStatus,
    GenieQueryResult,
    GenieQueryStatus,
    GenieSendMessageRequest,
    GenieSendMessageResponse,
)

logger = logging.getLogger(__name__)

_DEFAULT_TIMEOUT_SECONDS = 120
_DEFAULT_MAX_RETRIES = 3
_POLL_INTERVAL_SECONDS = 2
_PREVIEW_ROWS = 5


class _GenieMessages(Protocol):
    """The conversation calls the workflow strings together."""

    async def send_message(
        self, request: GenieSendMessageRequest
    ) -> Optional[GenieSendMessageResponse]: ...

    async def get_message_status(
        self, request: GenieGetMessageStatusRequest
    ) -> Optional[GenieMessageStatus]: ...

    async def get_query_result(
        self, request: GenieGetQueryResultRequest
    ) -> Optional[GenieQueryResult]: ...

    def _extract_response_text(self, query_result: GenieQueryResult) -> str: ...

    async def _read_answer(
        self, space_id: str, sent: GenieSendMessageResponse
    ) -> Optional[GenieExecutionResponse]: ...

    async def _wait_for_answer(
        self, request: GenieExecutionRequest, sent: GenieSendMessageResponse
    ) -> GenieExecutionResponse: ...


def _failed(sent: GenieSendMessageResponse, error: str) -> GenieExecutionResponse:
    """A failed answer to a message that was sent."""
    return GenieExecutionResponse(
        conversation_id=sent.conversation_id,
        message_id=sent.message_id,
        status=GenieQueryStatus.FAILED,
        error=error,
    )


class GenieQueryWorkflow:
    """``execute_query`` and the steps it takes."""

    async def execute_query(
        self: _GenieMessages, request: GenieExecutionRequest
    ) -> GenieExecutionResponse:
        """
        Execute a complete Genie query workflow.
        Sends a message and waits for the result.

        Args:
            request: Execution request

        Returns:
            GenieExecutionResponse with the result
        """
        try:
            sent = await self.send_message(
                GenieSendMessageRequest(
                    space_id=request.space_id,
                    conversation_id=request.conversation_id,
                    message=request.question,
                )
            )

            if not sent:
                return GenieExecutionResponse(
                    conversation_id="",
                    message_id="",
                    status=GenieQueryStatus.FAILED,
                    error="Failed to send message to Genie",
                )

            return await self._wait_for_answer(request, sent)

        except Exception as e:
            logger.error("Error executing query: %s", e, exc_info=True)
            return GenieExecutionResponse(
                conversation_id=request.conversation_id or "",
                message_id="",
                status=GenieQueryStatus.FAILED,
                error=str(e),
            )

    async def _wait_for_answer(
        self: _GenieMessages,
        request: GenieExecutionRequest,
        sent: GenieSendMessageResponse,
    ) -> GenieExecutionResponse:
        """Poll the message until it is answered, fails too often, or times out.

        A completed message whose result is neither a success nor a failure yet
        is polled again.
        """
        start_time = time.time()
        timeout = request.timeout or _DEFAULT_TIMEOUT_SECONDS
        retry_count = 0
        max_retries = request.max_retries or _DEFAULT_MAX_RETRIES

        while (time.time() - start_time) < timeout:
            status = await self.get_message_status(
                GenieGetMessageStatusRequest(
                    space_id=request.space_id,
                    conversation_id=sent.conversation_id,
                    message_id=sent.message_id,
                )
            )

            if status == GenieMessageStatus.COMPLETED:
                answer = await self._read_answer(request.space_id, sent)
                if answer is not None:
                    return answer

            elif status == GenieMessageStatus.FAILED:
                retry_count += 1
                if retry_count >= max_retries:
                    return _failed(sent, "Message processing failed")
                logger.warning("Message failed, retry %s/%s", retry_count, max_retries)

            await asyncio.sleep(_POLL_INTERVAL_SECONDS)

        return _failed(sent, f"Query timed out after {timeout} seconds")

    async def _read_answer(
        self: _GenieMessages, space_id: str, sent: GenieSendMessageResponse
    ) -> Optional[GenieExecutionResponse]:
        """The answer to a completed message, or None while its query still runs."""
        query_result = await self.get_query_result(
            GenieGetQueryResultRequest(
                space_id=space_id,
                conversation_id=sent.conversation_id,
                message_id=sent.message_id,
            )
        )
        if query_result and query_result.status == GenieQueryStatus.SUCCESS:
            return GenieExecutionResponse(
                conversation_id=sent.conversation_id,
                message_id=sent.message_id,
                status=GenieQueryStatus.SUCCESS,
                result=self._extract_response_text(query_result),
                query_result=query_result,
            )
        if query_result and query_result.status == GenieQueryStatus.FAILED:
            return _failed(sent, query_result.error or "Query failed")
        return None

    def _extract_response_text(self, query_result: GenieQueryResult) -> str:
        """
        Extract readable response text from query result.

        Args:
            query_result: The query result

        Returns:
            Formatted response text
        """
        response_parts = []

        # Add main result if available
        if query_result.result:
            if isinstance(query_result.result, str):
                response_parts.append(query_result.result)
            elif isinstance(query_result.result, dict):
                response_parts.append(str(query_result.result))

        # Add SQL query if available
        if query_result.sql:
            response_parts.append(f"SQL Query:\n{query_result.sql}")

        # Add data summary if available
        if query_result.data and query_result.columns:
            response_parts.append(f"Results: {query_result.row_count} rows")
            # Add first few rows as preview
            if len(query_result.data) > 0:
                preview_rows = query_result.data[:_PREVIEW_ROWS]
                response_parts.append("Preview:")
                response_parts.extend(str(row) for row in preview_rows)

        return (
            "\n\n".join(response_parts)
            if response_parts
            else "No response content found"
        )
