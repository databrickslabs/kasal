import asyncio
import logging
from typing import Any, List, Optional, Type

import aiohttp
from pydantic import BaseModel, Field, PrivateAttr, field_validator

from src.services.tools.base import BaseTool
from src.services.tools.genie_tool_utils import (
    FAILED_STATUSES,
    AnswerContext,
    GenieConversationRef,
    GenieConversationStart,
    GenieMessage,
    GenieQueryResult,
    conversation_id_of,
    failure_answer,
    format_genie_answer,
    genie_room_url,
    has_meaningful_text,
    has_query_rows,
    message_id_of,
    query_statements,
    status_text,
)
from src.utils.sensitive_data_utils import mask_sensitive_headers
from src.utils.telemetry import KasalProduct, get_user_agent_header

# Configure logger
logger = logging.getLogger(__name__)


#: Fields of a dict-shaped question (LLM tool-call formats), in order of preference.
_QUESTION_KEYS = ("description", "text", "query", "question")

#: ``tool_config`` keys that carry the space id, in order of preference.
_SPACE_ID_KEYS = ("spaceId", "space", "space_id")


class GenieInput(BaseModel):
    """Input schema for Genie."""

    question: str = Field(..., description="The question to be answered using Genie.")

    @field_validator("question", mode="before")
    @classmethod
    def parse_question(cls, value: Any) -> Any:
        """
        Handle complex input formats for question, especially dictionaries
        that might come from LLM tools format.
        """
        # If it's already a string, return as is
        if isinstance(value, str):
            return value

        # A dict: its first question-like field, else the whole dict as text.
        if isinstance(value, dict):
            key = next((k for k in _QUESTION_KEYS if k in value), None)
            return value[key] if key is not None else str(value)

        # If it's any other type, convert to string
        return str(value)


_NO_SPACE_ID_ANSWER = """ERROR: Genie space ID is not configured!

Please configure the Genie space ID in the agent/task tool configuration when setting up the workflow.
To find your Genie space ID, go to your Databricks workspace and navigate to the Genie space.
"""

_EMPTY_QUESTION_ANSWER = """To use the GenieTool, provide a specific, focused business question.
Prefer aggregated queries over raw data dumps:
- "What are the top 10 customers by revenue?"
- "What is the total spend by campaign type for Q4 2023?"
- "What products have the highest profit margin?"
- "Show the average conversion rate by month"

Avoid broad questions like "show me all data" — use filters and aggregations to get actionable insights."""


def _http_error_answer(status: int, space_id: Optional[str]) -> str:
    """What the agent is told when a Genie call fails with an HTTP error."""
    if status in (403, 404):
        # Genie answers 404 for a space that does not exist AND for one the caller may
        # not see; the token itself was accepted, so it is not the token to blame.
        return (
            f"Genie space {space_id} was not found, or this identity has no access to "
            f"it (HTTP {status}). Check the space ID and that the space is shared with "
            "this user or service principal."
        )
    if status == 401:
        return (
            "HTTP Error 401 from the Databricks Genie API: the credential was "
            "rejected (invalid or expired)."
        )
    return (
        f"HTTP Error {status} when connecting to Databricks Genie API. "
        "Please verify your API token and permissions."
    )


class GenieTool(BaseTool):
    name: str = "GenieTool"
    description: str = (
        "A tool that uses Genie to query databases via natural language. "
        "IMPORTANT query guidelines:\n"
        "- ALWAYS prefer aggregated queries (SUM, COUNT, AVG, GROUP BY, TOP N) over fetching raw rows.\n"
        "- Ask for summaries, rankings, and computed metrics instead of full row dumps.\n"
        "- Use filters (date ranges, categories) to narrow results.\n"
        "- Only request raw/detailed rows when you need specific records (< 100 rows).\n"
        "Good: 'What are the top 10 campaigns by conversion rate in 2023?'\n"
        "Good: 'What is the total spend and average ROI by campaign type?'\n"
        "Bad: 'Show me all campaign data' (returns thousands of rows)\n"
        "Input should be a specific, focused business question."
    )
    # Add alternative names for the tool
    aliases: List[str] = ["Genie", "DatabricksGenie", "DataSearch"]
    args_schema: Type[BaseModel] = GenieInput
    _space_id: Optional[str] = PrivateAttr(default=None)
    _base_polling_delay: int = PrivateAttr(
        default=5
    )  # Base polling interval in seconds
    _max_polling_delay: int = PrivateAttr(
        default=30
    )  # Max delay for exponential backoff
    _polling_timeout_minutes: int = PrivateAttr(default=10)  # Total timeout in minutes
    _max_retries: int = PrivateAttr(default=120)  # 10 minutes at 5s intervals
    _enable_exponential_backoff: bool = PrivateAttr(
        default=True
    )  # Enable exponential backoff
    _backoff_after_seconds: int = PrivateAttr(
        default=120
    )  # Start backoff after 2 minutes
    _current_conversation_id: Optional[str] = PrivateAttr(default=None)
    # The permission probe lists spaces; once per tool is enough, not once per question.
    _permissions_checked: bool = PrivateAttr(default=False)
    _tool_id: int = PrivateAttr(default=35)  # Default tool ID
    _user_token: Optional[str] = PrivateAttr(default=None)  # For OBO authentication
    _group_id: Optional[str] = PrivateAttr(
        default=None
    )  # For PAT authentication fallback
    _call_count: int = PrivateAttr(
        default=0
    )  # Tracks how many times _run has been invoked
    _max_calls: int = PrivateAttr(
        default=5
    )  # Configurable call limit per tool instance
    _max_result_rows: int = PrivateAttr(default=200)  # Max rows returned per query

    def __init__(
        self,
        tool_config: Optional[dict] = None,
        tool_id: Optional[int] = None,
        token_required: bool = True,
        user_token: Optional[str] = None,
        group_id: Optional[str] = None,
        result_as_answer: bool = False,
    ):
        super().__init__(result_as_answer=result_as_answer)  # type: ignore[call-arg]  # pydantic plugin: defaults live on the subclass
        if tool_config is None:
            tool_config = {}

        logger.info(
            f"GenieTool.__init__ called with tool_config keys: {list(tool_config.keys()) if tool_config else []}"
        )

        # Configure polling parameters from tool_config
        if tool_config:
            self._apply_polling_config(tool_config)

        # Set tool ID if provided
        if tool_id is not None:
            self._tool_id = tool_id

        # Store user token for centralized auth
        if user_token:
            self._user_token = user_token
            logger.info("User token provided for centralized authentication")

        # CRITICAL: Store group_id for PAT authentication fallback
        # This is essential because UserContext doesn't propagate to CrewAI threads
        if group_id:
            self._group_id = group_id
            logger.info(
                f"Group ID provided for PAT authentication fallback: {group_id}"
            )
        else:
            logger.warning(
                "No group_id provided - PAT authentication may fail if user_token unavailable"
            )

        # Extract space_id from tool_config (ONLY config, never environment)
        if tool_config:
            self._apply_space_id(tool_config)

        # Validate space_id is configured
        if not self._space_id:
            logger.warning(
                "Genie space ID not configured in tool_config. Tool will fail when used."
            )

        # Log configuration
        logger.info("GenieTool Configuration:")
        logger.info(f"Tool ID: {self._tool_id}")
        logger.info(f"Space ID: {self._space_id}")
        logger.info(f"Has user token: {bool(self._user_token)}")
        logger.info(
            "Host and authentication will be obtained from databricks_auth module at runtime"
        )

    def _apply_polling_config(self, tool_config: dict) -> None:
        """Polling cadence and the per-instance call/row limits from tool_config."""
        self._base_polling_delay = tool_config.get("polling_delay", 5)
        self._max_polling_delay = tool_config.get("max_polling_delay", 30)
        self._polling_timeout_minutes = tool_config.get("timeout_minutes", 10)
        self._enable_exponential_backoff = tool_config.get("exponential_backoff", True)
        self._backoff_after_seconds = tool_config.get("backoff_after_seconds", 120)
        # Calculate max retries based on timeout and base delay
        self._max_retries = (
            self._polling_timeout_minutes * 60
        ) // self._base_polling_delay
        logger.info(
            f"Polling config: delay={self._base_polling_delay}s, timeout={self._polling_timeout_minutes}min, max_retries={self._max_retries}"
        )

        # Configure call limiter
        self._max_calls = tool_config.get("max_calls", 5)
        self._max_result_rows = tool_config.get("max_result_rows", 200)
        logger.info(
            f"Call limiter config: max_calls={self._max_calls}, max_result_rows={self._max_result_rows}"
        )

    def _apply_space_id(self, tool_config: dict) -> None:
        """The space id from the first space key present (a list: its first id)."""
        key = next((k for k in _SPACE_ID_KEYS if k in tool_config), None)
        if key is None:
            return
        value = tool_config[key]
        if key == "spaceId" and isinstance(value, list) and value:
            self._space_id = value[0]
            logger.info(f"Using spaceId from config (list): {self._space_id}")
            return
        self._space_id = value
        logger.info(f"Using {key} from config: {self._space_id}")

    def set_user_token(self, user_token: str) -> None:
        """Set user access token for OBO authentication."""
        self._user_token = user_token
        logger.info("User token set for centralized authentication")

    async def _get_workspace_url(self) -> str:
        """Get workspace URL from centralized databricks_auth module."""
        try:
            from src.utils.databricks_auth import _databricks_auth

            # Get workspace URL directly from the singleton
            workspace_url = await _databricks_auth.get_workspace_url()

            if not workspace_url:
                raise ValueError(
                    "Could not obtain workspace URL from databricks_auth module"
                )

            return workspace_url

        except Exception as e:
            logger.error(f"Failed to get workspace URL from databricks_auth: {e}")
            raise ValueError(f"Could not obtain workspace URL: {e}") from e

    def _make_url(self, workspace_url: str, path: str) -> str:
        """Create a full URL from workspace URL and path."""
        # Ensure workspace_url doesn't have trailing slash
        workspace_url = workspace_url.rstrip("/")

        # Ensure path starts with a slash
        if not path.startswith("/"):
            path = "/" + path

        # Ensure spaceId is used correctly
        if "{self._space_id}" in path:
            if not self._space_id:
                raise ValueError(
                    "Genie space ID is not configured. Please configure spaceId in tool_config."
                )
            path = path.replace("{self._space_id}", self._space_id)

        return f"{workspace_url}{path}"

    async def _get_auth_headers(self) -> Optional[dict]:
        """Get authentication headers using unified authentication."""
        try:
            from src.utils.databricks_auth import get_auth_context
            from src.utils.user_context import GroupContext, UserContext

            # CRITICAL: Set UserContext with group_id before calling get_auth_context()
            # This is necessary because Python's contextvars don't propagate to CrewAI threads
            # Without this, get_auth_context() cannot query ApiKeysService for PAT tokens
            if self._group_id:
                try:
                    # Create GroupContext with the group_id we have
                    group_context = GroupContext(
                        group_ids=[self._group_id],
                        group_email=f"{self._group_id}@tool_thread",
                        access_token=self._user_token,
                    )
                    UserContext.set_group_context(group_context)
                    logger.info(
                        f"[GenieTool] Set UserContext with group_id={self._group_id} for PAT authentication"
                    )
                except Exception as ctx_error:
                    logger.warning(
                        f"[GenieTool] Could not set UserContext: {ctx_error}"
                    )

            # Get unified auth context (handles OBO → SPN → the group's PAT)
            auth = await get_auth_context(user_token=self._user_token)

            if not auth:
                logger.error("No authentication method available")
                return None

            # Return headers from auth context with telemetry
            headers = auth.get_headers()
            headers.update(
                get_user_agent_header(KasalProduct.GENIE)
            )  # Kasal_genie User-Agent
            return headers
        except Exception as e:
            logger.error(f"Error getting auth headers: {e}")
            return None

    async def _test_token_permissions(self, headers: dict, workspace_url: str) -> bool:
        """Test if the token has proper permissions by trying a simple API call."""
        try:
            # Try to list Genie spaces to test permissions
            test_url = f"{workspace_url}/api/2.0/genie/spaces"

            logger.info(f"Testing token permissions with URL: {test_url}")

            # Log the token details for debugging
            auth_header = headers.get("Authorization", "")
            if auth_header.startswith("Bearer "):
                token = auth_header[7:]
                # SECURITY: never log token bytes (not even a preview). Length only.
                logger.info(
                    f"Token acquired for permission test (length: {len(token)})"
                )

                # Try to decode JWT to see scopes (if it's a JWT)
                if token.startswith("eyJ"):
                    try:
                        import base64
                        import json

                        # Decode JWT payload (without verification - just for debugging)
                        payload_part = token.split(".")[1]
                        # Add padding if needed
                        payload_part += "=" * (4 - len(payload_part) % 4)
                        payload = json.loads(base64.b64decode(payload_part))
                        logger.info(
                            f"Token scopes: {payload.get('scope', 'No scope found')}"
                        )
                        logger.info("Required scopes: sql, dashboards.genie")
                        # SECURITY: identity claims (subject / client_id) are only
                        # logged at DEBUG to avoid identity disclosure in prod logs.
                        logger.debug(
                            f"Token subject: {payload.get('sub', 'No subject found')}"
                        )
                        logger.debug(
                            f"Token client_id: {payload.get('client_id', 'No client_id found')}"
                        )

                        # A scope list is only a hint: "all-apis" (a CLI or U2M
                        # token) covers Genie, and a token without a scope claim is
                        # judged by the call below, not by its claims.
                        token_scopes = str(payload.get("scope") or "").split()
                        required_scopes = ["sql", "dashboards.genie"]
                        missing_scopes = [
                            scope
                            for scope in required_scopes
                            if scope not in token_scopes
                        ]
                        if (
                            token_scopes
                            and "all-apis" not in token_scopes
                            and missing_scopes
                        ):
                            logger.warning(
                                "Token scopes lack %s; the Genie call may be refused",
                                missing_scopes,
                            )

                    except Exception as jwt_error:
                        logger.warning(f"Could not decode JWT token: {jwt_error}")

            async with aiohttp.ClientSession() as session:
                async with session.get(
                    test_url, headers=headers, timeout=aiohttp.ClientTimeout(total=10)
                ) as response:
                    if response.status == 200:
                        logger.info("✅ Token has valid permissions for Genie API")
                        return True
                    elif response.status == 403:
                        error_text = await response.text()
                        logger.error(
                            "❌ 403 FORBIDDEN: Token lacks permissions for Genie API"
                        )
                        logger.error(f"❌ Response: {error_text}")
                        logger.error(
                            "❌ This confirms the OAuth scope issue - user token doesn't have sql/dashboards.genie scopes"
                        )
                        return False
                    else:
                        error_text = await response.text()
                        logger.warning(
                            f"Unexpected response when testing token: {response.status} - {error_text}"
                        )
                        return False

        except Exception as e:
            logger.error(f"Error testing token permissions: {e}")
            return False

    async def _start_or_continue_conversation(
        self, question: str
    ) -> GenieConversationRef:
        """Start a new conversation or continue existing one with a question."""
        try:
            # Get workspace URL from centralized auth
            workspace_url = await self._get_workspace_url()

            # Ensure space_id is configured (no fallback)
            if not self._space_id:
                raise ValueError(
                    "Genie space ID is required but not configured. "
                    "Please set it via tool_config['spaceId']."
                )
            space_id = str(self._space_id)

            logger.info(f"Using space_id: {space_id} for Genie conversation")

            # Get authentication headers
            headers = await self._get_auth_headers()

            if not headers:
                raise Exception("No authentication headers available")

            await self._probe_permissions_once(headers, workspace_url)

            if self._current_conversation_id:
                return await self._continue_conversation(
                    workspace_url, space_id, headers, question
                )
            return await self._start_conversation(
                workspace_url, space_id, headers, question
            )
        except Exception as e:
            logger.error(f"Error in _start_or_continue_conversation: {str(e)}")
            raise

    async def _probe_permissions_once(self, headers: dict, workspace_url: str) -> None:
        """Probe the token once per tool (diagnostic only: the run continues)."""
        if self._permissions_checked:
            return
        self._permissions_checked = True
        try:
            if not await self._test_token_permissions(headers, workspace_url):
                logger.warning("Genie permission probe failed; continuing")
        except Exception as perm_error:
            logger.warning(f"Permission validation failed: {perm_error}")

    async def _continue_conversation(
        self, workspace_url: str, space_id: str, headers: dict, question: str
    ) -> GenieConversationRef:
        """Ask the question as the next message of the current conversation."""
        url = self._make_url(
            workspace_url,
            f"/api/2.0/genie/spaces/{space_id}/conversations/{self._current_conversation_id}/messages",
        )
        payload = {"content": question}

        logger.info(f"Continuing conversation at URL: {url}")
        logger.info(f"Payload: {payload}")

        async with aiohttp.ClientSession() as session:
            async with session.post(url, json=payload, headers=headers) as response:
                response.raise_for_status()
                data: GenieConversationStart = await response.json()

        return {
            "conversation_id": self._current_conversation_id,
            "message_id": message_id_of(data),
        }

    async def _start_conversation(
        self, workspace_url: str, space_id: str, headers: dict, question: str
    ) -> GenieConversationRef:
        """Open a new conversation with the question; it becomes the current one."""
        url = self._make_url(
            workspace_url,
            f"/api/2.0/genie/spaces/{space_id}/start-conversation",
        )
        payload = {"content": question}

        logger.info(f"Starting new conversation with URL: {url}")
        logger.info(f"Payload: {payload}")
        logger.info(f"Headers: {mask_sensitive_headers(headers)}")

        async with aiohttp.ClientSession() as session:
            async with session.post(url, json=payload, headers=headers) as response:
                try:
                    response.raise_for_status()
                except aiohttp.ClientResponseError as e:
                    logger.error(f"HTTP Error: {str(e)}")
                    logger.error(f"Response status: {response.status}")
                    error_text = await response.text()
                    logger.error(f"Response body: {error_text}")
                    raise

                data: GenieConversationStart = await response.json()

        # Handle different response formats
        conversation_id = conversation_id_of(data)
        message_id = message_id_of(data)

        self._current_conversation_id = conversation_id

        return {"conversation_id": conversation_id, "message_id": message_id}

    async def _get_message_status(
        self, conversation_id: str, message_id: str
    ) -> GenieMessage:
        """Get the status and content of a message."""
        # Get workspace URL from centralized auth
        workspace_url = await self._get_workspace_url()

        if not self._space_id:
            raise ValueError("Genie space ID is required but not configured")
        space_id = str(self._space_id)
        url = self._make_url(
            workspace_url,
            f"/api/2.0/genie/spaces/{space_id}/conversations/{conversation_id}/messages/{message_id}",
        )

        # Get authentication headers
        headers = await self._get_auth_headers()

        if not headers:
            raise Exception("No authentication headers available")

        async with aiohttp.ClientSession() as session:
            async with session.get(url, headers=headers) as response:
                response.raise_for_status()
                body: GenieMessage = await response.json()
                return body

    async def _get_query_result(
        self, conversation_id: str, message_id: str
    ) -> GenieQueryResult:
        """Get the SQL query results for a message (without attachment_id - gets first/only result)."""
        # Get workspace URL from centralized auth
        workspace_url = await self._get_workspace_url()

        if not self._space_id:
            raise ValueError("Genie space ID is required but not configured")
        space_id = str(self._space_id)
        url = self._make_url(
            workspace_url,
            f"/api/2.0/genie/spaces/{space_id}/conversations/{conversation_id}/messages/{message_id}/query-result",
        )

        # Get authentication headers
        headers = await self._get_auth_headers()

        if not headers:
            raise Exception("No authentication headers available")

        async with aiohttp.ClientSession() as session:
            async with session.get(url, headers=headers) as response:
                response.raise_for_status()
                result: GenieQueryResult = await response.json()
                return result

    def _run(self, question: str) -> str:
        """
        Synchronous wrapper for async _run_async.
        Handles event loop detection and execution.
        """
        import concurrent.futures

        def run_async_in_new_loop() -> str:
            """Helper to run async code in a new event loop in a separate thread."""
            return asyncio.run(self._run_async(question))

        try:
            # Check if there's already a running event loop
            asyncio.get_running_loop()
            # We're in an event loop, run in a thread pool with a new loop
            with concurrent.futures.ThreadPoolExecutor() as executor:
                future = executor.submit(run_async_in_new_loop)
                return future.result()
        except RuntimeError:
            # No running loop, safe to create one with asyncio.run
            return asyncio.run(self._run_async(question))

    def _extract_response(
        self,
        message_status: GenieMessage,
        result_data: Optional[GenieQueryResult] = None,
        question: Optional[str] = None,
        generated_sql: Optional[str] = None,
        conversation_url: Optional[str] = None,
    ) -> str:
        """Build a labeled answer surfacing the full Genie chain: the NL QUESTION,
        a plain-English description of the query, the generated SQL, the NL ANSWER,
        the result table WITH column headers, suggested follow-ups, and a link to
        open the space in Databricks (see ``genie_tool_utils.answer``)."""
        return format_genie_answer(
            message_status,
            result_data,
            AnswerContext(
                question=question,
                generated_sql=generated_sql,
                conversation_url=conversation_url,
                max_result_rows=self._max_result_rows,
            ),
        )

    async def _run_async(self, question: str) -> str:
        """
        Async implementation of the Genie API query execution.
        """
        refusal = self._refusal(question)
        if refusal is not None:
            return refusal

        # Authentication is handled by centralized databricks_auth module:
        # _get_auth_headers() resolves it per request.
        try:
            return await self._ask(question)
        except aiohttp.ClientConnectionError:
            return "Error connecting to Databricks Genie API. Please check your network connection and authentication configuration."
        except aiohttp.ClientResponseError as e:
            return _http_error_answer(e.status, self._space_id)
        except Exception as e:
            error_msg = f"Error executing Genie request: {str(e)}"
            logger.error(error_msg)
            return f"Error using Genie: {str(e)}. Please verify your Databricks configuration."

    def _refusal(self, question: str) -> Optional[str]:
        """Why this call is not sent to Genie at all, or None to go ahead.

        Counts the call first: the call limit prevents unbounded loops.
        """
        self._call_count += 1
        if self._call_count > self._max_calls:
            logger.warning(
                f"GenieTool call limit reached ({self._max_calls}). Rejecting call #{self._call_count}."
            )
            return (
                f"You have reached the maximum number of Genie queries ({self._max_calls}) for this task. "
                "You must now synthesize and analyze the data you have already collected to produce your final answer. "
                "Do NOT attempt to call GenieTool again."
            )

        # Check if space_id is properly configured
        if not self._space_id:
            return _NO_SPACE_ID_ANSWER

        # Handle empty inputs or 'None' as an input
        if not question or question.lower() == "none":
            return _EMPTY_QUESTION_ANSWER
        return None

    async def _ask(self, question: str) -> str:
        """Send the question to Genie and wait for its answer."""
        conv_data = await self._start_or_continue_conversation(question)
        conversation_id = conv_data["conversation_id"]
        message_id = conv_data["message_id"]

        if not conversation_id or not message_id:
            return "Error: Failed to get conversation or message ID from Genie API."

        logger.info(
            f"Using conversation {conversation_id[:8]} with message {message_id[:8]}"
        )
        return await self._poll_for_answer(question, conversation_id, message_id)

    async def _poll_for_answer(
        self, question: str, conversation_id: str, message_id: str
    ) -> str:
        """Poll the message until it completes with content, fails, or times out."""
        attempt = 0
        backoff_threshold = self._backoff_after_seconds // self._base_polling_delay

        while attempt < self._max_retries:
            status_data = await self._get_message_status(conversation_id, message_id)
            status = status_data.get("status")
            logger.info(
                f"Attempt {attempt + 1}/{self._max_retries}: {status_text(status)}"
            )

            if status in FAILED_STATUSES:
                error_msg = failure_answer(status, status_data)
                logger.error(error_msg)
                return error_msg

            if status == "COMPLETED":
                answer = await self._completed_answer(
                    question, conversation_id, message_id, status_data
                )
                if answer is not None:
                    return answer

            await asyncio.sleep(self._poll_delay(attempt, backoff_threshold))
            attempt += 1

        total_timeout = self._polling_timeout_minutes
        return f"Query timed out after {total_timeout} minutes. Please try a simpler question or check your Databricks Genie configuration."

    def _poll_delay(self, attempt: int, backoff_threshold: int) -> int:
        """The wait before the next poll: exponential backoff once polling has
        gone on longer than ``backoff_after_seconds`` (default: 2 minutes)."""
        if not (self._enable_exponential_backoff and attempt >= backoff_threshold):
            return self._base_polling_delay
        backoff_multiplier: int = 2 ** ((attempt - backoff_threshold) // 5)
        delay = min(
            self._base_polling_delay * backoff_multiplier,
            self._max_polling_delay,
        )
        logger.info(
            f"Applying exponential backoff: {delay}s (base: {self._base_polling_delay}s)"
        )
        return delay

    async def _completed_answer(
        self,
        question: str,
        conversation_id: str,
        message_id: str,
        status_data: GenieMessage,
    ) -> Optional[str]:
        """The answer for a COMPLETED message, or None while it holds neither
        text nor rows (polling then continues)."""
        result_data: Optional[GenieQueryResult]
        try:
            result_data = await self._get_query_result(conversation_id, message_id)
        except Exception as e:
            logger.warning(f"Failed to get query result: {e}")
            result_data = None

        statements = query_statements(status_data)
        for sql in statements:
            if sql:
                logger.info(f"Generated SQL: {sql}")
        generated_sql = statements[-1] if statements else None

        if not (
            has_meaningful_text(status_data, question) or has_query_rows(result_data)
        ):
            return None

        # Surface the full chain in the tool output (and trace):
        # question → SQL → answer → results (with headers) → follow-ups.
        response = self._extract_response(
            status_data,
            result_data,
            question=question,
            generated_sql=generated_sql,
            conversation_url=await self._conversation_url(),
        )
        # Warn the agent on the final allowed call
        if self._call_count == self._max_calls:
            response += (
                f"\n\n[NOTICE: This was your last allowed Genie query ({self._call_count}/{self._max_calls}). "
                "You must now synthesize all collected data into your final answer.]"
            )
        return response

    async def _conversation_url(self) -> Optional[str]:
        """Deep link to the Genie space so the result can be opened and
        validated in the Databricks UI; None when the host is unavailable."""
        try:
            host = await self._get_workspace_url()
            if host and self._space_id:
                return genie_room_url(host, self._space_id)
        except Exception:
            return None
        return None
