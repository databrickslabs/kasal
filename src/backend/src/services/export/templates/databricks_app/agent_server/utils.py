"""Request and Databricks integration helpers for the agent server.

These are framework-agnostic: they read the session, user and latest message
off a ResponsesAgent request, shape the assistant's reply item, and
``get_user_workspace_client`` builds a WorkspaceClient from the forwarded user
token (OBO) so tools/MCP run as the requesting user.
"""

import contextlib
import uuid
from typing import Dict, List, Optional

from databricks.sdk import WorkspaceClient
from mlflow.genai.agent_server import get_request_headers
from mlflow.types.responses import ResponsesAgentRequest


def get_session_id(request: ResponsesAgentRequest) -> Optional[str]:
    if request.context and request.context.conversation_id:
        return request.context.conversation_id
    if request.custom_inputs and isinstance(request.custom_inputs, dict):
        return request.custom_inputs.get("session_id")
    return None


def get_user_id(request: ResponsesAgentRequest) -> Optional[str]:
    """Best-effort stable identifier for the requesting user, used for MLflow
    session grouping (``mlflow.trace.user``).

    Reads Databricks' forwarded identity headers, which the AgentServer surfaces
    via ``get_request_headers()``. Like the OBO token, those headers only exist on
    the request thread — so call this from the async handler BEFORE offloading to
    ``asyncio.to_thread``. Falls back to a client-supplied ``user_id`` custom input.
    """
    # Off the request thread / with no context, the headers are unavailable.
    with contextlib.suppress(Exception):
        # The same derivation the read routes use (agent_server.ownership), so
        # the user a conversation is claimed for on a turn is the user who may
        # read it back.
        from agent_server.ownership import identity_from_headers

        identity = identity_from_headers(get_request_headers() or {})
        if identity:
            return identity
    if request.custom_inputs and isinstance(request.custom_inputs, dict):
        uid = request.custom_inputs.get("user_id")
        if uid:
            return str(uid)
    return None


def latest_user_message(request: ResponsesAgentRequest) -> str:
    """Extract the text of the latest user message."""
    for item in reversed(request.input):
        data = item if isinstance(item, dict) else item.model_dump()
        if data.get("role") == "user":
            content = data.get("content")
            if isinstance(content, str):
                return content
            if isinstance(content, list):
                return " ".join(
                    part.get("text", "")
                    for part in content
                    if isinstance(part, dict)
                    and part.get("type") in ("input_text", "text", "output_text")
                )
    return ""


def message_item(text: str) -> Dict[str, object]:
    """One completed assistant message item carrying ``text``."""
    content: List[Dict[str, object]] = [
        {"type": "output_text", "text": text, "annotations": []}
    ]
    return {
        "id": str(uuid.uuid4()),
        "type": "message",
        "status": "completed",
        "role": "assistant",
        "content": content,
    }


def get_user_workspace_client() -> WorkspaceClient:
    """Authenticate as the requesting user via the forwarded OBO access token,
    falling back to the app's service principal when no user token is available.

    Databricks Apps injects ``x-forwarded-access-token`` on each request; the
    MLflow AgentServer surfaces it through ``get_request_headers()``. That token
    is only present on the request thread — when work runs off it (e.g. a crew
    kickoff in ``asyncio.to_thread``) the header is absent, so we must NOT build a
    ``WorkspaceClient(token=None, auth_type="pat")`` (which has no valid auth and
    breaks MCP/Genie calls). Instead fall back to the default client, which uses
    the app's service-principal OAuth (``DATABRICKS_CLIENT_ID``/``SECRET`` that
    Databricks Apps injects).
    """
    try:
        token = get_request_headers().get("x-forwarded-access-token")
    except Exception:  # noqa: BLE001 - off the request thread / no context
        token = None
    if token:
        return WorkspaceClient(token=token, auth_type="pat")
    return WorkspaceClient()
