"""Shared request-level intent policy for dispatch and its preview endpoint."""

from typing import Any, Dict, List, Optional, Protocol

from src.schemas.dispatcher import DispatcherRequest
from src.utils.user_context import GroupContext


class IntentDetector(Protocol):
    """The one dispatcher capability intent policy needs.

    Declared here rather than importing ``DispatcherService``: the dispatcher
    imports this module, so a reverse import would close a cycle.
    """

    async def detect_intent_logged(
        self,
        message: str,
        model: str,
        group_context: Optional[GroupContext] = None,
        available_tools: Optional[List[Dict[str, str]]] = None,
        chat_mode: bool = False,
        last_resort_model: Optional[str] = None,
        prefer_existing: bool = False,
    ) -> Dict[str, object]: ...


async def detect_request_intent(
    service: IntentDetector,
    request: DispatcherRequest,
    group_context: GroupContext | None,
    available_tools: list[dict[str, str]] | None,
    default_model: str,
) -> dict[str, Any]:
    # Builder/API design requests honour the picker throughout generation.
    # Chat answer runs retain the fast classification policy (and normally
    # bypass classification altogether). The walker still handles failures
    # and records whichever model actually answered.
    builder_request = not request.chat_mode and not request.auto_execute
    model = (request.model or default_model) if builder_request else default_model
    return await service.detect_intent_logged(
        request.message,
        model,
        group_context,
        available_tools,
        chat_mode=request.chat_mode,
        last_resort_model=request.model,
        prefer_existing=request.prefer_existing,
    )
