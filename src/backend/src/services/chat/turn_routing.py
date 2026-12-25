"""Settling a turn's route before generation runs.

A turn that repeats the previous answer, or that the capability router declines
mid-conversation, is answered from the conversation: its intent is rewritten so the
ordinary chat path handles it, instead of growing a second copy of the generation
machinery in the dispatcher.
"""

import logging
from typing import Awaitable, Callable, Dict, Optional

from sqlalchemy.ext.asyncio import AsyncSession

from src.schemas.dispatcher import DispatcherRequest, DispatcherResponse, IntentType
from src.utils.user_context import GroupContext

from .intent_rules import answer_from_conversation

logger = logging.getLogger(__name__)

#: Runs the capability router for a CATALOG_ROUTE turn and returns its result.
RouteCapability = Callable[[], Awaitable[Dict[str, object]]]


async def settle_turn_route(
    session: AsyncSession,
    request: DispatcherRequest,
    response: DispatcherResponse,
    group_context: Optional[GroupContext],
    route_capability: RouteCapability,
) -> Optional[Dict[str, object]]:
    """Return the capability router's result for a CATALOG_ROUTE turn, or None.

    ``response.intent`` may be rewritten to GENERATE_CREW, and ``request`` marked as
    answered from the conversation, before the caller reads them.
    """
    from src.services.chat.capability_router import repeats_last_answer

    # The same request, word for word, that the previous answer in this chat
    # already answered: answer it from the conversation instead of generating
    # and running a crew again. Chat answer runs only.
    if (
        request.auto_execute
        and response.intent == IntentType.GENERATE_CREW
        and await repeats_last_answer(session, request, group_context)
    ):
        logger.info(
            "[dispatcher] turn repeats the request the previous answer "
            "covered; answering from the conversation instead of "
            "generating a crew again"
        )
        answer_from_conversation(request)

    if response.intent != IntentType.CATALOG_ROUTE:
        return None
    routed = await route_capability()
    if routed.get("answer_here"):
        logger.info(
            "[capability_router] declined mid-conversation; answering "
            "the turn instead of running a capability"
        )
        response.intent = IntentType.GENERATE_CREW
        answer_from_conversation(request)
        return None
    return routed
