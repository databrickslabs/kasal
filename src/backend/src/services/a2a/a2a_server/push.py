"""Push notifications — the one genuinely new subsystem in either proposal.

Everything else on the external surfaces is an adapter over machinery Kasal
already had. This is not: nothing here existed, and it is the only place Kasal
makes an outbound request to an address a caller chose.

This module is REGISTRATION: attaching, listing and removing a caller's
webhooks. Registration validates the URL with ``assert_safe_outbound_url`` up
front and refuses a task the caller cannot see. DELIVERY, which runs on every
status change and carries the SSRF guard, the retries and the HMAC signature,
lives in ``push_delivery`` so the status machinery that calls it never imports
the invocation surface this module checks visibility through.
"""

import logging
from typing import Any, Dict, List, Optional

from src.services.external.identity import ExternalCaller

logger = logging.getLogger(__name__)


class PushConfigNotFound(Exception):
    """No such config, or not this caller's."""


async def register(
    caller: ExternalCaller,
    task_id: str,
    url: str,
    token: Optional[str] = None,
    secret: Optional[str] = None,
    session: Any = None,
) -> Dict[str, Any]:
    """Register a webhook for a task, or update it if the URL is already set.

    The URL is validated NOW as well as at delivery. Refusing an unusable
    endpoint at registration is the difference between a caller that fixes it
    immediately and one that waits for a notification that will never arrive.
    """
    from src.utils.url_security import UnsafeUrlError, assert_safe_outbound_url

    try:
        await assert_safe_outbound_url(url)
    except UnsafeUrlError as exc:
        raise ValueError(f"Webhook URL is not permitted: {exc}") from exc

    # The caller must be able to see the task, or this becomes a way to attach a
    # webhook to another workspace's run and watch it.
    from src.services.external.invocation import run_status

    if await run_status(caller, task_id, session=session) is None:
        raise PushConfigNotFound(f"No task {task_id!r}")

    from src.models.a2a_push_config import A2APushConfig
    from src.repositories.a2a_push_config_repository import A2APushConfigRepository

    repository = A2APushConfigRepository(session)
    group_id = caller.group_context.primary_group_id
    if group_id is None:  # no workspace: nothing it could have registered against
        raise PushConfigNotFound(f"No task {task_id!r}")
    existing = await repository.find_for_task_and_url(task_id, url, group_id)

    if existing is not None:
        # Re-registering the same URL is an update. A second row would silently
        # double every future notification for a caller that simply retried.
        existing.token = token
        existing.secret = secret
        existing.consecutive_failures = 0
        existing.last_error = None
        await repository.save()
        row = existing
    else:
        row = A2APushConfig(
            task_id=task_id,
            url=url,
            token=token,
            secret=secret,
            group_id=group_id,
            created_by_email=caller.identifier,
        )
        await repository.insert(row)

    logger.info("[a2a-push] %s registered %s for task %s", caller.origin, url, task_id)
    return _to_dict(row)


async def list_for_task(
    caller: ExternalCaller, task_id: str, session: Any = None
) -> List[Dict[str, Any]]:
    """Configs registered on a task, group-scoped."""
    from src.repositories.a2a_push_config_repository import A2APushConfigRepository

    rows = await A2APushConfigRepository(session).list_for_task(
        task_id, caller.group_ids
    )
    return [_to_dict(r) for r in rows]


async def delete(caller: ExternalCaller, config_id: int, session: Any = None) -> bool:
    """Remove a config. False when it does not exist or is not this caller's."""
    from src.repositories.a2a_push_config_repository import A2APushConfigRepository

    removed = await A2APushConfigRepository(session).delete_for_group(
        config_id, caller.group_ids
    )
    return bool(removed)


def _to_dict(row: Any) -> Dict[str, Any]:
    """A config as the caller sees it.

    The token and secret are NEVER returned. A caller that registered them has
    them; anything else reading this response should not.
    """
    return {
        "id": row.id,
        "taskId": row.task_id,
        "url": row.url,
        "authenticated": bool(row.token or row.secret),
        "lastStatus": row.last_status,
        "consecutiveFailures": row.consecutive_failures or 0,
    }
