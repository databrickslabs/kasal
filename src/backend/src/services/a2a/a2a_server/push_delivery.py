"""Push notification DELIVERY: POST a status update to every registered webhook.

Registration (who may attach a webhook to which task) lives in ``push``; this is
the half that runs on every status change, called from ``external.notify``. The
two are separate modules because they sit at different heights: registration is
an API action that checks the caller can see the task through the invocation
surface, while delivery runs underneath the execution status machinery and must
not import anything that starts or reads runs.

Delivery is the only place Kasal makes an outbound request to an address a
caller chose. A URL supplied by an external agent and fetched server-side is the
textbook SSRF setup, so every attempt goes through ``assert_safe_outbound_url`` —
the same guard the HITL webhooks use, which requires https, rejects loopback,
RFC1918, link-local and cloud-metadata targets, re-resolves after DNS to defeat
rebinding, and refuses to follow redirects (a 30x is otherwise a way to reach an
internal host that passed the pre-flight check).

Deliveries are signed when the caller registered a secret, so the receiver can
tell a real notification from anyone who learned the URL.
"""

import hashlib
import hmac
import json
import logging
from datetime import datetime
from typing import TYPE_CHECKING, Mapping, Optional

if TYPE_CHECKING:
    from sqlalchemy.ext.asyncio import AsyncSession

    from src.models.a2a_push_config import A2APushConfig

logger = logging.getLogger(__name__)

#: A receiver that is slow is a receiver that is down, as far as a notification
#: is concerned. Kept short so one bad endpoint cannot stall a run's updates.
DELIVERY_TIMEOUT_SECONDS = 10.0

#: Attempts per notification, with a widening gap. Beyond this the receiver is
#: not coming back within the life of one status change, and the caller can
#: still poll GetTask — push is an optimisation over polling, never the only
#: way to learn an outcome.
MAX_ATTEMPTS = 3
BACKOFF_SECONDS = (1.0, 4.0)

#: After this many consecutive failures the config stops being tried. A webhook
#: pointing at something permanently gone would otherwise cost every run three
#: timed-out requests forever.
FAILURE_LIMIT = 10


async def deliver(
    task_id: str, payload: Mapping[str, object], session: "AsyncSession"
) -> int:
    """POST ``payload`` to every webhook registered on the task.

    Returns how many succeeded. Never raises: this runs alongside a task's
    progress, and a webhook nobody is listening to must not affect the run that
    triggered it.
    """
    from src.repositories.a2a_push_config_repository import A2APushConfigRepository

    repository = A2APushConfigRepository(session)
    try:
        rows = await repository.list_deliverable(task_id, FAILURE_LIMIT)
    except Exception as exc:  # noqa: BLE001
        logger.warning("[a2a-push] could not load configs for %s: %s", task_id, exc)
        return 0

    delivered = 0
    for row in rows:
        if await _deliver_one(row, payload):
            delivered += 1
    try:
        await repository.save()
    except Exception:  # noqa: BLE001
        logger.debug("[a2a-push] could not record delivery state", exc_info=True)
    return delivered


async def _deliver_one(row: "A2APushConfig", payload: Mapping[str, object]) -> bool:
    """One webhook, with retries. Records the outcome on the row."""
    import asyncio

    import httpx

    from src.utils.safe_http import PublicHTTPTransport
    from src.utils.url_security import UnsafeUrlError, assert_safe_outbound_url

    body = json.dumps(payload, default=str)
    headers = {"Content-Type": "application/json"}
    if row.token:
        headers["Authorization"] = f"Bearer {row.token}"
    if row.secret:
        headers["X-Kasal-Signature"] = hmac.new(
            row.secret.encode(), body.encode(), hashlib.sha256
        ).hexdigest()

    last_error: Optional[str] = None
    # One client for every attempt: the retries reuse its connection pool.
    async with httpx.AsyncClient(
        transport=PublicHTTPTransport(),
        trust_env=False,
        timeout=DELIVERY_TIMEOUT_SECONDS,
        follow_redirects=False,
    ) as client:
        for attempt in range(MAX_ATTEMPTS):
            try:
                # Re-checked on EVERY attempt, not just at registration: DNS can
                # change between them, which is the whole point of rebinding.
                await assert_safe_outbound_url(row.url)

                response = await client.post(row.url, content=body, headers=headers)

                if response.is_success:
                    row.last_status = str(response.status_code)
                    row.last_error = None
                    row.consecutive_failures = 0
                    row.last_attempt_at = datetime.utcnow()
                    return True

                # Do not echo the receiver's body back anywhere: it is an untrusted
                # response to a server-side request.
                last_error = f"HTTP {response.status_code}"
            except UnsafeUrlError as exc:
                # Not retryable, and not the receiver being slow — stop immediately.
                last_error = f"unsafe URL: {exc}"
                break
            except Exception as exc:  # noqa: BLE001
                last_error = type(exc).__name__

            if attempt < MAX_ATTEMPTS - 1:
                await asyncio.sleep(BACKOFF_SECONDS[attempt])

    row.last_status = "failed"
    row.last_error = last_error
    row.consecutive_failures = (row.consecutive_failures or 0) + 1
    row.last_attempt_at = datetime.utcnow()
    logger.warning(
        "[a2a-push] delivery to %s failed (%s), %d consecutive",
        row.url,
        last_error,
        row.consecutive_failures,
    )
    return False
