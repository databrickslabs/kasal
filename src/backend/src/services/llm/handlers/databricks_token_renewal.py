"""Keeps a Databricks LLM's bearer token current while a run lasts.

A renewable credential (a CLI profile, a service principal) expires after about an
hour, but the LLM object is built once with the token of that moment. Every call
therefore asks the credential for its current token first, so a long run never
sends an expired token and never spends a 401 retry to discover it. The token
comes from the run's primed credential (``run_credential``) through its renewer:
the SDK answers from its cache and renews near expiry, with no database read and
no event loop involved (see ``credential_renewal``).

A PAT or an OBO token has no renewer and is left as it is.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Optional, Protocol

from src.utils.credential_renewal import RenewalError, current_token
from src.utils.run_credential import primed_credential

logger = logging.getLogger(__name__)


class RenewableLLM(Protocol):
    """What token renewal reads and writes on a Databricks LLM.

    Declared here rather than importing ``DatabricksRetryLLM``: that handler
    imports this module, so a reverse import would close a cycle.
    """

    api_key: Optional[str]
    _client: object
    _group_id: Optional[str]
    _credential_method: Optional[str]

    def _get_crew_logger(self) -> logging.Logger: ...


def renewed_token(group_id: Optional[str]) -> Optional[str]:
    """The current token of this run's primed renewable credential, or ``None``.

    ``None`` when nothing applies (no primed credential, or one that is static) and
    when the renewal fails: the caller then keeps its token, and a 401 falls back to
    a forced refresh.
    """
    is_primed, primed = primed_credential(group_id)
    if not is_primed or primed is None or primed.renew is None:
        return None
    try:
        return current_token(primed)
    except RenewalError as error:
        logger.warning("[DatabricksRetryLLM] Token renewal failed: %s", error)
        return None


def adopt_token(llm: "RenewableLLM", token: Optional[str]) -> None:
    """Send ``token`` from now on. The cached client holds the old one, so it is dropped."""
    if token and token != llm.api_key:
        llm.api_key = token
        llm._client = None


def refresh_llm_token(llm: "RenewableLLM") -> bool:
    """After an auth error: obtain a fresh token through the auth chain and adopt it.

    A renewable credential is asked again with a forced sign-in; a static one is
    re-read through the chain. Returns True when a different token was adopted.
    """
    crew_log = llm._get_crew_logger()
    try:
        from src.services.tools.async_bridge import run_async_with_context
        from src.utils.databricks_auth import get_auth_context

        # Bounded bridge on its own loop, 15 s: the PAT lookup must not run on this
        # loop or share the database connection with it (see _run_coro_sync).
        auth_ctx = run_async_with_context(
            get_auth_context(user_token=None, group_id=llm._group_id), timeout=15
        )
        if auth_ctx is not None and auth_ctx.renew is not None:
            # A renewable credential is asked again with a forced sign-in, not reused.
            auth_ctx.token = current_token(auth_ctx, force=True)

        if auth_ctx and auth_ctx.token and auth_ctx.token != llm.api_key:
            previous = llm._credential_method or "constructed"
            crew_log.info(
                f"[DatabricksRetryLLM] Token refresh: {previous} → {auth_ctx.auth_method} "
                f"(token length: {len(auth_ctx.token)})"
            )
            llm._credential_method = auth_ctx.auth_method
            adopt_token(llm, auth_ctx.token)
            return True
        crew_log.warning(
            "[DatabricksRetryLLM] Token refresh: no alternative token available"
        )
        return False
    except Exception as refresh_err:  # noqa: BLE001 — logged; the call fails as before
        crew_log.warning(f"[DatabricksRetryLLM] Token refresh failed: {refresh_err}")
        return False


async def renew_for_call(llm: "RenewableLLM") -> None:
    """``adopt_token`` with the renewal kept off the event loop (for ``acall``)."""
    token = await asyncio.to_thread(renewed_token, llm._group_id)
    adopt_token(llm, token)
