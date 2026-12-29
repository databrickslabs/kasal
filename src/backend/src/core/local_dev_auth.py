"""The development identity fallback: a local run without the Apps proxy.

Pure ASGI middleware (NOT BaseHTTPMiddleware) to avoid buffering
StreamingResponse bodies, which breaks SSE streams through HTTP/2 proxies
(starlette issue 1012). ``main.py`` registers it; see the ordering note there.
"""

import logging
from typing import Optional

from starlette.types import ASGIApp, Receive, Scope, Send

from src.config.settings import settings
from src.utils.databricks_app import is_production, local_dev_auth_requested

logger = logging.getLogger(__name__)


def local_dev_auth_enabled() -> bool:
    """Whether requests that carry no identity header run as the development user.

    This used to be unconditional: any request that reached the backend without
    the proxy's identity headers became ``dev@localhost`` — in production too,
    if the backend was reachable past the proxy (audit F07). Now:

    - inside Databricks Apps (``DATABRICKS_APP_NAME`` is set by the platform)
      or with ``ENVIRONMENT=production`` it is OFF and cannot be turned on;
      identity comes from the proxy only;
    - elsewhere it is an explicit opt-in: ``LOCAL_DEV_AUTH=true``, which
      ``run.sh`` sets for a local run. Absent, a request without an identity
      header is unauthenticated (R2-07).
    """
    wanted = local_dev_auth_requested()
    if is_production():
        if wanted:
            logger.error(
                "[LOCAL_DEV_AUTH] LOCAL_DEV_AUTH is set in a production environment "
                "and is ignored: identity comes from the platform proxy only"
            )
        return False
    return wanted


class LocalDevAuthMiddleware:
    """Pure ASGI middleware to inject auth headers for local development.

    When running locally (not in Databricks Apps), this adds default headers
    so developers can use the app without OAuth/OBO authentication. Whether it
    does anything at all is ``local_dev_auth_enabled()``: an explicit opt-in
    outside production, refused inside it.
    """

    def __init__(self, app: ASGIApp, enabled: Optional[bool] = None) -> None:
        self.app = app
        self.enabled = local_dev_auth_enabled() if enabled is None else enabled
        if self.enabled:
            logger.warning(
                "[LOCAL_DEV_AUTH] Development identity fallback is ACTIVE: a "
                "request without an identity header runs as %s. Unset "
                "LOCAL_DEV_AUTH to disable it.",
                settings.LOCAL_DEV_USER_EMAIL,
            )

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if self.enabled and scope["type"] == "http":
            headers = dict(scope.get("headers", []))
            if (
                b"x-forwarded-email" not in headers
                and b"x-auth-request-email" not in headers
            ):
                scope["headers"] = list(scope.get("headers", [])) + [
                    (
                        b"x-forwarded-email",
                        settings.LOCAL_DEV_USER_EMAIL.encode(),
                    )
                ]
                logger.debug(
                    "[LOCAL_DEV_AUTH] Injected fallback email header: %s",
                    settings.LOCAL_DEV_USER_EMAIL,
                )
        await self.app(scope, receive, send)
