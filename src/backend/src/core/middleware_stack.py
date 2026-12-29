"""The HTTP middleware stack, and the order it must be registered in.

``add_middleware`` makes the LAST-added middleware the OUTERMOST (it runs
first), so the order below is load-bearing: untrusted identity headers are
dropped, security headers added, requests rate-limited, then the local-dev
identity is injected and read into the
request's user context. ``main.py`` calls ``install_middleware`` once.
"""

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from src.config.settings import settings
from src.core.local_dev_auth import LocalDevAuthMiddleware
from src.core.rate_limit import RateLimitMiddleware
from src.core.security_headers import SecurityHeadersMiddleware
from src.utils.request_identity import UntrustedIdentityHeadersMiddleware
from src.utils.user_context import UserContextMiddleware


def install_middleware(app: FastAPI) -> None:
    """Register every middleware on ``app``, innermost first."""
    # Add CORS middleware using origins from settings
    app.add_middleware(
        CORSMiddleware,
        allow_origins=settings.CORS_ORIGINS,
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    # Middleware run order is OUTERMOST-first, and add_middleware registers the
    # LAST-added as the OUTERMOST (it runs first). UserContextMiddleware reads the
    # X-Forwarded-Email / X-Forwarded-Access-Token headers to set the request's
    # group + user context; LocalDevAuthMiddleware injects those headers for local
    # dev. So UserContextMiddleware must be registered BEFORE LocalDevAuthMiddleware
    # — that makes LocalDevAuth the OUTER middleware (runs first, injects the header)
    # and UserContext the inner one (runs next, reads it). Registering them the other
    # way around left the group context unset on local-dev requests, so group-scoped
    # auth (the API-Keys PAT lookup) silently found nothing and Lakebase / LLM calls
    # couldn't authenticate.
    app.add_middleware(UserContextMiddleware)

    # Add LAST of these two so it is OUTERMOST and runs BEFORE UserContextMiddleware.
    # Always registered; whether it injects anything is decided once, at
    # construction, by local_dev_auth_enabled() (src/core/local_dev_auth.py).
    app.add_middleware(LocalDevAuthMiddleware)

    # API rate limiting (pure-ASGI, SSE-safe). No-op if the `limits` package is
    # unavailable or RATE_LIMIT_ENABLED is false, so this never breaks a running
    # server that hasn't synced the dependency yet.
    app.add_middleware(RateLimitMiddleware)

    # Security headers (CSP, nosniff, X-Frame-Options, Referrer-Policy), recommended
    # by the Databricks AI Security team (Security advice for LLM usage in Databricks
    # Apps, Feb 2026). The policy and why each directive is there live in
    # src/core/security_headers.py; entrypoint.py sends the same set on the SPA page.
    app.add_middleware(SecurityHeadersMiddleware)

    # Added LAST so it is OUTERMOST: inside Databricks Apps it drops the
    # client-supplied X-Auth-Request-* headers before the rate limiter, the context
    # middleware or any dependency can read them (audit C1).
    app.add_middleware(UntrustedIdentityHeadersMiddleware)
