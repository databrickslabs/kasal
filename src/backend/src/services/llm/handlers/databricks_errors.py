"""What a failed Databricks call means for the retry loop.

``DatabricksRetryLLM`` asks these about the lowercased text of an exception:
retry it with backoff, wait longer because it is a rate limit, refresh the token,
or stop because the prompt no longer fits the model. The checks match phrases,
because the transport surfaces most endpoint errors as text, often without a
numeric status.
"""

from typing import Optional, Tuple

RATE_LIMIT_MARKERS: Tuple[str, ...] = (
    "rate limit",
    "ratelimit",
    "too many requests",
    "429",
    "request_limit_exceeded",
    "rate_limit_exceeded",
)

RETRYABLE_MARKERS: Tuple[str, ...] = (
    "timeout",
    "connection",
    "rate limit",
    "ratelimit",
    "too many requests",
    "service unavailable",
    # litellm.ServiceUnavailableError lowercases WITHOUT a space, and Databricks
    # capacity shedding reports error_code TEMPORARILY_UNAVAILABLE with no numeric
    # status in the message (seen on brand-new FMAPI models like claude-fable-5).
    "serviceunavailable",
    "temporarily_unavailable",
    "capacity constraints",
    "503",
    "429",
    "502",
    "504",
    "gateway",
    "request_limit_exceeded",
    # Databricks model serving 5xx: litellm maps an upstream 502/500 into an
    # InternalServerError whose string is
    # 'databricksException - {"error_code":"INTERNAL_ERROR", ...}' and contains
    # none of the numeric codes above. These are transient (endpoint overload /
    # cold start / upstream hiccup) and safe to retry: a completion is idempotent.
    "internalservererror",
    "internal_error",
    "invalid response from an upstream server",
    "bad gateway",
)

AUTH_MARKERS: Tuple[str, ...] = (
    "invalid token",
    "invalid access token",
    "token expired",
    "token is expired",
    "authenticationerror",
    "401",
    "unauthorized",
)

# Starts with "context length exceeded" on purpose: recovery
# (summarize-and-continue under respect_context_window) is triggered by
# PHRASE-matching str(exception) against CONTEXT_LIMIT_ERRORS, not by type alone.
CONTEXT_LENGTH_HINT = (
    "Context length exceeded: the crew's input exceeded the model's "
    "context window. This usually means a tool returned too much "
    "content (e.g. ScrapeWebsiteTool scraped an entire web page). "
    "Reduce tool output — scrape fewer / smaller pages, or split the "
    "work into more focused tasks — then retry."
)


def is_rate_limit_error(error_str: str) -> bool:
    """True when the lowercased error text reports a rate limit."""
    return any(term in error_str for term in RATE_LIMIT_MARKERS)


def is_retryable_error(error_str: str) -> bool:
    """True when the lowercased error text is worth retrying (rate limits included)."""
    return any(term in error_str for term in RETRYABLE_MARKERS)


def is_auth_error(error_str: str) -> bool:
    """True when the lowercased error text reports an expired or invalid token."""
    return any(term in error_str for term in AUTH_MARKERS)


def context_length_hint(error_str: str) -> Optional[str]:
    """Actionable message when the prompt exceeds the model's context window.

    Commonly a tool such as ScrapeWebsiteTool returned a whole web page. Returns
    None when the error is not a context-length error. Retrying the same
    oversized prompt cannot help, so the caller surfaces guidance instead.

    Matching is delegated to ``src/core/llm/context_limits``, which extends the
    engine's shared phrase list, so a phrase learned in one place reaches both
    this check and the engine's own recovery path.
    """
    from src.core.llm.context_limits import is_context_limit_error

    return CONTEXT_LENGTH_HINT if is_context_limit_error(error_str) else None
