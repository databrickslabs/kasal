"""The request helpers every Power BI REST call in pipeline_config shares.

``_headers`` builds the bearer headers and ``_pbi_id`` validates an id before it
becomes a URL path segment. They live here, not in ``pipeline_config``, so that
``report_discovery`` can use them without importing ``pipeline_config`` (which
imports ``report_discovery``).

Pure functions: no I/O. Also loaded standalone, by file path, by the CLI
fallback in ``pipeline_config`` and ``report_discovery``.
"""

import re


def _headers(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}


_PBI_ID = re.compile(r"[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*")


def _pbi_id(value: str) -> str:
    """A GUID / tenant domain for a URL path segment: no "/", "?", "#" or ".."."""
    if not _PBI_ID.fullmatch(str(value)):
        raise ValueError(f"Not a valid Power BI / Entra id: {value!r}")
    return value
