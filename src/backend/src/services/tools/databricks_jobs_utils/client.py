"""One Jobs REST API call over HTTP: its headers, the request and its response.

The tool checks the host and builds the URL first (``DatabricksJobsTool.
_make_api_call``); this module sends the request and reads the reply. Every
failure raises :class:`JobsApiError`, whose message is what the agent reads.
"""

from __future__ import annotations

import json
import time
from collections.abc import Mapping
from typing import Dict, Optional

import aiohttp

from src.services.tools.databricks_jobs_utils.auth import lookup_databricks_token
from src.services.tools.databricks_jobs_utils.errors import (
    describe_error_body,
    log_auth_failure,
)
from src.services.tools.databricks_jobs_utils.log import logger
from src.utils.telemetry import KasalProduct, get_user_agent_header


class JobsApiError(Exception):
    """A Jobs API call that produced no usable response (or no credential)."""


async def _runtime_token(group_id: Optional[str]) -> str:
    """The workspace PAT, looked up when the tool was built without one."""
    logger.warning(
        "🚨 No authentication token available, attempting runtime API key retrieval"
    )
    try:
        # SECURITY: Runtime retrieval with group_id for multi-tenant isolation
        token = await lookup_databricks_token(group_id)
    except Exception as e:
        raise JobsApiError(
            f"🚨 AUTHENTICATION FAILURE: Cannot get authentication token - {e}"
        ) from e
    if not token:
        logger.error("❌ No token found in API Keys Service at runtime")
        raise JobsApiError(
            "🚨 AUTHENTICATION FAILURE: Cannot get authentication token - "
            "🚨 AUTHENTICATION FAILURE: No authentication token available from "
            "any source (PAT, API service)"
        )
    logger.info("✅ Successfully retrieved token from API Keys Service at runtime")
    return token


async def jobs_auth_headers(
    token: Optional[str], group_id: Optional[str]
) -> Dict[str, str]:
    """The request headers: the tool's PAT, else the workspace's, looked up now."""
    if token:
        logger.debug("🔐 Using PAT token authentication")
        auth_token, auth_method = token, "pat_token"
    else:
        auth_token, auth_method = await _runtime_token(group_id), "runtime_api_service"
    logger.info("✅ Using authentication method: %s", auth_method)
    return {
        "Authorization": f"Bearer {auth_token}",
        "Content-Type": "application/json",
        **get_user_agent_header(KasalProduct.JOBS),  # Kasal_jobs User-Agent
    }


async def _read_response(
    response: aiohttp.ClientResponse, start_time: float
) -> Dict[str, object]:
    """The decoded body of a 200 response; any other status raises."""
    api_time = time.time() - start_time
    response_text = await response.text()
    logger.info(
        "📥 API call completed in %.3fs with status %s", api_time, response.status
    )

    if response.status != 200:
        logger.error("❌ API call failed with status %s", response.status)
        logger.error("📄 Response headers: %s", dict(response.headers))
        logger.error("📄 Response body: %s", response_text)
        log_auth_failure(response.status)
        error_msg = f"API call failed with status {response.status}: {response_text}"
        raise JobsApiError(describe_error_body(error_msg, response_text))

    try:
        json_response: Dict[str, object] = await response.json()
    except json.JSONDecodeError as e:
        # The body goes into the error, like a failed status's does.
        raise JobsApiError(
            f"Invalid JSON response: {e}. Raw response: {response_text[:500]}..."
        ) from e
    logger.info("✅ Successfully parsed JSON response (%d chars)", len(response_text))
    return json_response


async def send_jobs_request(
    method: str,
    url: str,
    json_body: Optional[Mapping[str, object]],
    headers: Mapping[str, str],
) -> Dict[str, object]:
    """Send one request; the decoded 200 body, or :class:`JobsApiError`.

    No deadline of its own: the caller bounds the call with ``asyncio.timeout``.
    """
    start_time = time.time()
    logger.info("🌐 Making %s request to: %s", method, url)
    if json_body:
        logger.debug("📤 Request payload: %s", json.dumps(json_body, indent=2))

    async with aiohttp.ClientSession() as session:
        async with session.request(
            method=method, url=url, json=json_body, headers=headers
        ) as response:
            return await _read_response(response, start_time)
