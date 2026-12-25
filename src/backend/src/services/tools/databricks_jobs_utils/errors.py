"""Reading the error body of a failed Jobs API call."""

from __future__ import annotations

import json

from src.services.tools.databricks_jobs_utils.log import logger


def describe_error_body(error_msg: str, response_text: str) -> str:
    """``error_msg`` with the Databricks error code and message, when the body has them."""
    try:
        error_data = json.loads(response_text)
        if "error_code" in error_data:
            error_msg += f" (Error: {error_data['error_code']})"
            logger.error("🔍 Databricks Error Code: %s", error_data["error_code"])
        if "message" in error_data:
            error_msg += f" - {error_data['message']}"
            logger.error("🔍 Databricks Error Message: %s", error_data["message"])
    except json.JSONDecodeError:
        logger.warning("❌ Could not parse error response as JSON")
    return error_msg


def log_auth_failure(status: int) -> None:
    """Explain a 401, 403 or 404 in the log; other statuses log nothing here."""
    if status == 401:
        logger.error(
            "🚨 AUTHENTICATION ERROR: 401 Unauthorized - Token may be invalid or expired"
        )
    elif status == 403:
        logger.error(
            "🚨 AUTHORIZATION ERROR: 403 Forbidden - Token lacks required permissions"
        )
    elif status == 404:
        logger.error(
            "🚨 NOT FOUND ERROR: 404 - Resource not found or workspace URL incorrect"
        )
