"""The body of a ``jobs/run-now`` request.

Only triggering an EXISTING job by id is supported: there is no body here for
creating or submitting a job (that would run arbitrary code on workspace
compute, see ``schema.DISABLED_ACTIONS``).
"""

from __future__ import annotations

import json
from typing import Dict

from src.services.tools.databricks_jobs_utils.log import logger


def run_now_payload(job_id: object, job_params: object) -> Dict[str, object]:
    """The ``run-now`` body: dict parameters as one JSON string, lists as script args."""
    payload: Dict[str, object] = {"job_id": job_id}
    if not job_params:
        return payload
    # The Databricks API takes job parameters as a single JSON string under
    # the key "job_params"; anything else gives malformed request errors.
    if isinstance(job_params, dict):
        payload["job_parameters"] = {"job_params": json.dumps(job_params)}
        logger.info(
            "[run_job] Formatted parameters with single key 'job_params': %s",
            payload["job_parameters"],
        )
    elif isinstance(job_params, list):
        # For list parameters (Python script args), use python_params
        payload["python_params"] = job_params
        logger.info("[run_job] Using python_params for list: %s", job_params)
    else:
        # Fallback: convert to string with single key
        payload["job_parameters"] = {"job_params": str(job_params)}
        logger.info(
            "[run_job] Formatted other type as string with key 'job_params': %s",
            payload["job_parameters"],
        )
    return payload
