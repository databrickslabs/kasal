import asyncio
import base64
import hashlib
import json
import logging
import re
import time
from collections.abc import Mapping
from typing import (
    Any,
    Callable,
    ClassVar,
    Coroutine,
    Dict,
    List,
    Optional,
    Type,
    TypeVar,
    Union,
)

import aiohttp
from pydantic import BaseModel, PrivateAttr

from src.services.databricks.workspace.host_guard import normalize_workspace_host
from src.services.tools.base import BaseTool
from src.services.tools.databricks_jobs_utils import (
    JobListing,
    build_request_url,
    collect_jobs,
    fetch_run_outputs,
)
from src.services.tools.databricks_jobs_utils.auth import (
    configured_host,
)
from src.services.tools.databricks_jobs_utils.auth import (
    lookup_databricks_token as _lookup_databricks_token,
)
from src.services.tools.databricks_jobs_utils.errors import (
    describe_error_body,
    log_auth_failure,
)
from src.services.tools.databricks_jobs_utils.fields import as_object, as_objects
from src.services.tools.databricks_jobs_utils.job_formatting import (
    format_job_details,
    format_job_list,
    format_recent_runs,
)
from src.services.tools.databricks_jobs_utils.listing import (
    partial_scan_note as _partial_scan_note,
)
from src.services.tools.databricks_jobs_utils.notebook_analysis import (
    notebook_findings,
    notebook_tasks,
    parameter_guidance,
)
from src.services.tools.databricks_jobs_utils.run_formatting import (
    format_run_output,
    format_run_status,
    format_trigger,
    run_status_hint,
)
from src.services.tools.databricks_jobs_utils.schema import (
    DISABLED_ACTIONS,
    VALID_ACTIONS,
    DatabricksJobsToolSchema,
)
from src.services.tools.databricks_jobs_utils.tracking import (
    duplicate_run_text,
    limit_reached_text,
    reset_report,
    tracked_run_note,
)
from src.services.tools.databricks_tool_utils import assert_tool_host
from src.utils.telemetry import KasalProduct, get_user_agent_header

# Re-exported: these names are part of this module's public surface.
__all__ = [
    "DISABLED_ACTIONS",
    "VALID_ACTIONS",
    "DatabricksJobsTool",
    "DatabricksJobsToolSchema",
]

logger = logging.getLogger(__name__)
_T = TypeVar("_T")


# Global execution tracking dictionaries (outside of class to avoid Pydantic field interpretation)
_GLOBAL_RUN_EXECUTIONS: Dict[str, str] = {}


def _run_async_in_sync_context(coro: Coroutine[Any, Any, _T]) -> _T:
    """Run ``coro`` from this tool's sync code via the shared ``async_bridge``.

    The bridge copies the caller's ContextVars (group, OBO token, execution id)
    into the worker thread, bounds the wait (``DEFAULT_TIMEOUT``) and lets the
    coroutine's own exceptions through (the old local copy caught RuntimeError
    around ``future.result()``, re-ran the spent coroutine and waited forever).
    """
    from src.services.tools.async_bridge import DEFAULT_TIMEOUT, run_async_with_context

    return run_async_with_context(coro, timeout=DEFAULT_TIMEOUT)


def _run_execution_key(job_id: object, job_params: object) -> str:
    """Identity of a run request: the job and its parameters."""
    param_hash = (
        DatabricksJobsTool._deterministic_hash(job_params)
        if job_params
        else "no_params"
    )
    return f"run_{job_id}_{param_hash}"


def _listing_report(
    tag: str,
    listing: JobListing,
    start_time: float,
    header: str,
    *,
    include_creator: bool,
) -> str:
    output = f"{header}:\n" + "=" * 80 + "\n"
    output += format_job_list(listing.jobs, include_creator=include_creator)
    output += _partial_scan_note(listing)
    execution_time = time.time() - start_time
    logger.info(f"[{tag}] Completed in {execution_time:.3f}s")
    return output + f"\n⏱️ Listed {len(listing.jobs)} jobs in {execution_time:.2f}s"


class DatabricksJobsTool(BaseTool):
    """
    A tool for managing Databricks Jobs using the Jobs API 2.2.

    This tool enables interaction with Databricks Jobs API to:
    - List all jobs or only your jobs in the workspace
    - Get details of a specific job
    - Trigger job runs with custom parameters
    - Monitor job execution status and retrieve run output
    - Analyze job notebooks for parameter understanding

    Note: Destructive actions (delete, cancel, cancel_all, update) are excluded
    because this tool is triggered by AI agents which can be faulty.

    Authentication methods supported:
    - PAT: Personal Access Token from API Keys service or environment variables
    - Databricks CLI: Environment configuration
    - Note: Databricks Jobs API does NOT support OBO (on-behalf-of) scopes

    All operations use direct REST API calls (Jobs API 2.2) for optimal performance.
    """

    # Default action limits (can be overridden in __init__)
    DEFAULT_ACTION_LIMITS: ClassVar[Dict[str, Optional[int]]] = {
        "run": 1,  # Limit job runs to prevent duplicates
        "list": None,  # No limit for listing
        "list_my_jobs": None,  # No limit for listing
        "get": None,  # No limit for getting details
        "get_notebook": None,  # No limit for notebook analysis
        "monitor": None,  # No limit for monitoring
        "get_output": None,  # No limit for getting output
    }

    @staticmethod
    def _deterministic_hash(data: Any) -> str:
        """Create a deterministic hash of the data."""
        # Convert to JSON with sorted keys for consistent ordering
        json_str = json.dumps(data, sort_keys=True, default=str)
        # Use SHA256 for consistent hashing across instances
        return hashlib.sha256(json_str.encode()).hexdigest()[:16]

    @classmethod
    def clear_execution_tracking(cls) -> None:
        """Clear all execution tracking (mainly for testing)."""
        global _GLOBAL_RUN_EXECUTIONS
        _GLOBAL_RUN_EXECUTIONS.clear()
        logger.info("[SINGLE_EXECUTION] Cleared all execution tracking")

    @classmethod
    def get_execution_stats(cls) -> Dict[str, int]:
        """Get execution tracking statistics."""
        global _GLOBAL_RUN_EXECUTIONS
        return {
            "tracked_runs": len(_GLOBAL_RUN_EXECUTIONS),
        }

    name: str = "Databricks Jobs Manager"
    description: str = (
        "Manage Databricks Jobs using REST API 2.2: list all jobs, list only your jobs, get job details, "
        "analyze job notebooks, trigger runs of EXISTING jobs with custom parameters, "
        "monitor execution status, and get run output/results. "
        "Creating or submitting jobs is not supported (disabled for security). "
        "IMPORTANT: Before running a job with parameters, use 'get_notebook' action to analyze what parameters the job expects. "
        "Supports filtering by job name or ID substring with 'name_filter' parameter for 'list' and 'list_my_jobs' actions. "
        "Provide 'action' parameter with values: 'list', 'list_my_jobs', 'get', 'get_notebook', 'run', 'monitor', "
        "'get_output'."
    )
    args_schema: Type[BaseModel] = DatabricksJobsToolSchema
    max_usage_count: Optional[int] = None  # Set to None to bypass CrewAI's limit check
    current_usage_count: int = 0

    _host: Optional[str] = PrivateAttr(default=None)
    _token: Optional[str] = PrivateAttr(default=None)
    _host_checked: bool = PrivateAttr(default=False)
    _action_limits: Dict[str, Optional[int]] = PrivateAttr(default_factory=dict)
    _action_usage_counts: Dict[str, int] = PrivateAttr(default_factory=dict)
    _group_id: Optional[str] = PrivateAttr(
        default=None
    )  # SECURITY: Multi-tenant isolation

    def __init__(
        self,
        databricks_host: Optional[str] = None,
        tool_config: Optional[dict] = None,
        token_required: bool = True,
        action_limits: Optional[Dict[str, Optional[int]]] = None,
        group_id: Optional[str] = None,  # SECURITY: Required for multi-tenant isolation
        user_token: Optional[
            str
        ] = None,  # Note: Databricks Jobs API does NOT support OBO scopes; PAT is required
        **kwargs: Any,
    ) -> None:
        """Set up limits, host and token; see the class docstring."""

        super().__init__(**kwargs)

        # Initialize action limits and usage counts
        self._action_limits = self.DEFAULT_ACTION_LIMITS.copy()
        if action_limits is not None:
            self._action_limits.update(action_limits)
        self._action_usage_counts = {action: 0 for action in self._action_limits.keys()}

        if tool_config is None:
            tool_config = {}

        # SECURITY: Store group_id for multi-tenant isolation
        # Try to get from parameter first, then from tool_config
        self._group_id = group_id or tool_config.get("group_id")

        host = self._read_config(tool_config, databricks_host)
        # Process host if found in any format (a list, a URL or a bare host)
        if isinstance(host, list):
            host = host[0] if host else None
        if isinstance(host, str) and host:
            self._host = normalize_workspace_host(host)
            logger.info(f"Final host after processing: {self._host}")

        # Try to get authentication if token not already set
        if not self._token:
            self._authenticate(user_token)

        # Set default host if still not set
        if not self._host:
            self._host = "your-workspace.cloud.databricks.com"
            logger.info(f"Using default host: {self._host}")

        # Check authentication requirements
        if token_required and not self._token:
            logger.warning(
                "DATABRICKS_API_KEY is required but not provided. Tool will return an error when used."
            )

        # Log configuration
        logger.info("DatabricksJobsTool Configuration:")
        logger.info(f"Host: {self._host}")
        logger.info("Authentication Method: PAT")
        logger.info("Single Execution Control: Enabled (per-action limits)")
        logger.info(f"Action Limits: {self._action_limits}")

        if not self._token:
            logger.warning(
                "No token provided - will attempt to use enhanced authentication"
            )

    def _read_config(self, tool_config: dict, initial_host: Optional[str]) -> object:
        """Take the token from ``tool_config`` and return the host it names."""
        if tool_config:
            # Check if token is directly provided in config
            if "DATABRICKS_API_KEY" in tool_config:
                self._token = tool_config["DATABRICKS_API_KEY"]
                logger.info("Using PAT token from tool_config")
            elif "token" in tool_config:
                self._token = tool_config["token"]
                logger.info("Using PAT token from config")
        return configured_host(tool_config, initial_host)

    def _authenticate(self, user_token: Optional[str]) -> None:
        """Get a token from the unified auth system, else from the API Keys Service."""
        try:
            self._use_unified_auth(user_token)
        except Exception as e:
            logger.warning(f"Unified auth failed: {e}")
            if not self._token:
                self._token_from_api_keys_service()

    def _use_unified_auth(self, user_token: Optional[str]) -> None:
        logger.info("Getting authentication from unified auth system...")
        from src.utils.databricks_auth import get_auth_context

        loop = asyncio.new_event_loop()
        try:
            asyncio.set_event_loop(loop)
            auth = loop.run_until_complete(get_auth_context(user_token=user_token))
            if auth:
                self._token = auth.token
                if not self._host:
                    self._host = auth.workspace_url.rstrip("/")
                logger.info(f"✅ Using unified auth: {auth.auth_method}")
        finally:
            loop.close()

    def _token_from_api_keys_service(self) -> None:
        logger.info("Attempting to get Databricks API key from API Keys Service...")
        try:
            self._token = _run_async_in_sync_context(
                _lookup_databricks_token(self._group_id)
            )
            if self._token:
                logger.info(
                    "✅ Successfully retrieved Databricks API key from API Keys Service"
                )
            else:
                logger.warning("❌ No Databricks API key found in API Keys Service")
        except Exception as api_service_error:
            logger.warning(
                f"❌ Failed to get API key from service: {api_service_error}"
            )

    def reset_execution_state(self) -> str:
        """Clear run tracking and action counts so runs can happen again."""

        previous_runs = len(_GLOBAL_RUN_EXECUTIONS)
        previous_counts = self._action_usage_counts.copy()

        # Reset everything
        self.current_usage_count = 0
        _GLOBAL_RUN_EXECUTIONS.clear()
        self._action_usage_counts = {action: 0 for action in self._action_limits.keys()}

        logger.info(
            f"[RESET_EXECUTION_STATE] Cleared {previous_runs} run executions, reset all usage counts"
        )
        return reset_report(previous_runs, previous_counts, self._action_limits)

    async def _get_auth_headers(self) -> Dict[str, str]:
        """Get authentication headers for API requests."""
        auth_token = None
        auth_method = "unknown"

        # First priority: PAT token from API Keys Service or environment
        if self._token:
            logger.debug("🔐 Using PAT token authentication")
            auth_token = self._token
            auth_method = "pat_token"

        # Second priority: Try to get token from API Keys Service at runtime
        else:
            logger.warning(
                "🚨 No authentication token available, attempting runtime API key retrieval"
            )
            try:
                # SECURITY: Runtime retrieval with group_id for multi-tenant isolation
                runtime_token = await _lookup_databricks_token(self._group_id)

                if runtime_token:
                    logger.info(
                        "✅ Successfully retrieved token from API Keys Service at runtime"
                    )
                    auth_token = runtime_token
                    auth_method = "runtime_api_service"
                else:
                    logger.error("❌ No token found in API Keys Service at runtime")
                    raise Exception(
                        "🚨 AUTHENTICATION FAILURE: No authentication token available from any source (PAT, API service)"
                    )

            except Exception as e:
                logger.error(f"❌ Runtime API key retrieval failed: {e}")
                raise Exception(
                    f"🚨 AUTHENTICATION FAILURE: Cannot get authentication token - {str(e)}"
                ) from e

        if not auth_token:
            logger.error(
                "🚨 CRITICAL: No authentication token available after all fallback attempts"
            )
            raise Exception(
                "🚨 AUTHENTICATION FAILURE: No authentication token available"
            )

        logger.info(f"✅ Using authentication method: {auth_method}")

        return {
            "Authorization": f"Bearer {auth_token}",
            "Content-Type": "application/json",
            **get_user_agent_header(KasalProduct.JOBS),  # Kasal_jobs User-Agent
        }

    async def _make_api_call(
        self,
        method: str,
        endpoint: str,
        data: Optional[Dict] = None,
        params: Optional[Dict] = None,
        timeout: int = 30,
    ) -> Dict[str, Any]:
        """Call the Jobs REST API. Any failure, including HTTP status, raises."""
        start_time = time.time()

        # The token is the group's PAT or the auth context's credential: only the
        # workspace it belongs to may receive it, never a configured host (M4).
        # The check runs before the URL is built, so the URL uses the checked host.
        if not self._host_checked:
            self._host = await assert_tool_host(self._host)
            self._host_checked = True
        url, json_body = build_request_url(self._host, method, endpoint, data, params)
        headers = await self._get_auth_headers()

        logger.info(f"🌐 Making {method} request to: {url}")
        if json_body:
            logger.debug(f"📤 Request payload: {json.dumps(json_body, indent=2)}")

        async with aiohttp.ClientSession() as session:
            try:
                async with session.request(
                    method=method,
                    url=url,
                    json=json_body,
                    headers=headers,
                    timeout=aiohttp.ClientTimeout(total=timeout),
                ) as response:
                    return await self._read_response(response, start_time)

            except asyncio.TimeoutError as exc:
                api_time = time.time() - start_time
                error_msg = f"API call timed out after {api_time:.3f}s"
                logger.error(error_msg)
                raise Exception(error_msg) from exc

    async def _read_response(
        self, response: aiohttp.ClientResponse, start_time: float
    ) -> Dict[str, Any]:
        """The decoded body of a 200 response; any other status raises."""
        api_time = time.time() - start_time
        response_text = await response.text()

        logger.info(
            f"📥 API call completed in {api_time:.3f}s with status {response.status}"
        )

        if response.status == 200:
            try:
                json_response: Dict[str, Any] = await response.json()
                logger.info(
                    f"✅ Successfully parsed JSON response ({len(response_text)} chars)"
                )
                return json_response
            except json.JSONDecodeError as e:
                logger.error(f"❌ Failed to parse JSON response: {e}")
                logger.error(f"Raw response: {response_text[:500]}...")
                raise Exception(f"Invalid JSON response: {e}") from e

        # Log detailed error information
        logger.error(f"❌ API call failed with status {response.status}")
        logger.error(f"📄 Response headers: {dict(response.headers)}")
        logger.error(f"📄 Response body: {response_text}")
        log_auth_failure(response.status)

        error_msg = f"API call failed with status {response.status}: {response_text}"
        raise Exception(describe_error_body(error_msg, response_text))

    def _limit_reached_message(self, action: str, action_limit: int) -> str:
        logger.warning(
            f"[ACTION_LIMIT] Action '{action}' has reached its limit of {action_limit} executions"
        )
        return limit_reached_text(
            action, action_limit, self._action_usage_counts, self._action_limits
        )

    def _duplicate_run_message(
        self, job_id: object, job_params: object
    ) -> Optional[str]:
        """The refusal for a run of the same job with the same parameters, if one ran."""
        execution_key = _run_execution_key(job_id, job_params)
        if execution_key not in _GLOBAL_RUN_EXECUTIONS:
            return None
        previous_run_id = _GLOBAL_RUN_EXECUTIONS[execution_key]
        tracked_runs = DatabricksJobsTool.get_execution_stats()["tracked_runs"]
        logger.warning(
            f"[DUPLICATE_PREVENTION] Preventing duplicate run of job {job_id} - already executed with run_id: {previous_run_id}. Total tracked runs: {tracked_runs}"
        )
        return duplicate_run_text(job_id, previous_run_id, tracked_runs)

    def _precheck(
        self, action: str, job_id: object, job_params: object
    ) -> Optional[str]:
        """The message that stops ``action`` before it runs (its limit, or a repeat run)."""
        action_limit = self._action_limits.get(action)
        action_usage = self._action_usage_counts.get(action, 0)
        if action_limit is not None and action_usage >= action_limit:
            return self._limit_reached_message(action, action_limit)
        if action == "run":
            return self._duplicate_run_message(job_id, job_params)
        return None

    def _track_triggered_run(
        self, job_id: object, job_params: object, result: str
    ) -> str:
        """Record a successful trigger so the same run cannot be repeated."""
        if not (result and "Successfully triggered job" in result):
            return result
        run_id_match = re.search(r"Run ID: (\d+)", result)
        if not run_id_match:
            return result
        new_run_id = run_id_match.group(1)
        _GLOBAL_RUN_EXECUTIONS[_run_execution_key(job_id, job_params)] = new_run_id
        self.current_usage_count += 1
        self._action_usage_counts["run"] += 1
        usage = self._action_usage_counts["run"]
        logger.info(
            f"[SINGLE_EXECUTION] Tracked successful run: job_id={job_id}, run_id={new_run_id}, action_usage={usage}, total_tracked_runs={len(_GLOBAL_RUN_EXECUTIONS)}"
        )

        return result + tracked_run_note(usage, self._action_limits.get("run"))

    def _execute_action(
        self,
        action: str,
        handler: Optional[Callable[[], Coroutine[object, object, str]]],
        job_id: object,
        job_params: object,
    ) -> str:
        if handler is None:
            return f"Error: Unknown action '{action}'"
        result = _run_async_in_sync_context(handler())
        if action == "run":
            return self._track_triggered_run(job_id, job_params, result)
        self._action_usage_counts[action] += 1
        return result

    def _run(self, **kwargs: Any) -> str:
        """Run one action; errors come back as text, never as exceptions."""
        start_time = time.time()

        try:
            # Check if authentication is available
            if not self._token:
                return "Error: Cannot execute action - no authentication available. Please configure a PAT token."

            # Get and validate parameters
            action = kwargs.get("action", "").lower()
            job_id: Any = kwargs.get("job_id")  # schema below validates per action
            run_id: Any = kwargs.get("run_id")
            limit = kwargs.get("limit", 20)
            name_filter = kwargs.get("name_filter")
            job_params = kwargs.get("job_params")

            # SECURITY (prompt-injection -> code execution): 'create' and 'submit'
            # accept arbitrary job_config / task definitions, i.e. arbitrary code
            # run on Databricks compute under the shared PAT/SPN identity. They are
            # permanently DISABLED (also absent from VALID_ACTIONS). This is a hard,
            # non-configurable block — defense-in-depth in case the schema layer is
            # bypassed. Read-only actions and triggering a PRE-EXISTING job by id
            # ('run') remain available.
            if action in DISABLED_ACTIONS:
                logger.warning(
                    f"[SECURITY] Blocked Databricks Jobs '{action}' action: "
                    f"creating/submitting jobs (arbitrary code execution) is not allowed."
                )
                return (
                    f"⛔ Action '{action}' is not supported. Creating or submitting "
                    f"Databricks jobs runs arbitrary code on workspace compute and is "
                    f"disabled for security. Read-only actions and running an existing "
                    f"job by job_id ('run') are available."
                )

            # SINGLE EXECUTION CONTROL: action limits and duplicate run prevention
            blocked = self._precheck(action, job_id, job_params)
            if blocked is not None:
                return blocked

            # Validate input
            DatabricksJobsToolSchema(
                action=action,
                job_id=job_id,
                run_id=run_id,
                limit=limit,
                name_filter=name_filter,
                job_params=job_params,
            )

            handlers: Dict[str, Callable[[], Coroutine[object, object, str]]] = {
                "list": lambda: self._list_jobs(limit, name_filter),
                "list_my_jobs": lambda: self._list_my_jobs(limit, name_filter),
                "get": lambda: self._get_job(job_id),
                "get_notebook": lambda: self._get_notebook_content(job_id),
                "run": lambda: self._run_job(job_id, job_params),
                "monitor": lambda: self._monitor_run(run_id),
                "get_output": lambda: self._get_run_output(run_id),
            }
            result = self._execute_action(
                action, handlers.get(action), job_id, job_params
            )

            total_time = time.time() - start_time
            logger.info(f"Action '{action}' completed in {total_time:.3f}s")

            # Add timing info to result if it took more than 2 seconds
            if total_time > 2.0:
                result += f"\n\n⏱️ Performance: Action took {total_time:.1f}s"

            return result

        except Exception as e:
            total_time = time.time() - start_time
            logger.error(f"Error after {total_time:.3f}s: {str(e)}")
            return f"Error executing Databricks Jobs action: {str(e)}"

    def _format_job_list(self, jobs: List[Dict], include_creator: bool = True) -> str:
        """Format a list of jobs into readable output.

        Args:
            jobs: List of job dictionaries from the API
            include_creator: Whether to include the creator column

        Returns:
            Formatted string representation of the job list
        """
        return format_job_list(jobs, include_creator=include_creator)

    async def _current_user(self) -> Optional[str]:
        """The caller's user name, or None (the listing then shows every job)."""
        try:
            user_response = await self._make_api_call(
                "GET", "/api/2.0/preview/scim/v2/Me"
            )
            current_user: Optional[str] = user_response.get("userName") or (
                user_response.get("emails", [{}])[0].get("value")
            )
            logger.info(f"[list_my_jobs] Current user: {current_user}")
            return current_user
        except Exception as user_err:
            logger.warning(
                f"[list_my_jobs] Could not determine current user: {user_err}, showing all jobs"
            )
            return None

    async def _list_jobs(self, limit: int, name_filter: Optional[str] = None) -> str:
        """List jobs in the workspace, optionally by a name or ID substring."""
        start_time = time.time()
        logger.info(f"[list_jobs] Starting with limit={limit}, filter='{name_filter}'")

        try:
            listing = await collect_jobs(
                self._make_api_call, limit=limit, name_filter=name_filter
            )
            logger.info(
                f"[list_jobs] {len(listing.jobs)} of {listing.scanned} jobs read match"
            )

            if not listing.jobs:
                filter_msg = f" matching '{name_filter}'" if name_filter else ""
                return f"No jobs found{filter_msg} in workspace." + _partial_scan_note(
                    listing
                )
            return _listing_report(
                "list_jobs",
                listing,
                start_time,
                f"Found {len(listing.jobs)} jobs",
                include_creator=True,
            )

        except Exception as e:
            execution_time = time.time() - start_time
            logger.error(f"[list_jobs] Error after {execution_time:.3f}s: {str(e)}")
            return f"Error listing jobs: {str(e)}"

    async def _list_my_jobs(self, limit: int, name_filter: Optional[str] = None) -> str:
        """List only jobs created by the current user."""
        start_time = time.time()
        logger.info(
            f"[list_my_jobs] Starting with limit={limit}, filter='{name_filter}'"
        )

        try:
            current_user = await self._current_user()

            # Filter while paging: the first ``limit`` jobs of the workspace are
            # rarely the caller's.
            listing = await collect_jobs(
                self._make_api_call,
                limit=limit,
                name_filter=name_filter,
                creator=current_user,
            )
            logger.info(
                f"[list_my_jobs] {len(listing.jobs)} of {listing.scanned} jobs read match"
            )

            user_info = f" created by {current_user}" if current_user else ""
            if not listing.jobs:
                return f"No jobs found{user_info}." + _partial_scan_note(listing)
            return _listing_report(
                "list_my_jobs",
                listing,
                start_time,
                f"Found {len(listing.jobs)} jobs{user_info}",
                include_creator=False,
            )

        except Exception as e:
            execution_time = time.time() - start_time
            logger.error(f"[list_my_jobs] Error after {execution_time:.3f}s: {str(e)}")
            return f"Error listing my jobs: {str(e)}"

    async def _recent_runs_section(self, job_id: object) -> str:
        """The job's last five runs. A failed fetch is reported in its place."""
        try:
            runs_response = await self._make_api_call(
                "GET",
                "/api/2.2/jobs/runs/list",
                params={"job_id": job_id, "limit": 5},
            )
            runs = as_objects(runs_response.get("runs"))
            if runs:
                return format_recent_runs(runs)
            return "Recent Runs: No runs found\n"
        except Exception as runs_err:
            logger.warning(
                f"[get_job] Failed to fetch recent runs for job {job_id}: {runs_err}"
            )
            return "Recent Runs: Unable to fetch\n"

    async def _get_job(self, job_id: int) -> str:
        """Get details of a specific job."""
        start_time = time.time()
        logger.info(f"[get_job] Getting details for job {job_id}")

        try:
            response = await self._make_api_call(
                "GET", "/api/2.2/jobs/get", params={"job_id": job_id}
            )
            output = format_job_details(response)
            output += await self._recent_runs_section(response.get("job_id"))

            execution_time = time.time() - start_time
            logger.info(f"[get_job] Completed in {execution_time:.3f}s")
            return output + f"\n⏱️ Retrieved job details in {execution_time:.2f}s"

        except Exception as e:
            execution_time = time.time() - start_time
            logger.error(f"[get_job] Error after {execution_time:.3f}s: {str(e)}")
            return f"Error getting job details: {str(e)}"

    async def _notebook_task_report(
        self, task: Mapping[str, object], index: int
    ) -> str:
        """The export and parameter analysis of one notebook task."""
        task_key = task.get("task_key", f"Task_{index}")
        notebook_path = as_object(task.get("notebook_task")).get("notebook_path")
        output = f"\n📔 Task: {task_key}\n"
        output += f"   Notebook: {notebook_path}\n"
        if not notebook_path:
            return output + "   ❌ No notebook path found\n"

        try:
            # Export notebook content
            export_response = await self._make_api_call(
                "GET",
                "/api/2.0/workspace/export",
                params={"path": notebook_path, "format": "SOURCE"},
            )
            content = export_response.get("content", "")
            if not content:
                return output + "   ❌ No content returned from export\n"

            try:
                decoded_content = base64.b64decode(content).decode("utf-8")
                output += notebook_findings(decoded_content)
                output += parameter_guidance(notebook_path)
            except Exception as decode_error:
                output += f"   ❌ Failed to decode content: {str(decode_error)}\n"

        except Exception as export_error:
            output += f"   ❌ Failed to export notebook: {str(export_error)}\n"
        return output

    async def _get_notebook_content(self, job_id: int) -> str:
        """Get notebook content for analysis."""
        start_time = time.time()
        logger.info(f"[get_notebook] Getting notebook content for job {job_id}")

        try:
            job_response = await self._make_api_call(
                "GET", "/api/2.2/jobs/get", params={"job_id": job_id}
            )
            tasks = notebook_tasks(job_response)
            if not tasks:
                return f"Job {job_id} does not contain any notebook tasks. Cannot analyze parameters."

            output = f"Notebook Analysis for Job {job_id}:\n" + "=" * 80 + "\n"
            for index, task in enumerate(tasks):
                output += await self._notebook_task_report(task, index)

            execution_time = time.time() - start_time
            logger.info(f"[get_notebook] Completed in {execution_time:.3f}s")
            return output + f"\n⏱️ Analyzed notebook(s) in {execution_time:.2f}s"

        except Exception as e:
            execution_time = time.time() - start_time
            logger.error(f"[get_notebook] Error after {execution_time:.3f}s: {str(e)}")
            return f"Error getting notebook content: {str(e)}"

    def _analyze_notebook_parameters(
        self, notebook_path: str, task_config: Dict
    ) -> str:
        """Analyze notebook and provide parameter recommendations."""
        return parameter_guidance(notebook_path)

    def _run_payload(
        self, job_id: int, job_params: Optional[Union[Dict, List]]
    ) -> Dict[str, Any]:
        """The ``run-now`` body: dict parameters as one JSON string, lists as script args."""
        payload: Dict[str, Any] = {"job_id": job_id}
        if job_params:
            # For Databricks API, we need to pass job_params as a single JSON string
            # with key "job_params" to avoid malformed request errors
            if isinstance(job_params, dict):
                # Convert the entire dict to a JSON string and pass with single key
                payload["job_parameters"] = {"job_params": json.dumps(job_params)}
                logger.info(
                    f"[run_job] Formatted parameters with single key 'job_params': {payload['job_parameters']}"
                )
            elif isinstance(job_params, list):
                # For list parameters (Python script args), use python_params
                payload["python_params"] = job_params
                logger.info(f"[run_job] Using python_params for list: {job_params}")
            else:
                # Fallback: convert to string with single key
                payload["job_parameters"] = {"job_params": str(job_params)}
                logger.info(
                    f"[run_job] Formatted other type as string with key 'job_params': {payload['job_parameters']}"
                )
        return payload

    async def _run_job(
        self, job_id: int, job_params: Optional[Union[Dict, List]] = None
    ) -> str:
        """Trigger a job run."""
        start_time = time.time()
        logger.info(f"[run_job] Triggering job {job_id} with params: {job_params}")

        try:
            response = await self._make_api_call(
                "POST",
                "/api/2.2/jobs/run-now",
                self._run_payload(job_id, job_params),
            )

            run_id = response.get("run_id")

            if not run_id:
                return f"Error: No run_id returned from API response: {response}"

            # Get initial run status
            try:
                run_response = await self._make_api_call(
                    "GET", "/api/2.2/jobs/runs/get", params={"run_id": run_id}
                )

                state = as_object(run_response.get("state"))
                life_cycle_state = state.get("life_cycle_state", "Unknown")
                result_state = state.get("result_state", "")
                status = (
                    f"{life_cycle_state} ({result_state})"
                    if result_state
                    else f"{life_cycle_state}"
                )

                execution_time = time.time() - start_time
                logger.info(
                    f"[run_job] Successfully started job run {run_id} in {execution_time:.3f}s"
                )
                return format_trigger(
                    job_id,
                    run_id,
                    status,
                    job_params,
                    f"started successfully in {execution_time:.2f}s",
                )

            except Exception as status_error:
                # Job was triggered but we couldn't get status
                execution_time = time.time() - start_time
                logger.warning(
                    f"[run_job] Job triggered but status check failed: {status_error}"
                )
                return format_trigger(
                    job_id,
                    run_id,
                    "Unable to check initial status",
                    job_params,
                    f"started in {execution_time:.2f}s",
                )

        except Exception as e:
            execution_time = time.time() - start_time
            logger.error(f"[run_job] Error after {execution_time:.3f}s: {str(e)}")
            return f"Error triggering job run: {str(e)}"

    async def _monitor_run(self, run_id: int) -> str:
        """Monitor a job run status."""
        start_time = time.time()
        logger.info(f"[monitor_run] Monitoring run {run_id}")

        try:
            response = await self._make_api_call(
                "GET", "/api/2.2/jobs/runs/get", params={"run_id": run_id}
            )
            output = format_run_status(response)

            execution_time = time.time() - start_time
            logger.info(f"[monitor_run] Completed in {execution_time:.3f}s")
            output += f"\n⏱️ Status retrieved in {execution_time:.2f}s"
            # Add suggestions based on status
            return output + run_status_hint(response)

        except Exception as e:
            execution_time = time.time() - start_time
            logger.error(f"[monitor_run] Error after {execution_time:.3f}s: {str(e)}")
            return f"Error monitoring run: {str(e)}"

    @staticmethod
    def _format_run_output(response: Dict[str, Any]) -> str:
        """One task run's ``runs/get-output`` body as readable text."""
        return format_run_output(response)

    async def _get_run_output(self, run_id: int) -> str:
        """Get the output of a completed job run."""
        start_time = time.time()
        logger.info(f"[get_run_output] Getting output for run {run_id}")

        try:
            outputs = await fetch_run_outputs(self._make_api_call, run_id)

            output = f"Run Output for {run_id}:\n"
            output += "=" * 80 + "\n"
            for task_key, task_run_id, task_output in outputs:
                if task_key:
                    output += f"\n── Task {task_key} (run {task_run_id}) ──\n"
                if isinstance(task_output, str):
                    output += f"❌ Could not get this task's output: {task_output}\n"
                else:
                    output += format_run_output(task_output)

            execution_time = time.time() - start_time
            logger.info(f"[get_run_output] Completed in {execution_time:.3f}s")

            output += f"\n⏱️ Retrieved output in {execution_time:.2f}s"
            return output

        except Exception as e:
            execution_time = time.time() - start_time
            logger.error(
                f"[get_run_output] Error after {execution_time:.3f}s: {str(e)}"
            )
            return f"Error getting run output: {str(e)}"
