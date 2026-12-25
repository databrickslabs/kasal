"""
Power BI Hierarchies Extraction Tool for CrewAI

Extracts hierarchies from Power BI/Microsoft Fabric semantic models using the
Fabric API getDefinition endpoint which returns TMDL (Tabular Model Definition Language)
format containing hierarchy definitions.

Requires a Service Principal with SemanticModel.ReadWrite.All permissions on the workspace.
Works with Microsoft Fabric workspaces (not legacy Power BI Service without Fabric).

The tool parses TMDL files to extract hierarchy definitions and generates Unity Catalog
dimension view SQL statements.

Author: Kasal Team
Date: 2025
"""

import asyncio
import base64
import logging
from typing import Any, Coroutine, Dict, Type

import httpx
from pydantic import BaseModel, Field, PrivateAttr

from src.services.powerbi.fabric_definition import operation_location
from src.services.powerbi.ids import semantic_model_definition_url
from src.services.tools.base import BaseTool, merge_tool_args
from src.services.tools.powerbi_auth_utils import (
    POWERBI_LOCKED_KEYS,
    log_auth_summary,
)
from src.services.tools.powerbi_hierarchies_utils.dimension_sql import (
    generate_dimension_sql,
)
from src.services.tools.powerbi_hierarchies_utils.models import (
    DefinitionPart,
    DimensionSql,
    FetchError,
    Hierarchy,
    HierarchyRequest,
)
from src.services.tools.powerbi_hierarchies_utils.report import (
    fetch_error_report,
    format_output,
    no_hierarchies_report,
)
from src.services.tools.powerbi_hierarchies_utils.tmdl import parse_tmdl_hierarchies

logger = logging.getLogger(__name__)

# The kind of error (``FetchError``) and the warning logged for each status the Fabric API
# answers getDefinition with when it will not give the definition; any other is "api_error".
_STATUS_ERRORS: Dict[int, tuple[str, str]] = {
    404: (
        "not_fabric_workspace",
        "Fabric API returned 404. This may indicate the workspace is not a "
        "Microsoft Fabric workspace or the semantic model ID is incorrect.",
    ),
    401: (
        "unauthorized",
        "Fabric API returned 401 Unauthorized. Ensure the Service Principal "
        "has SemanticModel.ReadWrite.All permissions.",
    ),
    403: (
        "forbidden",
        "Fabric API returned 403 Forbidden. The Service Principal may lack "
        "required permissions or the semantic model has encrypted sensitivity labels.",
    ),
}


def _status_error(response: httpx.Response) -> FetchError:
    """The error of a getDefinition answer that is not a success (``raise_for_status``)."""
    known = _STATUS_ERRORS.get(response.status_code)
    if known is not None:
        error, warning = known
        logger.warning(warning)
        return {"_error": error}
    logger.error(f"Fabric API error: {response.status_code} - {response.text[:500]}")
    return {"_error": "api_error", "_status": response.status_code}


class PowerBIHierarchiesSchema(BaseModel):
    """Input schema for PowerBIHierarchiesTool."""

    # NOTE: connection / auth / LLM plumbing is deliberately NOT part of this
    # schema. Those values are injected at tool-construction time from
    # tool_configs (see __init__) — exposing them as LLM-fillable parameters
    # bloated every LLM call and invited the model to echo credentials.

    # ===== UNITY CATALOG TARGET CONFIGURATION =====
    target_catalog: str = Field(
        "main",
        description="[Target] Unity Catalog catalog name for dimension views (default: 'main'). Supports {placeholder} for dynamic mode.",
    )
    target_schema: str = Field(
        "default",
        description="[Target] Unity Catalog schema name for dimension views (default: 'default'). Supports {placeholder} for dynamic mode.",
    )

    # ===== OUTPUT OPTIONS =====
    skip_system_tables: bool = Field(
        True,
        description="[Output] Skip system hierarchies like LocalDateTable (default: True)",
    )
    include_hidden: bool = Field(
        False, description="[Output] Include hidden hierarchies (default: False)"
    )


class PowerBIHierarchiesTool(BaseTool):
    """
    Power BI / Microsoft Fabric Hierarchies Extraction Tool.

    Extracts hierarchies from Fabric semantic models using the Fabric API getDefinition
    endpoint which returns TMDL (Tabular Model Definition Language) format. Parses the
    TMDL to extract hierarchy definitions and generates Unity Catalog dimension views.

    **IMPORTANT**: This tool works with Microsoft Fabric workspaces. For legacy Power BI
    Service workspaces (without Fabric), hierarchies require XMLA endpoint access.

    **Requirements**:
    - Service Principal with SemanticModel.ReadWrite.All or Item.ReadWrite.All permissions
    - Workspace must be a Microsoft Fabric workspace
    - Semantic model must not have encrypted sensitivity labels

    **Capabilities**:
    - Extract all hierarchies from a Fabric semantic model via TMDL
    - Extract hierarchy levels with ordinal positions
    - Generate Unity Catalog dimension view SQL
    - Document drill-down paths for BI tools

    **Example Use Cases**:
    1. Migrate Power BI hierarchies to Databricks as dimension views
    2. Document Power BI data model drill-down structures
    3. Generate DDL for dimension tables based on Power BI model
    4. Analyze hierarchy patterns for migration planning

    **Output Format**:
    Returns a formatted report with:
    - List of all hierarchies with their levels
    - Drill-down paths (e.g., Country → City → PostalCode)
    - Unity Catalog CREATE VIEW statements for dimensions
    - Summary statistics
    """

    name: str = "Power BI Hierarchies Tool"
    description: str = (
        "Extracts hierarchies from Microsoft Fabric semantic models using the Fabric API "
        "getDefinition endpoint (TMDL format). Generates Unity Catalog dimension views. "
        "Requires a Service Principal with SemanticModel.ReadWrite.All permissions. "
        "Works with Fabric workspaces only. Configure workspace_id, dataset_id, and credentials."
    )
    args_schema: Type[BaseModel] = PowerBIHierarchiesSchema

    # Private attributes
    _instance_id: str = PrivateAttr()
    _default_config: Dict[str, Any] = PrivateAttr()

    # Allow extra attributes for config
    model_config = {"arbitrary_types_allowed": True, "extra": "allow"}

    def __init__(self, **kwargs: Any) -> None:
        """Initialize the Power BI Hierarchies tool."""
        import uuid

        instance_id = str(uuid.uuid4())[:8]

        logger.info(f"[PowerBIHierarchiesTool.__init__] Instance ID: {instance_id}")
        logger.info(
            f"[PowerBIHierarchiesTool.__init__] Received kwargs keys: {list(kwargs.keys())}"
        )

        # Extract execution_inputs if provided (for dynamic parameter resolution)
        execution_inputs = kwargs.get("execution_inputs", {})

        # Store config values
        default_config: Dict[str, object] = {
            # Power BI Configuration
            "workspace_id": kwargs.get("workspace_id"),
            "dataset_id": kwargs.get("dataset_id"),
            # Service Principal Authentication
            "tenant_id": kwargs.get("tenant_id"),
            "client_id": kwargs.get("client_id"),
            "client_secret": kwargs.get("client_secret"),
            # Service Account Authentication
            "username": kwargs.get("username"),
            "password": kwargs.get("password"),
            "auth_method": kwargs.get("auth_method"),
            # User OAuth token (alternative to Service Principal)
            "access_token": kwargs.get("access_token"),
            # Unity Catalog Target
            "target_catalog": kwargs.get("target_catalog"),
            "target_schema": kwargs.get("target_schema"),
            # Output Options (defaults live in the args schema)
            "skip_system_tables": kwargs.get("skip_system_tables"),
            "include_hidden": kwargs.get("include_hidden"),
        }

        # DYNAMIC PARAMETER RESOLUTION
        if execution_inputs:
            logger.info(
                f"[PowerBIHierarchiesTool.__init__] Instance {instance_id} - Resolving parameters from execution_inputs"
            )
            default_config = {
                key: self._resolve_parameter(value, execution_inputs)
                for key, value in default_config.items()
            }

        # Call parent __init__
        tool_kwargs = {k: v for k, v in kwargs.items() if k not in default_config}
        super().__init__(**tool_kwargs)

        # Set private attributes
        self._instance_id = instance_id
        self._default_config = default_config

        logger.info(
            f"[PowerBIHierarchiesTool.__init__] Instance {instance_id} initialized"
        )

    def _resolve_parameter(self, value: Any, execution_inputs: Dict[str, Any]) -> Any:
        """Resolve parameter placeholders in configuration values."""
        if not isinstance(value, str):
            return value

        import re

        placeholders = re.findall(r"\{(\w+)\}", value)

        if not placeholders:
            return value

        resolved_value = value
        for placeholder in placeholders:
            if placeholder in execution_inputs:
                replacement = str(execution_inputs[placeholder])
                resolved_value = resolved_value.replace(
                    f"{{{placeholder}}}", replacement
                )
                # The name only: an execution input can be a credential.
                logger.info("[PARAM RESOLUTION] Resolved {%s}", placeholder)

        return resolved_value

    def _run(self, **kwargs: Any) -> str:
        """Execute hierarchy extraction."""
        try:
            instance_id = getattr(self, "_instance_id", "UNKNOWN")
            logger.info(
                f"[PowerBIHierarchiesTool] Instance {instance_id} - _run() called"
            )

            # Extract execution_inputs if provided
            execution_inputs = kwargs.pop("execution_inputs", {})

            # Filter out placeholder values
            def is_placeholder(value: Any) -> bool:
                if not isinstance(value, str):
                    return False
                placeholder_patterns = [
                    "your_",
                    "your-",
                    "<your",
                    "[your",
                    "placeholder",
                    "example_",
                    "example-",
                    "xxx",
                    "yyy",
                    "zzz",
                    "insert_",
                    "enter_",
                    "put_",
                    "replace_",
                    "fill_in",
                ]
                value_lower = value.lower()
                return any(pattern in value_lower for pattern in placeholder_patterns)

            filtered_kwargs = {
                k: v
                for k, v in kwargs.items()
                if v is not None and not is_placeholder(v)
            }

            # One precedence rule (merge_tool_args): argument > configuration >
            # schema default; credentials and the workspace/dataset stay configured.
            merged_kwargs = merge_tool_args(
                filtered_kwargs,
                self._default_config,
                schema=self.args_schema,
                locked=POWERBI_LOCKED_KEYS,
            )

            # Dynamic parameter resolution
            if execution_inputs:
                resolved_kwargs = {}
                for key, value in merged_kwargs.items():
                    resolved_kwargs[key] = self._resolve_parameter(
                        value, execution_inputs
                    )
                merged_kwargs = resolved_kwargs

            # Extract parameters
            workspace_id = merged_kwargs.get("workspace_id")
            dataset_id = merged_kwargs.get("dataset_id")

            # DEBUG: Log merged_kwargs to see what we're working with
            logger.info("[PowerBIHierarchiesTool] MERGED KWARGS DEBUG:")
            logger.info(f"  workspace_id: {workspace_id}")
            logger.info(f"  dataset_id: {dataset_id}")
            logger.info(
                f"  auth_method in merged_kwargs: {merged_kwargs.get('auth_method')}"
            )
            logger.info(f"  username set: {bool(merged_kwargs.get('username'))}")
            logger.info(
                f"  Has client_secret: {bool(merged_kwargs.get('client_secret'))}"
            )

            # Build auth config
            auth_config = {
                "tenant_id": merged_kwargs.get("tenant_id"),
                "client_id": merged_kwargs.get("client_id"),
                "client_secret": merged_kwargs.get("client_secret"),
                "username": merged_kwargs.get("username"),
                "password": merged_kwargs.get("password"),
                "auth_method": merged_kwargs.get("auth_method"),
                "access_token": merged_kwargs.get("access_token"),
            }

            log_auth_summary("PowerBIHierarchiesTool", auth_config)

            # Validate required parameters
            if not workspace_id:
                return "Error: workspace_id is required"
            if not dataset_id:
                return "Error: dataset_id is required"

            # Validate authentication using shared utility
            from src.services.tools.powerbi_auth_utils import validate_auth_config

            is_valid, error_msg = validate_auth_config(auth_config)
            if not is_valid:
                return f"Error: {error_msg}"

            logger.info(
                f"[PowerBIHierarchiesTool] Extracting hierarchies from dataset {dataset_id}"
            )

            # Run async extraction
            request = HierarchyRequest(
                workspace_id=workspace_id,
                dataset_id=dataset_id,
                target_catalog=merged_kwargs.get("target_catalog", "main"),
                target_schema=merged_kwargs.get("target_schema", "default"),
                skip_system_tables=merged_kwargs.get("skip_system_tables", True),
                include_hidden=merged_kwargs.get("include_hidden", False),
            )
            result = self._run_sync(
                self._extract_hierarchies(request=request, auth_config=auth_config)
            )

            return result

        except Exception as e:
            logger.error(f"PowerBIHierarchiesTool error: {str(e)}", exc_info=True)
            return f"Error: {str(e)}"

    def _run_sync(self, coro: Coroutine[Any, Any, str]) -> str:
        """Run async coroutine from sync context (ContextVars preserved)."""
        from src.services.tools.async_bridge import run_async_with_context

        return run_async_with_context(coro)

    async def _extract_hierarchies(
        self, request: HierarchyRequest, auth_config: Dict[str, Any]
    ) -> str:
        """Extract hierarchies and format output."""

        # Get access token using shared auth utility
        from src.services.tools.powerbi_auth_utils import (
            get_powerbi_access_token_from_config,
        )

        token = await get_powerbi_access_token_from_config(auth_config)
        fetched = await self._fetch_hierarchies(request, token)
        if isinstance(fetched, dict):
            return fetch_error_report(request, fetched)
        if not fetched:
            return no_hierarchies_report(request)
        sql_output = self._generate_dimension_sql(
            hierarchies=fetched,
            target_catalog=request.target_catalog,
            target_schema=request.target_schema,
        )
        return format_output(request, fetched, sql_output)

    async def _fetch_hierarchies(
        self, request: HierarchyRequest, access_token: str
    ) -> list[Hierarchy] | FetchError:
        """
        Fetch hierarchies using the Microsoft Fabric API getDefinition endpoint.

        The Fabric API returns the semantic model definition in TMDL format,
        which includes hierarchy definitions. This method parses the TMDL to
        extract hierarchy information.

        Flow:
        1. POST to getDefinition → returns 202 with Location header
        2. Poll the Location URL until status is "Succeeded"
        3. GET location + "/result" to get the actual TMDL definition
        4. Parse TMDL files to extract hierarchies

        If the Fabric API is not available (non-Fabric workspace), returns an
        error marker with guidance on alternative approaches.
        """
        # Fabric API endpoint for getting semantic model definition
        url = semantic_model_definition_url(request.workspace_id, request.dataset_id)

        headers = {
            "Authorization": f"Bearer {access_token}",
            "Content-Type": "application/json",
        }

        logger.info("Fetching semantic model definition from Fabric API...")

        async with httpx.AsyncClient(timeout=180.0) as client:
            try:
                outcome = await self._definition_response(client, url, headers)
                if isinstance(outcome, dict):
                    return outcome
                definition_data = outcome.json() if outcome is not None else None
                if not definition_data:
                    return {
                        "_error": "api_error",
                        "_message": "No definition data received",
                    }

                # Step 4: Parse the TMDL parts
                parts = definition_data.get("definition", {}).get("parts", [])
                if not parts:
                    logger.warning("No TMDL parts found in definition response")
                    return []
                hierarchies = self._hierarchies_from_parts(parts, request)
                logger.info(f"Extracted {len(hierarchies)} hierarchy(ies) from TMDL")
                return hierarchies

            except httpx.HTTPStatusError as e:
                return _status_error(e.response)
            except Exception as e:
                logger.error(f"Failed to fetch hierarchies from Fabric API: {e}")
                return {"_error": "api_error", "_message": str(e)}

    async def _definition_response(
        self, client: httpx.AsyncClient, url: str, headers: Dict[str, str]
    ) -> httpx.Response | FetchError | None:
        """The response that carries the definition: the POST's own (200), or the result of
        the long-running operation it starts (202). None when it answers another success.
        """
        # Step 1: POST to getDefinition endpoint (initiates long-running operation)
        response = await client.post(url, headers=headers)
        if response.status_code == 202:
            return await self._operation_result(client, response, headers)
        if response.status_code == 200:
            # Direct response (no long-running operation)
            return response
        response.raise_for_status()
        return None

    async def _operation_result(
        self,
        client: httpx.AsyncClient,
        response: httpx.Response,
        headers: Dict[str, str],
    ) -> httpx.Response | FetchError:
        """Step 2: poll the operation a 202 started until it has succeeded, then its result."""
        # Only a Fabric host is polled: the request carries the token.
        location = operation_location(response.headers)
        if not location:
            return {
                "_error": "api_error",
                "_message": "No trusted Location in 202 response",
            }

        retry_after = int(response.headers.get("Retry-After", "5"))
        logger.info(f"Long-running operation started. Polling every {retry_after}s...")

        for attempt in range(60):  # Max 5 minutes of polling
            await asyncio.sleep(retry_after)
            poll_response = await client.get(location, headers=headers)
            if poll_response.status_code == 202:
                # Still processing
                retry_after = int(poll_response.headers.get("Retry-After", "5"))
                continue
            if poll_response.status_code != 200:
                poll_response.raise_for_status()
                continue
            outcome = await self._poll_outcome(
                client, poll_response, location, headers, attempt
            )
            if outcome is not None:
                return outcome
        return {
            "_error": "timeout",
            "_message": "Fabric API request timed out after 5 minutes",
        }

    async def _poll_outcome(
        self,
        client: httpx.AsyncClient,
        poll_response: httpx.Response,
        location: str,
        headers: Dict[str, str],
        attempt: int,
    ) -> httpx.Response | FetchError | None:
        """What one 200 poll says: the result (Succeeded), an error (Failed), or None while
        the operation still runs."""
        poll_data = poll_response.json()
        status = poll_data.get("status", "")

        if status == "Succeeded":
            logger.info(f"Operation succeeded after {attempt + 1} poll(s)")

            # Step 3: GET the result from location + "/result"
            result_url = (
                location + "/result" if not location.endswith("/result") else location
            )
            result_response = await client.get(result_url, headers=headers)
            result_response.raise_for_status()
            return result_response
        if status == "Failed":
            error_msg = poll_data.get("error", "Unknown error")
            logger.error(f"Operation failed: {error_msg}")
            return {"_error": "api_error", "_message": f"Operation failed: {error_msg}"}
        # Still running, continue polling
        logger.debug(f"Status: {status}, continuing to poll...")
        return None

    def _hierarchies_from_parts(
        self, parts: list[DefinitionPart], request: HierarchyRequest
    ) -> list[Hierarchy]:
        """The hierarchies of every table definition file; a file that cannot be read is
        logged and skipped."""
        hierarchies: list[Hierarchy] = []
        for part in parts:
            path = part.get("path", "")
            payload = part.get("payload", "")

            # Only process table definition files
            if "definition/tables/" in path and path.endswith(".tmdl"):
                try:
                    # Decode base64 content
                    tmdl_content = base64.b64decode(payload).decode("utf-8")

                    # Parse hierarchies from TMDL
                    table_hierarchies = parse_tmdl_hierarchies(
                        tmdl_content, request.skip_system_tables, request.include_hidden
                    )
                    hierarchies.extend(table_hierarchies)

                except Exception as e:
                    logger.warning(f"Failed to parse TMDL from {path}: {e}")
        return hierarchies

    def _generate_dimension_sql(
        self,
        hierarchies: list[Hierarchy],
        target_catalog: str,
        target_schema: str,
    ) -> DimensionSql:
        """
        Generate Unity Catalog SQL statements for hierarchies.

        Returns:
            Dict with:
            - dimension_views: List of CREATE VIEW statements with hierarchy_path
            - metadata_table_ddl: CREATE TABLE statement for _metadata_hierarchies
            - metadata_inserts: INSERT statements for hierarchy metadata
        """
        return generate_dimension_sql(hierarchies, target_catalog, target_schema)
