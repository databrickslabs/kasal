"""
Power BI Field Parameters & Calculation Groups Extraction Tool for CrewAI

Extracts field parameters and calculation groups from Power BI/Microsoft Fabric
semantic models using the Fabric API getDefinition endpoint (TMDL format).

Generates:
1. Field Parameters metadata with measure mappings
2. Calculation Groups with calculation item definitions
3. Unity Catalog SQL for config tables and parameterized queries
4. Integration with Measure Conversion Pipeline for DAX translation

Author: Kasal Team
Date: 2026
"""

import asyncio
import json
import logging
import re
from typing import Any, Coroutine, Dict, List, Mapping, Optional, Type

import httpx
from pydantic import BaseModel, Field, PrivateAttr

from src.services.powerbi.fabric_definition import operation_location
from src.services.powerbi.ids import semantic_model_definition_url
from src.services.tools.base import BaseTool, merge_tool_args
from src.services.tools.powerbi_auth_utils import (
    POWERBI_LOCKED_KEYS,
    log_auth_summary,
)
from src.services.tools.powerbi_field_parameters_utils.markdown_report import (
    MarkdownReport,
    format_markdown_report,
)
from src.services.tools.powerbi_field_parameters_utils.sql_script import (
    build_sql_script,
)
from src.services.tools.powerbi_field_parameters_utils.sql_translation import (
    calc_item_sql_pattern,
    translate_dax_to_sql,
)
from src.services.tools.powerbi_sql_text import (
    sql_int,
    sql_literal,
)
from src.services.tools.powerbi_tmdl_objects import (
    parse_all_measures,
    parse_calculation_groups,
    parse_field_parameters,
)

logger = logging.getLogger(__name__)


# The SQL export lives in powerbi_field_parameters_utils; these names are kept
# here because the tool's tests import them from this module.
_sql_lit = sql_literal
_sql_int = sql_int

# Run-argument values that are example text or an unfilled template, not data.
_PLACEHOLDER_MARKERS = ("your_", "placeholder", "example_", "xxx", "insert_", "<")


def _is_placeholder_arg(value: object) -> bool:
    """True for a run argument that is example text or an unfilled {placeholder}."""
    if not isinstance(value, str):
        return False
    # Check for common placeholder patterns
    if any(p in value.lower() for p in _PLACEHOLDER_MARKERS):
        return True
    # Check for {placeholder} patterns (e.g., {workspace_id}, {dataset_id})
    return bool(re.search(r"^\{[a-z_]+\}$", value))


def _has_unresolved_placeholder(value: object) -> bool:
    """True when a string still contains a {placeholder} token."""
    if not isinstance(value, str):
        return False
    return bool(re.search(r"\{[a-z_]+\}", value))


def _filter_run_kwargs(kwargs: Mapping[str, object]) -> Dict[str, object]:
    """Drop None and placeholder run arguments, logging the placeholders dropped."""
    filtered_kwargs = {
        k: v for k, v in kwargs.items() if v is not None and not _is_placeholder_arg(v)
    }

    # Log what was filtered for debugging
    filtered_out = {
        k: v for k, v in kwargs.items() if v is not None and _is_placeholder_arg(v)
    }
    if filtered_out:
        logger.info(
            f"[PowerBIFieldParametersCalculationGroupsTool] Filtered out placeholder kwargs: {list(filtered_out.keys())}"
        )
    return filtered_kwargs


def _unresolved_parameter_names(
    workspace_id: object, dataset_id: object, auth_config: Mapping[str, object]
) -> List[str]:
    """Names of the required parameters that still hold a {placeholder} value."""
    checked = [
        ("workspace_id", workspace_id),
        ("dataset_id", dataset_id),
        ("tenant_id", auth_config.get("tenant_id")),
        ("client_id", auth_config.get("client_id")),
        ("client_secret", auth_config.get("client_secret")),
        ("username", auth_config.get("username")),
        ("password", auth_config.get("password")),
        ("access_token", auth_config.get("access_token")),
    ]
    return [name for name, value in checked if _has_unresolved_placeholder(value)]


class PowerBIFieldParametersCalculationGroupsSchema(BaseModel):
    """Input schema for PowerBIFieldParametersCalculationGroupsTool."""

    # NOTE: connection/auth/LLM plumbing is injected from tool_configs (__init__),
    # not exposed here: as LLM-fillable params it bloated calls, echoed credentials.

    # ===== UNITY CATALOG TARGET CONFIGURATION =====
    target_catalog: str = Field(
        "main",
        description="[Target] Unity Catalog catalog name for generated SQL (default: 'main').",
    )
    target_schema: str = Field(
        "default",
        description="[Target] Unity Catalog schema name for generated SQL (default: 'default').",
    )

    # ===== OUTPUT OPTIONS =====
    include_sql_translation: bool = Field(
        True,
        description="[Output] Include SQL equivalents for calculation items (default: True).",
    )
    include_metadata_tables: bool = Field(
        True, description="[Output] Generate metadata table DDL (default: True)."
    )
    output_format: str = Field(
        "markdown",
        description="[Output] Output format: 'markdown', 'json', or 'sql' (default: 'markdown').",
    )


class PowerBIFieldParametersCalculationGroupsTool(BaseTool):
    """Power BI Field Parameters & Calculation Groups Extraction Tool.

    Extracts field parameters and calculation groups from Fabric semantic models
    using the Fabric API getDefinition endpoint (TMDL format). Generates:

    1. **Field Parameters**: Dimension tables mapping user-friendly labels to measures
    2. **Calculation Groups**: Time intelligence and other calculation patterns
    3. **Metadata Tables**: Configuration for dynamic SQL generation
    4. **SQL Translation**: Converts DAX calculation items to SQL equivalents

    **Use Cases**:
    - Power BI to Databricks migration
    - AI/BI Genie integration with dynamic measure selection
    - Semantic model documentation

    **Requirements**:
    - Service Principal with SemanticModel.ReadWrite.All permissions
    - Workspace must be a Microsoft Fabric workspace
    - Optional: LLM access for DAX to SQL translation

    **Integration**:
    - Works with Measure Conversion Pipeline for DAX translation
    - Outputs compatible with AI/BI Genie parameterized queries
    """

    name: str = "Power BI Field Parameters & Calculation Groups Tool"
    description: str = (
        "Extracts field parameters and calculation groups from Microsoft Fabric "
        "semantic models using the Fabric API getDefinition endpoint (TMDL format). "
        "Field parameters define dynamic measure selection (KPI selectors). "
        "Calculation groups define reusable calculations (time intelligence). "
        "Generates Unity Catalog metadata tables and SQL for integration with AI/BI tools. "
        "Requires Service Principal with SemanticModel.ReadWrite.All permissions."
    )
    args_schema: Type[BaseModel] = PowerBIFieldParametersCalculationGroupsSchema

    _instance_id: str = PrivateAttr()
    _default_config: Dict[str, Any] = PrivateAttr()

    # Allow extra attributes for config
    model_config = {"arbitrary_types_allowed": True, "extra": "allow"}

    def __init__(self, **kwargs: Any) -> None:
        """Initialize the tool with configuration."""
        import uuid

        instance_id = str(uuid.uuid4())[:8]

        logger.info(
            f"[PowerBIFieldParametersCalculationGroupsTool.__init__] Instance ID: {instance_id}"
        )
        logger.info(
            f"[PowerBIFieldParametersCalculationGroupsTool.__init__] kwargs keys: {list(kwargs.keys())}"
        )

        # Helper to check if a value is a placeholder that should be treated as empty
        def is_placeholder_value(value: Any) -> bool:
            if not isinstance(value, str):
                return False
            # Check for {placeholder} patterns
            if re.search(r"^\{[a-z_]+\}$", value):
                return True
            return False

        # Helper to get value, treating placeholders as None
        def get_filtered_value(key: str, default: Any = None) -> Any:
            value = kwargs.get(key, default)
            if is_placeholder_value(value):
                logger.info(
                    f"[PowerBIFieldParametersCalculationGroupsTool.__init__] Filtering placeholder for {key}: {value}"
                )
                return default
            return value

        # Extract execution_inputs for dynamic parameter resolution
        execution_inputs = kwargs.get("execution_inputs", {})

        # Store configuration values - filter out placeholder values
        default_config = {
            "workspace_id": get_filtered_value("workspace_id"),
            "dataset_id": get_filtered_value("dataset_id"),
            # Authentication credentials
            "tenant_id": get_filtered_value("tenant_id"),
            "client_id": get_filtered_value("client_id"),
            "client_secret": get_filtered_value("client_secret"),
            "username": get_filtered_value("username"),
            "password": get_filtered_value("password"),
            "auth_method": get_filtered_value("auth_method"),
            "access_token": get_filtered_value("access_token"),
            # Target configuration
            "target_catalog": get_filtered_value("target_catalog"),
            "target_schema": get_filtered_value("target_schema"),
            # LLM configuration
            "llm_workspace_url": get_filtered_value("llm_workspace_url"),
            "llm_token": get_filtered_value("llm_token"),
            "llm_model": get_filtered_value(
                "llm_model", "databricks-claude-sonnet-4-5"
            ),
            # Feature flags
            "include_sql_translation": get_filtered_value("include_sql_translation"),
            "include_metadata_tables": get_filtered_value("include_metadata_tables"),
            # Output options
            "output_format": get_filtered_value("output_format"),
            "mode": get_filtered_value(
                "mode", "static"
            ),  # Also store mode for debugging
        }

        # Dynamic parameter resolution
        if execution_inputs:
            resolved_config = {}
            for key, value in default_config.items():
                resolved_config[key] = self._resolve_placeholder(
                    value, execution_inputs
                )
            default_config = resolved_config

        # Log configuration (mask secrets)
        safe_config = {
            k: v if "secret" not in k.lower() and "token" not in k.lower() else "***"
            for k, v in default_config.items()
            if v is not None
        }
        logger.info(
            f"[PowerBIFieldParametersCalculationGroupsTool] Config: {safe_config}"
        )

        # Call parent init
        tool_kwargs = {k: v for k, v in kwargs.items() if k not in default_config}
        super().__init__(**tool_kwargs)

        # Set private attributes
        self._instance_id = instance_id
        self._default_config = default_config

    def _resolve_placeholder(self, value: Any, execution_inputs: Dict[str, Any]) -> Any:
        """Resolve {placeholder} parameters from execution_inputs."""
        if not isinstance(value, str):
            return value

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

        return resolved_value

    def _run(self, **kwargs: Any) -> str:
        """Execute field parameters and calculation groups extraction."""
        try:
            instance_id = getattr(self, "_instance_id", "UNKNOWN")
            logger.info(
                f"[PowerBIFieldParametersCalculationGroupsTool] Instance {instance_id} - _run() called"
            )

            # Extract execution_inputs
            execution_inputs = kwargs.pop("execution_inputs", {})

            # One precedence rule (merge_tool_args): argument > configuration >
            # schema default; credentials and the workspace/dataset stay configured.
            merged_kwargs = merge_tool_args(
                _filter_run_kwargs(kwargs),
                self._default_config,
                schema=self.args_schema,
                locked=POWERBI_LOCKED_KEYS,
            )

            # Resolve dynamic parameters
            if execution_inputs:
                resolved_kwargs = {}
                for key, value in merged_kwargs.items():
                    resolved_kwargs[key] = self._resolve_placeholder(
                        value, execution_inputs
                    )
                merged_kwargs = resolved_kwargs

            # Extract and validate parameters
            workspace_id = merged_kwargs.get("workspace_id")
            dataset_id = merged_kwargs.get("dataset_id")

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

            log_auth_summary("PowerBIFieldParametersCalculationGroupsTool", auth_config)

            # Check for unresolved placeholders (dynamic mode without execution_inputs)
            unresolved = _unresolved_parameter_names(
                workspace_id, dataset_id, auth_config
            )
            if unresolved:
                return self._unresolved_placeholder_error(
                    unresolved, merged_kwargs, kwargs
                )

            # Validate required parameters
            if not workspace_id:
                return "Error: workspace_id is required. Provide via parameter or execution_inputs."
            if not dataset_id:
                return "Error: dataset_id is required. Provide via parameter or execution_inputs."

            # Validate authentication using shared utility (filters out placeholders)
            clean_auth_config = {
                k: v
                for k, v in auth_config.items()
                if v and not _has_unresolved_placeholder(v)
            }
            from src.services.tools.powerbi_auth_utils import validate_auth_config

            is_valid, error_msg = validate_auth_config(clean_auth_config)
            if not is_valid:
                return f"Error: {error_msg}\n\nService Principal requires SemanticModel.ReadWrite.All permission."

            # Run async extraction
            result = self._run_sync(
                self._extract_and_process(
                    workspace_id=workspace_id,
                    dataset_id=dataset_id,
                    auth_config=clean_auth_config,
                    target_catalog=merged_kwargs.get("target_catalog", "main"),
                    target_schema=merged_kwargs.get("target_schema", "default"),
                    include_sql_translation=merged_kwargs.get(
                        "include_sql_translation", True
                    ),
                    include_metadata_tables=merged_kwargs.get(
                        "include_metadata_tables", True
                    ),
                    output_format=merged_kwargs.get("output_format", "markdown"),
                )
            )

            return result

        except Exception as e:
            logger.error(
                f"[PowerBIFieldParametersCalculationGroupsTool] Error: {str(e)}",
                exc_info=True,
            )
            return f"Error: {str(e)}"

    def _unresolved_placeholder_error(
        self,
        unresolved: List[str],
        merged_kwargs: Mapping[str, object],
        kwargs: Mapping[str, object],
    ) -> str:
        """Log the unresolved placeholders and return the user-facing error."""
        workspace_id = merged_kwargs.get("workspace_id")
        dataset_id = merged_kwargs.get("dataset_id")
        # Log detailed debug info
        mode = merged_kwargs.get("mode", "unknown")
        logger.error(
            f"[PowerBIFieldParametersCalculationGroupsTool] Unresolved placeholders: {unresolved}"
        )
        logger.error(f"[PowerBIFieldParametersCalculationGroupsTool] Mode: {mode}")
        logger.error(
            f"[PowerBIFieldParametersCalculationGroupsTool] _default_config keys: {list(self._default_config.keys())}"
        )
        logger.error(
            f"[PowerBIFieldParametersCalculationGroupsTool] kwargs keys: {list(kwargs.keys())}"
        )
        # Log actual values (mask secrets)
        for param_name, param_value in [
            ("workspace_id", workspace_id),
            ("dataset_id", dataset_id),
        ]:
            logger.error(
                f"[PowerBIFieldParametersCalculationGroupsTool] {param_name}: {param_value}"
            )

        return (
            f"Error: Unresolved placeholder(s) detected: {', '.join(unresolved)}\n\n"
            f"**Debug Info**:\n"
            f"- Mode in config: {mode}\n"
            f"- workspace_id value: `{workspace_id}`\n"
            f"- dataset_id value: `{dataset_id}`\n\n"
            "This usually means the tool is configured in **dynamic mode** but no "
            "execution_inputs were provided, OR the task's tool_configs weren't "
            "properly saved/loaded.\n\n"
            "**Solutions**:\n"
            "1. **Re-save the task**: Open the task in the UI, verify you're in Static mode, "
            "enter actual values, and save again\n"
            "2. **Check the crew logs**: Look for `[ToolFactory]` and `tool_config_override` "
            "to see what values are being passed\n"
            "3. **Dynamic mode**: If using dynamic mode, provide values via execution_inputs\n\n"
            "For static configuration, enter real credentials (not {placeholder} values)."
        )

    def _run_sync(self, coro: Coroutine[Any, Any, str]) -> str:
        """Run async coroutine from sync context (ContextVars preserved)."""
        from src.services.tools.async_bridge import run_async_with_context

        return run_async_with_context(coro)

    async def _extract_and_process(
        self,
        workspace_id: str,
        dataset_id: str,
        auth_config: Dict[str, Any],
        target_catalog: str,
        target_schema: str,
        include_sql_translation: bool,
        include_metadata_tables: bool,
        output_format: str,
    ) -> str:
        """Main extraction and processing logic."""
        from src.services.tools.powerbi_auth_utils import (
            get_fabric_access_token_from_config,
        )

        # Step 1: Get Fabric API access token
        logger.info("Obtaining Fabric API access token")
        token = await get_fabric_access_token_from_config(auth_config)

        # Step 2: Fetch TMDL definition
        logger.info(f"Fetching TMDL definition for dataset {dataset_id}")
        tmdl_parts = await self._fetch_tmdl_definition(workspace_id, dataset_id, token)

        if not tmdl_parts:
            return (
                "# Field Parameters & Calculation Groups Extraction\n\n"
                f"**Workspace**: `{workspace_id}`\n"
                f"**Dataset**: `{dataset_id}`\n\n"
                "Error: Could not fetch TMDL definition. Check permissions and IDs."
            )

        # Step 3: Parse Field Parameters
        logger.info("Parsing TMDL for field parameters")
        field_parameters = self._parse_field_parameters(tmdl_parts)

        # Step 4: Parse Calculation Groups
        logger.info("Parsing TMDL for calculation groups")
        calculation_groups = self._parse_calculation_groups(tmdl_parts)

        # Step 5: Extract referenced measures
        logger.info("Extracting referenced measures")
        all_measures = self._parse_all_measures(tmdl_parts)
        referenced_measures = self._get_referenced_measures(
            field_parameters, all_measures
        )

        # Step 6: Generate output
        if output_format == "json":
            return self._format_json_output(
                workspace_id,
                dataset_id,
                field_parameters,
                calculation_groups,
                referenced_measures,
                target_catalog,
                target_schema,
            )
        elif output_format == "sql":
            return self._format_sql_output(
                field_parameters,
                calculation_groups,
                referenced_measures,
                target_catalog,
                target_schema,
            )
        else:
            return self._format_markdown_output(
                workspace_id,
                dataset_id,
                field_parameters,
                calculation_groups,
                referenced_measures,
                target_catalog,
                target_schema,
                include_sql_translation,
                include_metadata_tables,
            )

    async def _fetch_tmdl_definition(
        self,
        workspace_id: str,
        dataset_id: str,
        access_token: str,
    ) -> List[Dict[str, Any]]:
        """Fetch TMDL definition from Fabric API."""
        url = semantic_model_definition_url(workspace_id, dataset_id)

        headers = {
            "Authorization": f"Bearer {access_token}",
            "Content-Type": "application/json",
        }

        async with httpx.AsyncClient(timeout=180.0) as client:
            try:
                # POST to initiate getDefinition
                response = await client.post(url, headers=headers)

                if response.status_code == 202:
                    return await self._await_definition_operation(
                        client, response, headers
                    )

                elif response.status_code == 200:
                    definition = response.json()
                    parts: List[Dict[str, Any]] = definition.get("definition", {}).get(
                        "parts", []
                    )
                    return parts
                else:
                    logger.error(f"Unexpected status code: {response.status_code}")
                    response.raise_for_status()
                    return []

            except httpx.HTTPStatusError as e:
                logger.error(
                    f"HTTP error: {e.response.status_code} - {e.response.text[:500]}"
                )
                return []
            except Exception as e:
                logger.error(f"Error fetching definition: {e}")
                return []

    async def _await_definition_operation(
        self,
        client: httpx.AsyncClient,
        response: httpx.Response,
        headers: Dict[str, str],
    ) -> List[Dict[str, Any]]:
        """Poll a 202 getDefinition operation until it succeeds, fails or times out."""
        location = operation_location(response.headers)  # Fabric hosts only
        if not location:
            logger.error("No trusted Location in 202 response")
            return []

        # Poll until complete
        for attempt in range(60):
            await asyncio.sleep(2)
            poll_response = await client.get(location, headers=headers)
            poll_data = poll_response.json()
            status = poll_data.get("status", "")

            if status == "Succeeded":
                logger.info(f"Definition fetch succeeded after {attempt + 1} poll(s)")
                result_response = await client.get(
                    location + "/result", headers=headers
                )
                result_response.raise_for_status()
                definition = result_response.json()
                parts: List[Dict[str, Any]] = definition.get("definition", {}).get(
                    "parts", []
                )
                return parts
            elif status == "Failed":
                error = poll_data.get("error", {})
                logger.error(f"Definition fetch failed: {error}")
                return []

        logger.error("Definition fetch timed out")
        return []

    def _parse_field_parameters(
        self, tmdl_parts: List[Dict[str, Any]]
    ) -> List[Dict[str, Any]]:
        """Parse TMDL parts to extract field parameters."""
        return parse_field_parameters(tmdl_parts)

    def _parse_calculation_groups(
        self, tmdl_parts: List[Dict[str, Any]]
    ) -> List[Dict[str, Any]]:
        """Parse TMDL parts to extract calculation groups."""
        return parse_calculation_groups(tmdl_parts)

    def _parse_all_measures(
        self, tmdl_parts: List[Dict[str, Any]]
    ) -> Dict[str, Dict[str, Any]]:
        """Parse all measures from TMDL parts."""
        return parse_all_measures(tmdl_parts)

    def _get_referenced_measures(
        self,
        field_parameters: List[Dict[str, Any]],
        all_measures: Dict[str, Dict[str, Any]],
    ) -> List[Dict[str, Any]]:
        """Get measures referenced by field parameters."""
        referenced = []
        seen = set()

        for fp in field_parameters:
            for item in fp.get("items", []):
                measure_name = item.get("source_measure")
                if measure_name and measure_name not in seen:
                    seen.add(measure_name)
                    if measure_name in all_measures:
                        referenced.append(all_measures[measure_name])
                    else:
                        referenced.append(
                            {
                                "name": measure_name,
                                "table": item.get("source_table"),
                                "expression": None,
                            }
                        )

        return referenced

    def _format_markdown_output(
        self,
        workspace_id: str,
        dataset_id: str,
        field_parameters: List[Dict[str, Any]],
        calculation_groups: List[Dict[str, Any]],
        referenced_measures: List[Dict[str, Any]],
        target_catalog: str,
        target_schema: str,
        include_sql_translation: bool,
        include_metadata_tables: bool,
    ) -> str:
        """Format output as markdown."""
        return format_markdown_report(
            MarkdownReport(
                workspace_id=workspace_id,
                dataset_id=dataset_id,
                field_parameters=field_parameters,
                calculation_groups=calculation_groups,
                referenced_measures=referenced_measures,
                target_catalog=target_catalog,
                target_schema=target_schema,
                include_sql_translation=include_sql_translation,
                include_metadata_tables=include_metadata_tables,
            )
        )

    def _format_json_output(
        self,
        workspace_id: str,
        dataset_id: str,
        field_parameters: List[Dict[str, Any]],
        calculation_groups: List[Dict[str, Any]],
        referenced_measures: List[Dict[str, Any]],
        target_catalog: str,
        target_schema: str,
    ) -> str:
        """Format output as JSON."""
        # Remove raw_tmdl from output for cleaner JSON
        clean_fps = []
        for fp in field_parameters:
            clean_fp = {k: v for k, v in fp.items() if k != "raw_tmdl"}
            clean_fps.append(clean_fp)

        clean_cgs = []
        for cg in calculation_groups:
            clean_cg = {k: v for k, v in cg.items() if k != "raw_tmdl"}
            clean_cgs.append(clean_cg)

        result = {
            "workspace_id": workspace_id,
            "dataset_id": dataset_id,
            "target_catalog": target_catalog,
            "target_schema": target_schema,
            "field_parameters": clean_fps,
            "calculation_groups": clean_cgs,
            "referenced_measures": referenced_measures,
            "summary": {
                "field_parameter_count": len(field_parameters),
                "calculation_group_count": len(calculation_groups),
                "calculation_item_count": sum(
                    len(cg["items"]) for cg in calculation_groups
                ),
                "referenced_measure_count": len(referenced_measures),
            },
        }

        return json.dumps(result, indent=2)

    def _format_sql_output(
        self,
        field_parameters: List[Dict[str, Any]],
        calculation_groups: List[Dict[str, Any]],
        referenced_measures: List[Dict[str, Any]],
        target_catalog: str,
        target_schema: str,
    ) -> str:
        """Format output as comprehensive SQL statements (Option C)."""
        return build_sql_script(
            field_parameters,
            calculation_groups,
            referenced_measures,
            target_catalog,
            target_schema,
            translate=self._translate_dax_to_sql_simple,
            pattern_for=self._get_sql_pattern_for_calc_item,
        )

    def _get_sql_pattern_for_calc_item(self, item_name: str) -> str:
        """Get SQL pattern template for a calculation item."""
        return calc_item_sql_pattern(item_name)

    def _translate_dax_to_sql_simple(
        self, dax_expression: Optional[str], table_name: Optional[str]
    ) -> str:
        """Simple DAX to SQL translation for common patterns."""
        return translate_dax_to_sql(dax_expression)
