"""
Power BI Report References Extraction Tool for CrewAI

Extracts visual-to-measure/table references from Power BI/Microsoft Fabric reports
using the Fabric Report Definition API (PBIR format).

Generates:
1. Report structure (pages, visuals)
2. Visual-to-measure mappings (which measures are used in which visuals)
3. Visual-to-table mappings (which tables are referenced by visuals)
4. Cross-reference matrix (measure/table usage across pages)

Author: Kasal Team
Date: 2026
"""

import asyncio
import logging
import re
from typing import Any, Coroutine, Dict, List, Optional, Type

import httpx
from pydantic import BaseModel, Field, PrivateAttr

from src.services.powerbi.fabric_definition import fetch_report_parts
from src.services.powerbi.http_retry import send_with_throttle_retry_async
from src.services.tools.base import BaseTool, merge_tool_args
from src.services.tools.powerbi_auth_utils import (
    POWERBI_LOCKED_KEYS,
    log_auth_summary,
)
from src.services.tools.powerbi_report_references_utils.cross_reference import (
    build_cross_reference,
)
from src.services.tools.powerbi_report_references_utils.multi_output import (
    format_json_output_multi,
    format_markdown_output_multi,
    format_matrix_output_multi,
)
from src.services.tools.powerbi_report_references_utils.pages import (
    build_page_url,
    build_report_url,
    parse_pages,
    parse_report_info,
)
from src.services.tools.powerbi_report_references_utils.records import (
    FailedReport,
    ReportResult,
)
from src.services.tools.powerbi_report_references_utils.references import (
    extract_visual_references,
)
from src.services.tools.powerbi_report_references_utils.visuals import parse_visuals

logger = logging.getLogger(__name__)


class PowerBIReportReferencesSchema(BaseModel):
    """Input schema for PowerBIReportReferencesTool."""

    # ===== POWER BI CONFIGURATION =====
    report_id: Optional[str] = Field(
        None,
        description="[Power BI] Single Report ID (GUID) to extract references from. Leave empty to analyze all reports using the pre-configured dataset.",
    )

    # NOTE: connection/auth/LLM plumbing is injected from tool_configs (__init__),
    # not exposed here: as LLM-fillable params it bloated calls, echoed credentials.

    # ===== OUTPUT OPTIONS =====
    output_format: str = Field(
        "markdown",
        description="[Output] Output format: 'markdown', 'json', or 'matrix' (default: 'markdown').",
    )
    include_visual_details: bool = Field(
        True,
        description="[Output] Include detailed visual configurations (default: True).",
    )
    group_by: str = Field(
        "page",
        description="[Output] Group results by: 'page', 'measure', or 'table' (default: 'page').",
    )


class PowerBIReportReferencesTool(BaseTool):
    """Power BI Report References Extraction Tool.

    Extracts visual-to-measure/table references from Fabric reports
    using the Fabric Report Definition API (PBIR format). Generates:

    1. **Report Structure**: Pages and visuals hierarchy
    2. **Measure References**: Which measures are used in each visual
    3. **Table References**: Which tables are accessed by each visual
    4. **Cross-Reference Matrix**: Usage patterns across pages

    **Use Cases**:
    - Identify which report pages use a specific measure
    - Find unused measures in a report
    - Understand report dependencies on semantic model
    - Impact analysis for measure/table changes

    **Requirements**:
    - Service Principal with Report.ReadWrite.All permissions
    - Workspace must be a Microsoft Fabric workspace
    - Report must be in PBIR format (Fabric reports)

    **API Reference**:
    - POST /v1/workspaces/{workspaceId}/reports/{reportId}/getDefinition
    """

    name: str = "Power BI Report References Tool"
    description: str = (
        "Extracts visual-to-measure/table references from Microsoft Fabric reports "
        "using the Fabric Report Definition API (PBIR format). "
        "Shows which measures, tables, and fields are used in each report page and visual. "
        "Useful for understanding report dependencies, impact analysis, and documentation. "
        "Requires Service Principal with Report.ReadWrite.All permissions."
    )
    args_schema: Type[BaseModel] = PowerBIReportReferencesSchema

    _instance_id: str = PrivateAttr()
    _default_config: Dict[str, Any] = PrivateAttr()

    # Allow extra attributes for config
    model_config = {"arbitrary_types_allowed": True, "extra": "allow"}

    def __init__(self, **kwargs: Any) -> None:
        """Initialize the tool with configuration."""
        import uuid

        instance_id = str(uuid.uuid4())[:8]

        logger.info(
            f"[PowerBIReportReferencesTool.__init__] Instance ID: {instance_id}"
        )
        logger.info(
            f"[PowerBIReportReferencesTool.__init__] kwargs keys: {list(kwargs.keys())}"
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
                    f"[PowerBIReportReferencesTool.__init__] Filtering placeholder for {key}: {value}"
                )
                return default
            return value

        # Extract execution_inputs for dynamic parameter resolution
        execution_inputs = kwargs.get("execution_inputs", {})

        # Store configuration values - filter out placeholder values
        default_config = {
            "workspace_id": get_filtered_value("workspace_id"),
            "dataset_id": get_filtered_value("dataset_id"),
            "report_id": get_filtered_value("report_id"),
            # Authentication credentials
            "tenant_id": get_filtered_value("tenant_id"),
            "client_id": get_filtered_value("client_id"),
            "client_secret": get_filtered_value("client_secret"),
            "username": get_filtered_value("username"),
            "password": get_filtered_value("password"),
            "auth_method": get_filtered_value("auth_method"),
            "access_token": get_filtered_value("access_token"),
            # Output options
            "output_format": get_filtered_value("output_format"),
            "include_visual_details": get_filtered_value("include_visual_details"),
            "group_by": get_filtered_value("group_by"),
            "mode": get_filtered_value("mode", "static"),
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
        logger.info(f"[PowerBIReportReferencesTool] Config: {safe_config}")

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
        """Execute report references extraction."""
        try:
            instance_id = getattr(self, "_instance_id", "UNKNOWN")
            logger.info(
                f"[PowerBIReportReferencesTool] Instance {instance_id} - _run() called"
            )

            # Extract execution_inputs
            execution_inputs = kwargs.pop("execution_inputs", {})

            # Filter placeholder values
            def is_placeholder(value: Any) -> bool:
                if not isinstance(value, str):
                    return False
                patterns = ["your_", "placeholder", "example_", "xxx", "insert_", "<"]
                if any(p in value.lower() for p in patterns):
                    return True
                if re.search(r"^\{[a-z_]+\}$", value):
                    return True
                return False

            filtered_kwargs = {
                k: v
                for k, v in kwargs.items()
                if v is not None and not is_placeholder(v)
            }

            if dropped := [k for k, v in kwargs.items() if is_placeholder(v)]:
                logger.info("[PowerBIReportReferencesTool] placeholders: %s", dropped)

            # One precedence rule (merge_tool_args): argument > configuration >
            # schema default; credentials and the workspace/dataset stay configured.
            merged_kwargs = merge_tool_args(
                filtered_kwargs,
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
            report_id = merged_kwargs.get("report_id")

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

            log_auth_summary("PowerBIReportReferencesTool", auth_config)

            # Helper to check for unresolved placeholders
            def has_unresolved_placeholder(value: Any) -> bool:
                if not isinstance(value, str):
                    return False
                return bool(re.search(r"\{[a-z_]+\}", value))

            # Check for unresolved placeholders
            unresolved = []
            for param_name, param_value in [
                ("workspace_id", workspace_id),
                ("dataset_id", dataset_id),
                ("report_id", report_id),
                ("tenant_id", auth_config.get("tenant_id")),
                ("client_id", auth_config.get("client_id")),
                ("client_secret", auth_config.get("client_secret")),
                ("username", auth_config.get("username")),
                ("password", auth_config.get("password")),
                ("access_token", auth_config.get("access_token")),
            ]:
                if has_unresolved_placeholder(param_value):
                    unresolved.append(param_name)

            if unresolved:
                mode = merged_kwargs.get("mode", "unknown")
                logger.error(
                    f"[PowerBIReportReferencesTool] Unresolved placeholders: {unresolved}"
                )
                return (
                    f"Error: Unresolved placeholder(s) detected: {', '.join(unresolved)}\n\n"
                    f"**Debug Info**:\n"
                    f"- Mode in config: {mode}\n"
                    f"- workspace_id value: `{workspace_id}`\n"
                    f"- report_id value: `{report_id}`\n\n"
                    "For static configuration, enter real values (not {placeholder} values)."
                )

            # Validate required parameters
            if not workspace_id:
                return "Error: workspace_id is required. Provide via parameter or execution_inputs."
            if not dataset_id and not report_id:
                return (
                    "Error: Either dataset_id or report_id is required.\n\n"
                    "**Recommended**: Provide `dataset_id` to discover ALL reports using the dataset.\n"
                    "**Alternative**: Provide `report_id` to analyze a single specific report."
                )

            # Validate authentication using shared utility (filters out placeholders)
            clean_auth_config = {
                k: v
                for k, v in auth_config.items()
                if v and not has_unresolved_placeholder(v)
            }
            from src.services.tools.powerbi_auth_utils import validate_auth_config

            is_valid, error_msg = validate_auth_config(clean_auth_config)
            if not is_valid:
                return f"Error: {error_msg}\n\nService Principal requires Report.ReadWrite.All permission."

            # Run async extraction
            result = self._run_sync(
                self._extract_report_references(
                    workspace_id=workspace_id,
                    dataset_id=dataset_id,
                    report_id=report_id,
                    auth_config=clean_auth_config,
                    output_format=merged_kwargs.get("output_format", "markdown"),
                    include_visual_details=merged_kwargs.get(
                        "include_visual_details", True
                    ),
                    group_by=merged_kwargs.get("group_by", "page"),
                )
            )

            return result

        except Exception as e:
            logger.error(
                f"[PowerBIReportReferencesTool] Error: {str(e)}", exc_info=True
            )
            return f"Error: {str(e)}"

    def _run_sync(self, coro: Coroutine[Any, Any, str]) -> str:
        """Run async coroutine from sync context (ContextVars preserved)."""
        from src.services.tools.async_bridge import run_async_with_context

        return run_async_with_context(coro)

    async def _extract_report_references(
        self,
        workspace_id: str,
        dataset_id: Optional[str],
        report_id: Optional[str],
        auth_config: Dict[str, Any],
        output_format: str,
        include_visual_details: bool,
        group_by: str,
    ) -> str:
        """Main extraction logic for report references."""
        from src.services.tools.powerbi_auth_utils import (
            get_fabric_access_token_from_config,
        )

        # Step 1: Get Fabric API access token
        logger.info("Obtaining Fabric API access token")
        token = await get_fabric_access_token_from_config(auth_config)

        # Step 2: Determine which reports to analyze
        reports_to_analyze: List[Dict[str, Any]] = []

        if dataset_id and not report_id:
            # Discover all reports using this dataset (a requested report wins)
            logger.info(f"Discovering reports using dataset {dataset_id}")
            all_reports = await self._list_workspace_reports(workspace_id, token)

            reports_to_analyze.extend(
                {
                    "id": report.get("id"),
                    # a null or empty name falls back to the id
                    "name": report.get("name") or report.get("id") or "Unknown",
                    "webUrl": report.get("webUrl", ""),
                }
                for report in all_reports
                if report.get("datasetId") == dataset_id
            )

            if not reports_to_analyze:
                return (
                    "# Report References Extraction\n\n"
                    f"**Workspace**: `{workspace_id}`\n"
                    f"**Dataset**: `{dataset_id}`\n\n"
                    "No reports found using this dataset in the workspace.\n\n"
                    "**Possible Causes**:\n"
                    "- No reports have been created from this dataset yet\n"
                    "- Reports exist but use a different dataset ID\n"
                    "- Service Principal lacks access to view reports\n"
                )

            logger.info(
                f"Found {len(reports_to_analyze)} report(s) using dataset {dataset_id}"
            )
        else:
            if report_id is None:  # single-report mode always has a report id
                raise ValueError("report_id is required in single-report mode")
            reports_to_analyze.append(
                {
                    "id": report_id,
                    "name": "Single Report",
                    "webUrl": build_report_url(workspace_id, report_id),
                }
            )

        # Step 3: Process each report
        all_report_results: List[ReportResult] = []
        failed_reports: List[FailedReport] = []

        for report_info in reports_to_analyze:
            rid = report_info["id"]
            rname = report_info["name"]

            logger.info(f"Processing report: {rname} ({rid})")

            try:
                report_parts = await self._fetch_report_definition(
                    workspace_id, rid, token
                )

                if not report_parts:
                    failed_reports.append(
                        {
                            "id": rid,
                            "name": rname,
                            "error": "Could not fetch report definition (not PBIR format or access denied)",
                        }
                    )
                    continue

                all_paths = [p.get("path", "") for p in report_parts]
                logger.info("[Report %s] definition parts: %s", rname, all_paths)

                # Parse report structure
                parsed_report_info = parse_report_info(report_parts)
                pages = parse_pages(report_parts)
                visuals = parse_visuals(report_parts)

                # If no pages found, store debug info
                debug_info = None
                if not pages:
                    debug_info = {
                        "parts_count": len(report_parts),
                        "paths": all_paths[:30],  # First 30 paths for debugging
                        "note": "Report definition found but no pages detected. May not be PBIR format.",
                    }
                    logger.warning(
                        f"[Report {rname}] No pages found. Paths: {all_paths}"
                    )

                # Add page URLs
                for page in pages:
                    page["url"] = build_page_url(workspace_id, rid, page["id"])

                # Extract visual references
                visual_references = extract_visual_references(visuals)

                # Build cross-reference data
                cross_ref = build_cross_reference(pages, visual_references)

                result_entry: ReportResult = {
                    "report_id": rid,
                    "report_name": rname,
                    "report_url": report_info.get("webUrl")
                    or build_report_url(workspace_id, rid),
                    "report_info": parsed_report_info,
                    "pages": pages,
                    "visual_references": visual_references,
                    "cross_ref": cross_ref,
                }

                # Add debug info if no pages found
                if debug_info:
                    result_entry["debug_info"] = debug_info

                all_report_results.append(result_entry)

            except Exception as e:
                logger.warning(f"Error processing report {rname}: {e}", exc_info=True)
                failed_reports.append({"id": rid, "name": rname, "error": str(e)})

        if not all_report_results:
            return (
                "# Report References Extraction\n\n"
                f"**Workspace**: `{workspace_id}`\n"
                f"**Dataset**: `{dataset_id or 'N/A'}`\n\n"
                "Error: Could not process any reports.\n\n"
                "**Failed Reports**:\n"
                + "\n".join([f"- {r['name']}: {r['error']}" for r in failed_reports])
            )

        # Step 4: Generate output
        if output_format == "json":
            return format_json_output_multi(
                workspace_id, dataset_id, all_report_results, failed_reports
            )
        elif output_format == "matrix":
            return format_matrix_output_multi(
                workspace_id, dataset_id, all_report_results
            )
        else:
            return format_markdown_output_multi(
                workspace_id,
                dataset_id,
                all_report_results,
                failed_reports,
                include_visual_details,
                group_by,
            )

    async def _list_workspace_reports(
        self,
        workspace_id: str,
        access_token: str,
    ) -> List[Dict[str, Any]]:
        """List all reports in a workspace."""
        # Use Power BI REST API to list reports
        url = f"https://api.powerbi.com/v1.0/myorg/groups/{workspace_id}/reports"

        headers = {
            "Authorization": f"Bearer {access_token}",
            "Content-Type": "application/json",
        }

        async with httpx.AsyncClient(timeout=60.0) as client:
            try:
                response = await send_with_throttle_retry_async(
                    lambda: client.get(url, headers=headers), "report listing"
                )
                response.raise_for_status()
                data = response.json()
                reports: List[Dict[str, Any]] = data.get("value", [])
                return reports
            except Exception as e:
                logger.error(f"Error listing workspace reports: {e}")
                return []

    async def _fetch_report_definition(
        self,
        workspace_id: str,
        report_id: str,
        access_token: str,
    ) -> List[Dict[str, Any]]:
        """Fetch the report's PBIR parts (base64 payloads) from the Fabric API.

        Shared with the pipeline config: throttling retry, the 202 operation, and the
        PBIR-Legacy fallback (``fabric_definition.fetch_report_parts``) run in a worker
        thread. A report whose legacy definition is converted locally is logged as a warning.
        Returns [] when the definition cannot be read.
        """
        url = f"https://api.fabric.microsoft.com/v1/workspaces/{workspace_id}/reports/{report_id}/getDefinition"
        try:
            parts, used_legacy = await asyncio.to_thread(
                fetch_report_parts, url, access_token
            )
        except (OSError, ValueError, RuntimeError) as e:
            logger.error("Error fetching report definition for %s: %s", report_id, e)
            return []
        if used_legacy:
            logger.warning(
                "Report %s: legacy definition converted to PBIR parts", report_id
            )
        if not parts:
            logger.warning(
                "Report definition returned no parts for report %s", report_id
            )
        return parts
