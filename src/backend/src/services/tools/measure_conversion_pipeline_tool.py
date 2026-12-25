"""
Measure Conversion Pipeline Tool for CrewAI
Universal converter: Any source (Power BI, Tableau, YAML) → Any target (DAX, SQL, UC Metrics)
"""

import logging
from typing import (
    TYPE_CHECKING,
    Any,
    Dict,
    List,
    Literal,
    Mapping,
    Optional,
    Tuple,
    Type,
)

from pydantic import BaseModel, Field, PrivateAttr

from src.services.converters.base.connectors import ConnectorType

# Import converters
from src.services.converters.pipeline import ConversionPipeline
from src.services.tools.base import BaseTool, ToolArgs, merge_tool_args
from src.services.tools.measure_conversion_utils import (
    OUTBOUND_FORMATS,
    ConversionSummary,
    conversion_header,
    describe_auth_method,
    format_dax_measures,
    is_placeholder,
    outbound_params,
    powerbi_auth_config,
    powerbi_extract_params,
    powerbi_inbound_params,
    redact_credentials,
    resolve_placeholders,
    selection_error,
    set_credentials,
    untranslated_sql,
)
from src.utils.sensitive_data_utils import mask_sensitive_fields

if TYPE_CHECKING:
    from src.services.converters.base.models import KPIDefinition
    from src.services.converters.formats.sql.models import (
        SQLQuery,
        SQLTranslationResult,
    )

logger = logging.getLogger(__name__)

#: Configured values an agent argument never displaces (``merge_tool_args``).
_LOCKED_KEYS = frozenset(
    {
        "powerbi_tenant_id",
        "powerbi_client_id",
        "powerbi_client_secret",
        "powerbi_username",
        "powerbi_password",
        "powerbi_access_token",
        "powerbi_auth_method",
        "powerbi_semantic_model_id",
        "powerbi_group_id",
        "inbound_connector",
        "outbound_format",
    }
)


class MeasureConversionPipelineSchema(BaseModel):
    """Input schema for MeasureConversionPipelineTool."""

    # ===== INBOUND CONNECTOR SELECTION =====
    inbound_connector: Optional[Literal["powerbi", "yaml"]] = Field(
        None,
        description="[OPTIONAL - Pre-configured] Source connector type: 'powerbi' (Power BI dataset), 'yaml' (YAML file). Leave empty to use pre-configured value.",
    )

    # ===== INBOUND: POWER BI CONFIGURATION =====
    powerbi_semantic_model_id: Optional[str] = Field(
        None,
        description="[Power BI] Dataset/semantic model ID (required if inbound_connector='powerbi')",
    )
    powerbi_group_id: Optional[str] = Field(
        None,
        description="[Power BI] Workspace ID (required if inbound_connector='powerbi')",
    )

    # NOTE: Power BI credentials and auth_method are deliberately NOT part of
    # this schema: they come from the tool configuration (__init__) only, so
    # the model is never invited to fill or echo them.

    # Other Power BI settings
    powerbi_info_table_name: str = Field(
        "Info Measures",
        description="[Power BI] Name of the Info Measures table (default: 'Info Measures')",
    )
    powerbi_include_hidden: bool = Field(
        False,
        description="[Power BI] Include hidden measures in extraction (default: False)",
    )
    powerbi_filter_pattern: Optional[str] = Field(
        None, description="[Power BI] Regex pattern to filter measure names (optional)"
    )

    # ===== INBOUND: YAML CONFIGURATION =====
    yaml_content: Optional[str] = Field(
        None,
        description="[YAML] YAML content as string (required if inbound_connector='yaml')",
    )

    # ===== OUTBOUND FORMAT SELECTION =====
    outbound_format: Optional[Literal["dax", "sql", "uc_metrics"]] = Field(
        None,
        description="[OPTIONAL - Pre-configured] Target output format: 'dax' (Power BI), 'sql' (SQL dialects), 'uc_metrics' (Databricks UC Metrics). Leave empty to use pre-configured value.",
    )

    # ===== OUTBOUND: SQL CONFIGURATION =====
    sql_dialect: str = Field(
        "databricks",
        description="[SQL] SQL dialect: 'databricks', 'postgresql', 'mysql', 'sqlserver', 'snowflake', 'bigquery', 'standard' (default: 'databricks')",
    )
    sql_include_comments: bool = Field(
        True,
        description="[SQL] Include descriptive comments in SQL output (default: True)",
    )
    sql_process_structures: bool = Field(
        True, description="[SQL] Process time intelligence structures (default: True)"
    )

    # ===== OUTBOUND: UC METRICS CONFIGURATION =====
    uc_catalog: str = Field(
        "main", description="[UC Metrics] Unity Catalog catalog name (default: 'main')"
    )
    uc_schema: str = Field(
        "default",
        description="[UC Metrics] Unity Catalog schema name (default: 'default')",
    )
    uc_process_structures: bool = Field(
        True,
        description="[UC Metrics] Process time intelligence structures (default: True)",
    )

    # ===== OUTBOUND: DAX CONFIGURATION =====
    dax_process_structures: bool = Field(
        True, description="[DAX] Process time intelligence structures (default: True)"
    )

    # ===== GENERAL CONFIGURATION =====
    definition_name: Optional[str] = Field(
        None,
        description="Name for the generated KPI definition (default: auto-generated)",
    )


class MeasureConversionPipelineTool(BaseTool):
    """
    Universal Measure Conversion Pipeline.

    Convert measures between different BI platforms and formats:

    **Inbound Connectors** (Sources):
    - **Power BI**: Extract measures from Power BI datasets via REST API
    - **YAML**: Load measures from YAML definition files
    - Coming Soon: Tableau, Excel, Looker

    **Outbound Formats** (Targets):
    - **DAX**: Power BI / Analysis Services measures
    - **SQL**: Multiple SQL dialects (Databricks, PostgreSQL, MySQL, etc.)
    - **UC Metrics**: Databricks Unity Catalog Metrics Store

    **Example Workflows**:
    1. Power BI → SQL: Migrate Power BI measures to Databricks
    2. YAML → DAX: Generate Power BI measures from YAML specs
    3. Power BI → UC Metrics: Export to Databricks Metrics Store
    4. YAML → SQL: Create SQL views from business logic definitions

    **Configuration**:
    - Select inbound_connector ('powerbi' or 'yaml')
    - Configure source-specific parameters
    - Select outbound_format ('dax', 'sql', 'uc_metrics')
    - Configure target-specific parameters
    - Execute conversion
    """

    name: str = "Measure Conversion Pipeline"
    description: str = (
        "Universal measure conversion pipeline - PRE-CONFIGURED and ready to use. "
        "This tool has been configured with source and target formats. "
        "Simply call this tool WITHOUT any parameters to execute the conversion. "
        "The tool will convert measures from the configured source format to the configured target format. "
        "Returns formatted output in the target format (DAX, SQL, or UC Metrics)."
    )
    args_schema: Type[BaseModel] = MeasureConversionPipelineSchema

    # Private attributes (not part of schema)
    _pipeline: Any = PrivateAttr()
    _instance_id: str = PrivateAttr()
    _default_config: Dict[str, Any] = PrivateAttr()

    # Allow extra attributes for pipeline and config
    model_config = {"arbitrary_types_allowed": True, "extra": "allow"}

    def __init__(self, **kwargs: Any) -> None:
        """Initialize the Measure Conversion Pipeline tool."""
        # ===== DEBUG: Generate unique instance ID =====
        import uuid

        instance_id = str(uuid.uuid4())[:8]

        # ===== DEBUG: Log what kwargs we received =====
        logger.info(
            f"[MeasureConversionPipelineTool.__init__] Instance ID: {instance_id}"
        )
        logger.info(
            f"[MeasureConversionPipelineTool.__init__] Received kwargs keys: {list(kwargs.keys())}"
        )
        logger.info(
            f"[MeasureConversionPipelineTool.__init__] inbound_connector: {kwargs.get('inbound_connector', 'NOT PROVIDED')}"
        )
        logger.info(
            f"[MeasureConversionPipelineTool.__init__] powerbi_semantic_model_id: {kwargs.get('powerbi_semantic_model_id', 'NOT PROVIDED')}"
        )
        logger.info(
            f"[MeasureConversionPipelineTool.__init__] outbound_format: {kwargs.get('outbound_format', 'NOT PROVIDED')}"
        )
        logger.info(
            f"[MeasureConversionPipelineTool.__init__] 🔍 powerbi_auth_method FROM TOOL_FACTORY: {kwargs.get('powerbi_auth_method', 'NOT PROVIDED')}"
        )

        # Extract execution_inputs if provided (for dynamic parameter resolution)
        execution_inputs = kwargs.get("execution_inputs", {})

        # Store config values temporarily
        default_config: Dict[str, object] = {
            # Inbound connector
            "inbound_connector": kwargs.get("inbound_connector"),
            # Power BI params
            "powerbi_semantic_model_id": kwargs.get("powerbi_semantic_model_id"),
            "powerbi_group_id": kwargs.get("powerbi_group_id"),
            # Power BI Service Principal authentication
            "powerbi_tenant_id": kwargs.get("powerbi_tenant_id"),
            "powerbi_client_id": kwargs.get("powerbi_client_id"),
            "powerbi_client_secret": kwargs.get("powerbi_client_secret"),
            # Power BI Service Account authentication
            "powerbi_username": kwargs.get("powerbi_username"),
            "powerbi_password": kwargs.get("powerbi_password"),
            "powerbi_auth_method": kwargs.get("powerbi_auth_method"),
            # Power BI User OAuth token (alternative to Service Principal/Service Account)
            "powerbi_access_token": kwargs.get("powerbi_access_token"),
            # Power BI other settings
            "powerbi_info_table_name": kwargs.get("powerbi_info_table_name"),
            "powerbi_include_hidden": kwargs.get("powerbi_include_hidden"),
            "powerbi_filter_pattern": kwargs.get("powerbi_filter_pattern"),
            # YAML params
            "yaml_content": kwargs.get("yaml_content"),
            # Outbound format
            "outbound_format": kwargs.get("outbound_format"),
            # SQL params
            "sql_dialect": kwargs.get("sql_dialect"),
            "sql_include_comments": kwargs.get("sql_include_comments"),
            "sql_process_structures": kwargs.get("sql_process_structures"),
            # UC Metrics params
            "uc_catalog": kwargs.get("uc_catalog"),
            "uc_schema": kwargs.get("uc_schema"),
            "uc_process_structures": kwargs.get("uc_process_structures"),
            # DAX params
            "dax_process_structures": kwargs.get("dax_process_structures"),
            # General
            "definition_name": kwargs.get("definition_name"),
        }

        # DYNAMIC PARAMETER RESOLUTION: If execution_inputs provided, resolve placeholders during init
        if execution_inputs:
            logger.info(
                f"[MeasureConversionPipelineTool.__init__] Instance {instance_id} - Resolving parameters from execution_inputs: {list(execution_inputs.keys())}"
            )
            default_config = {
                key: self._resolve_parameter(value, execution_inputs)
                for key, value in default_config.items()
            }

        # Call parent __init__ with filtered kwargs (remove our custom config params)
        # BaseTool expects certain parameters like 'result_as_answer'
        tool_kwargs = {k: v for k, v in kwargs.items() if k not in default_config}
        super().__init__(**tool_kwargs)

        # Set private attributes AFTER super().__init__()
        self._instance_id = instance_id
        self._default_config = default_config
        self._pipeline = ConversionPipeline()

        logger.info(
            "[MeasureConversionPipelineTool.__init__] Instance %s initialized with config: %s",
            instance_id,
            mask_sensitive_fields(redact_credentials(default_config)),
        )

    def _resolve_parameter(
        self, value: object, execution_inputs: Mapping[str, object]
    ) -> object:
        """``value`` with its ``{name}`` placeholders filled in."""
        return resolve_placeholders(value, execution_inputs)

    def _run(self, **kwargs: Any) -> str:
        """
        Execute measure conversion pipeline.

        Args:
            inbound_connector: Source type ('powerbi', 'yaml')
            outbound_format: Target format ('dax', 'sql', 'uc_metrics')
            execution_inputs: Dictionary of dynamic parameter values (for external app integration)
            [source-specific parameters]
            [target-specific parameters]

        Returns:
            Formatted output in the target format
        """
        try:
            # ===== PROMINENT EXECUTION LOG =====
            logger.info("=" * 80)
            logger.info(
                "🔧 TOOL EXECUTION: MeasureConversionPipelineTool._run() STARTED"
            )
            logger.info("=" * 80)

            instance_id = getattr(self, "_instance_id", "UNKNOWN")
            logger.info("[TOOL CALL] Instance %s - _run() called", instance_id)
            logger.info(
                "[TOOL CALL] Instance %s - Received kwargs: %s",
                instance_id,
                list(kwargs.keys()),
            )

            # Extract execution_inputs if provided (for dynamic parameter resolution)
            execution_inputs = kwargs.pop("execution_inputs", {})
            merged_kwargs = self._merge_arguments(kwargs, execution_inputs, instance_id)

            # A key configured as None is "not configured": use the default.
            inbound_connector = merged_kwargs.get("inbound_connector") or "powerbi"
            outbound_format = merged_kwargs.get("outbound_format") or "dax"
            logger.info(
                "[TOOL CALL] Instance %s - Executing conversion: inbound=%s, outbound=%s",
                instance_id,
                inbound_connector,
                outbound_format,
            )
            error = selection_error(inbound_connector, outbound_format)
            if error:
                return error
            logger.info(
                "Executing conversion: %s → %s", inbound_connector, outbound_format
            )

            if inbound_connector == "yaml":
                return self._convert_yaml_source(merged_kwargs, outbound_format)
            return self._convert_powerbi_source(merged_kwargs, outbound_format)

        except Exception as e:
            logger.error("Measure Conversion Pipeline error: %s", e, exc_info=True)
            return f"Error: {str(e)}"

    def _merge_arguments(
        self,
        kwargs: Mapping[str, object],
        execution_inputs: Mapping[str, object],
        instance_id: str,
    ) -> ToolArgs:
        """This call's effective arguments, placeholders filled in.

        One precedence rule (``merge_tool_args``): argument > configuration >
        schema default. Credentials, the auth method, the source model and the
        configured connector/format stay as configured. ``None`` and the
        placeholder strings agents make up (``is_placeholder``) are dropped first.
        """
        logger.info(
            "[TOOL CALL] Instance %s - Execution inputs: %s",
            instance_id,
            list(execution_inputs.keys()),
        )
        logger.info(
            "[TOOL CALL] Instance %s - _default_config inbound_connector: %s, "
            "powerbi_semantic_model_id: %s, outbound_format: %s",
            instance_id,
            self._default_config.get("inbound_connector", "NOT SET"),
            self._default_config.get("powerbi_semantic_model_id", "NOT SET"),
            self._default_config.get("outbound_format", "NOT SET"),
        )

        filtered_kwargs = {
            k: v for k, v in kwargs.items() if v is not None and not is_placeholder(v)
        }
        logger.info(
            "[TOOL CALL] Instance %s - Filtered kwargs (removed None/placeholders): %s",
            instance_id,
            list(filtered_kwargs.keys()),
        )
        _log_source_arguments("AGENT", kwargs)

        merged_kwargs = merge_tool_args(
            filtered_kwargs,
            self._default_config,
            schema=self.args_schema,
            locked=_LOCKED_KEYS,
        )
        _log_source_arguments("MERGED", merged_kwargs)

        # DYNAMIC PARAMETER RESOLUTION: Resolve placeholders from execution inputs
        if not execution_inputs:
            logger.info(
                "[PARAM RESOLUTION] No execution_inputs provided, using static configuration"
            )
            return merged_kwargs
        logger.info("[PARAM RESOLUTION] Resolving parameters with execution_inputs")
        return {
            key: self._resolve_parameter(value, execution_inputs)
            for key, value in merged_kwargs.items()
        }

    def _convert_powerbi_source(
        self, merged_kwargs: ToolArgs, outbound_format: str
    ) -> str:
        """Extract the measures of a Power BI semantic model and convert them."""
        semantic_model_id = merged_kwargs.get("powerbi_semantic_model_id")
        group_id = merged_kwargs.get("powerbi_group_id")
        if not semantic_model_id or not group_id:
            return "Error: Power BI requires powerbi_semantic_model_id and powerbi_group_id"

        auth_config = powerbi_auth_config(merged_kwargs)
        _log_powerbi_auth(auth_config, semantic_model_id, group_id)

        # Validate authentication using shared utility
        from src.services.tools.powerbi_auth_utils import validate_auth_config

        is_valid, error_msg = validate_auth_config(auth_config)
        if not is_valid:
            return f"Error: {error_msg}"

        inbound_params = powerbi_inbound_params(
            semantic_model_id, group_id, merged_kwargs, auth_config
        )
        result = self._pipeline.execute(
            inbound_type=ConnectorType.POWERBI,
            inbound_params=inbound_params,
            outbound_format=OUTBOUND_FORMATS[outbound_format],
            outbound_params=outbound_params(outbound_format, merged_kwargs),
            extract_params=powerbi_extract_params(merged_kwargs),
            definition_name=merged_kwargs.get("definition_name")
            or f"powerbi_{semantic_model_id}",
        )
        if not result["success"]:
            return f"Error: Conversion failed - {', '.join(result['errors'])}"

        summary = ConversionSummary(
            inbound_connector="powerbi",
            outbound_format=outbound_format,
            measure_count=result["measure_count"],
            source_id=str(semantic_model_id),
            gaps=result.get("gaps") or [],
        )
        return self._format_output(result["output"], summary)

    def _convert_yaml_source(
        self, merged_kwargs: ToolArgs, outbound_format: str
    ) -> str:
        """Convert the measures of a YAML definition given as content.

        YAML does not use the connector pattern, so it bypasses the pipeline.
        There is no file-path input: a path chosen by the agent would let it
        read any file on the server.
        """
        yaml_content = merged_kwargs.get("yaml_content")
        if not yaml_content:
            return "Error: YAML requires yaml_content"
        return self._handle_yaml_conversion(
            yaml_content=yaml_content,
            outbound_format=outbound_format,
            definition_name=merged_kwargs.get("definition_name"),
            kwargs=merged_kwargs,
        )

    def _handle_yaml_conversion(
        self,
        yaml_content: str,
        outbound_format: str,
        definition_name: Optional[str],
        kwargs: ToolArgs,
    ) -> str:
        """Handle YAML to outbound format conversion."""
        logger.debug(
            "[YAML DEBUG] _handle_yaml_conversion called: outbound_format=%s",
            outbound_format,
        )
        logger.debug("[YAML DEBUG] yaml_content length=%s", len(yaml_content))
        try:
            definition = _parse_yaml_definition(yaml_content)
            measure_count = len(definition.kpis)
            logger.debug(
                "[YAML DEBUG] Parsed %s KPIs from YAML, converting to format: %s",
                measure_count,
                outbound_format,
            )
            if outbound_format == "dax":
                output: object = _yaml_to_dax(definition)
            elif outbound_format == "sql":
                output = _yaml_to_sql(
                    definition, kwargs.get("sql_dialect", "databricks")
                )
            else:
                output = _yaml_to_uc_metrics(definition, definition_name, kwargs)

            summary = ConversionSummary(
                inbound_connector="yaml",
                outbound_format=outbound_format,
                measure_count=measure_count,
                source_id="yaml_file",
            )
            return self._format_output(output, summary)

        except Exception as e:
            logger.error("YAML conversion error: %s", e, exc_info=True)
            return f"Error: YAML conversion failed - {str(e)}"

    def _format_output(self, output: Any, summary: ConversionSummary) -> str:
        """The header, then the measures in the target format."""
        header = conversion_header(summary)
        outbound_format = summary.outbound_format
        if outbound_format == "dax":
            return header + format_dax_measures(output)
        if outbound_format == "sql":
            return _format_sql_output(header, output)
        if outbound_format in ["uc_metrics", "yaml"]:
            return header + f"```yaml\n{output}\n```"
        return str(output)


def _log_source_arguments(stage: str, values: Mapping[str, object]) -> None:
    """Log the Power BI source a call targets and which credentials it carries
    (by name, never by value)."""
    logger.info(
        "[MeasureConversionPipelineTool] DEBUG %s - powerbi_semantic_model_id: %s, "
        "powerbi_group_id: %s, powerbi_auth_method: %s, credentials set: %s",
        stage,
        values.get("powerbi_semantic_model_id"),
        values.get("powerbi_group_id"),
        values.get("powerbi_auth_method"),
        set_credentials(values),
    )


def _log_powerbi_auth(
    auth_config: Mapping[str, object], semantic_model_id: object, group_id: object
) -> None:
    """Log the credentials a Power BI extraction will use (by name) and how the
    connector will pick between them."""
    access_token = auth_config.get("access_token")
    logger.info(
        "[TOOL DEBUG] PowerBI credentials being used: %s; access_token length: %s; "
        "semantic_model_id: '%s'; group_id: '%s'",
        sorted(k for k, v in auth_config.items() if v and k != "auth_method"),
        len(access_token) if isinstance(access_token, str) else 0,
        semantic_model_id,
        group_id,
    )
    explicit_auth_method = auth_config.get("auth_method")
    if explicit_auth_method:
        logger.info(
            "[TOOL DEBUG] ✓ EXPLICIT AUTH METHOD (from UI): %s", explicit_auth_method
        )
        logger.info(
            "[TOOL DEBUG] Authentication will be DETERMINISTIC - only %s will be attempted",
            explicit_auth_method,
        )
        return
    detected_method = describe_auth_method(auth_config)
    logger.info("[TOOL DEBUG] ⚠️  AUTO-DETECTED AUTH METHOD: %s", detected_method)
    logger.info(
        "[TOOL DEBUG] Authentication is PROBABILISTIC - will try available credentials"
    )


def _parse_yaml_definition(yaml_content: str) -> "KPIDefinition":
    """The KPI definition in YAML content, parsed in memory."""
    from src.services.converters.common.transformers.yaml import YAMLKPIParser

    return YAMLKPIParser().parse_content(yaml_content)


def _yaml_to_dax(definition: "KPIDefinition") -> List[Dict[str, object]]:
    """Each KPI as a DAX measure: name, formula and description."""
    from src.services.converters.formats.powerbi import DAXGenerator

    generator = DAXGenerator()
    measures: List[Dict[str, object]] = []
    for kpi in definition.kpis:
        dax_measure = generator.generate_dax_measure(definition, kpi)
        measures.append(
            {
                "name": dax_measure.name,
                "expression": dax_measure.dax_formula,
                "description": dax_measure.description,
            }
        )
    return measures


def _yaml_to_sql(definition: "KPIDefinition", dialect: str) -> List["SQLQuery"]:
    """One SQL query per KPI in ``dialect``; none if generation fails."""
    from src.services.converters.formats.sql import (
        SQLDialect,
        SQLGenerator,
        SQLTranslationOptions,
    )

    sql_dialect = SQLDialect[dialect.upper()]
    sql_generator = SQLGenerator(dialect=sql_dialect)
    logger.info(
        "Starting SQL generation for %s KPIs with dialect %s",
        len(definition.kpis),
        dialect,
    )
    try:
        # separate_measures=True generates one query per measure
        options = SQLTranslationOptions(
            target_dialect=sql_dialect, separate_measures=True
        )
        result = sql_generator.generate_sql_from_kbi_definition(definition, options)
        return _generated_sql_queries(result, definition)
    except Exception as e:
        logger.error("Exception during SQL generation: %s", e, exc_info=True)
        return []


def _generated_sql_queries(
    result: "SQLTranslationResult", definition: "KPIDefinition"
) -> List["SQLQuery"]:
    """The queries of a SQL translation, logging when there are none."""
    logger.info(
        "SQL generation completed: measures_count=%s, queries_count=%s",
        result.measures_count,
        result.queries_count,
    )
    output = result.sql_queries if result.sql_queries else []
    if output:
        logger.debug(
            "[SQL DEBUG] %s queries, first query type=%s, has to_sql=%s",
            len(output),
            type(output[0]),
            hasattr(output[0], "to_sql"),
        )
    else:
        logger.warning("SQL generator returned no queries! Result: %s", result)
        logger.warning(
            "Definition had %s KPIs: %s",
            len(definition.kpis),
            [kpi.technical_name for kpi in definition.kpis],
        )
    logger.info(
        "SQL conversion: result type=%s, sql_queries type=%s, count=%s",
        type(result),
        type(result.sql_queries),
        len(output),
    )
    return output


def _yaml_to_uc_metrics(
    definition: "KPIDefinition",
    definition_name: Optional[str],
    kwargs: Mapping[str, object],
) -> str:
    """The KPIs as one UC metric view, in YAML."""
    from src.services.converters.formats.uc_metrics import UCMetricsGenerator

    uc_generator = UCMetricsGenerator()
    metadata = {
        "name": definition_name or "yaml_measures",
        "catalog": kwargs.get("uc_catalog", "main"),
        "schema": kwargs.get("uc_schema", "default"),
    }
    uc_metrics = uc_generator.generate_consolidated_uc_metrics(
        definition.kpis, metadata
    )
    return uc_generator.format_consolidated_uc_metrics_yaml(uc_metrics)


def _format_sql_output(header: str, output: Any) -> str:
    """Each SQL measure as a heading, its query and its description.

    The pipeline may hand over a single string, transpiled dictionaries or the
    generator's query objects.
    """
    logger.info(
        "Formatting SQL output: output type=%s, is list=%s, length=%s",
        type(output),
        isinstance(output, list),
        len(output) if hasattr(output, "__len__") else "N/A",
    )
    if not output:
        logger.warning("SQL output is empty!")
        return header + "\n*No SQL queries generated*\n"

    queries = [output] if isinstance(output, str) else output
    formatted = header
    for i, sql_query in enumerate(queries):
        logger.info(
            "Processing SQL query %s: type=%s, has original_kbi=%s",
            i + 1,
            type(sql_query),
            hasattr(sql_query, "original_kbi"),
        )
        measure_name, sql_text = _sql_measure(sql_query, i)
        formatted += f"## {measure_name}\n\n"
        formatted += f"```sql\n{sql_text}\n```\n\n"
        logger.info(
            "Successfully formatted SQL query %s, length=%s", i + 1, len(sql_text)
        )
        # Add description if available (only for SQLQuery objects)
        description = getattr(sql_query, "description", None)
        if description:
            formatted += f"*{description}*\n\n"

    logger.info("Final formatted SQL output length: %s", len(formatted))
    return formatted


def _sql_measure(sql_query: object, index: int) -> Tuple[object, str]:
    """A SQL measure's heading and query text, whatever its shape."""
    if isinstance(sql_query, str):
        # SQL query is already a string (from pipeline)
        return f"SQL Measure {index + 1}", sql_query
    if isinstance(sql_query, dict) or (
        hasattr(sql_query, "get") and not hasattr(sql_query, "to_sql")
    ):
        # Transpiled SQL from the Power BI → SQL path (a dict, or dict-like:
        # has 'get' but not 'to_sql')
        measure_name = sql_query.get("name", f"SQL Measure {index + 1}")
        sql_text = sql_query.get("sql") or ""
        if not sql_text or not sql_query.get("is_transpilable", True):
            sql_text = untranslated_sql(sql_query.get("gap_reason"))
        return measure_name, sql_text
    if hasattr(sql_query, "to_sql"):
        # SQLQuery object with metadata (from direct generator)
        measure_name = _generated_query_name(sql_query)
        try:
            sql_text = sql_query.to_sql()
        except Exception as e:
            logger.error("Error calling to_sql() on query %s: %s", index + 1, e)
            sql_text = f"Error formatting SQL: {e}"
        return measure_name, sql_text
    logger.warning(
        "Unknown SQL query type %s for query %s, converting to string",
        type(sql_query),
        index + 1,
    )
    return f"SQL Measure {index + 1}", str(sql_query)


def _generated_query_name(sql_query: object) -> object:
    """A generated query's measure name, from the KBI it was generated from."""
    original_kbi = getattr(sql_query, "original_kbi", None)
    if not original_kbi:
        return "SQL Measure"
    return original_kbi.technical_name or original_kbi.description or "SQL Measure"
