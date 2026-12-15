"""The arguments an agent may pass to the Metric View Deployer.

Every option that also has a configured value (the tool's settings in the UI
or in ``kasal.yml``) defaults to ``None`` here, never to its effective value.
``BaseTool.run`` validates the agent's arguments against this schema and passes
the result on WITH the schema's defaults filled in, and the tool reads an
argument before its configuration. A default of ``False`` on ``dry_run``
therefore reached the tool as "the agent said: not a dry run" and overrode a
configured ``dry_run: true``, so a tool set to validate only deployed for real.
The effective defaults live where the options are read.
"""

from typing import Optional

from pydantic import BaseModel, Field

#: check mode: a measure slower than this many seconds is flagged SLOW.
DEFAULT_SLOW_S = 30.0


class MetricViewDeployerSchema(BaseModel):
    """Input schema for MetricViewDeployerTool."""

    ucmv_output: Optional[str] = Field(
        None,
        description="Full JSON output from UC Metric View Generator (auto-injected by flow)",
    )
    yaml_specs_json: Optional[str] = Field(
        None,
        description="JSON dict of table_key → YAML string (from UC Metric View Generator)",
    )
    source_layer_ddl_json: Optional[str] = Field(
        None,
        description="JSON dict of table → {ddl} from the generator's source_layer_ddl: the "
        "source-layer views are created before the metric views. Not needed in a flow "
        "(the generator's answer is read) or when the metric views do not read the layer.",
    )
    catalog: Optional[str] = Field(None, description="Target UC catalog")
    schema_name: Optional[str] = Field(None, description="Target UC schema")
    # The options below default to None, not to their value: `run()` passes the
    # schema's defaults as arguments, and an argument beats the configured value.
    dry_run: Optional[bool] = Field(
        None,
        description="If True, validate only without deploying. A tool configured "
        "with dry_run=true stays a dry run whatever is passed here.",
    )
    databricks_host: Optional[str] = Field(
        None, description="Override workspace URL (optional)"
    )
    warehouse_id: Optional[str] = Field(None, description="Databricks SQL warehouse ID")
    catalog_remap: Optional[str] = Field(
        None,
        description='JSON dict of source catalog replacements, e.g. {"acme_prod": "main"}',
    )
    mode: Optional[str] = Field(
        None,
        description="deploy (default) | verify: deployed definition vs YAML | "
        "check: every measure executes. verify and check are read-only.",
    )
    preserve_grants: Optional[bool] = Field(
        None,
        description="Re-apply direct grants after a redeploy (CREATE OR REPLACE "
        "drops them). Default: true.",
    )
    group_by: Optional[str] = Field(
        None, description="check mode: also run each measure grouped by this dimension"
    )
    timing: Optional[bool] = Field(
        None, description="check mode: report per-measure seconds and a SLOW flag"
    )
    slow_threshold_s: Optional[float] = Field(
        None,
        description=f"check mode: seconds above which a measure is SLOW "
        f"(default {DEFAULT_SLOW_S:g})",
    )
