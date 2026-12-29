"""The shared base class for the MeasureConversionPipelineTool test classes."""

import pytest

from src.services.tools.measure_conversion_pipeline_tool import (
    MeasureConversionPipelineTool,
)


class PipelineToolCase:
    """Fixtures and helpers shared by the MeasureConversionPipelineTool test classes."""

    @pytest.fixture
    def tool(self):
        """Create MeasureConversionPipelineTool instance for testing"""
        return MeasureConversionPipelineTool()

    @pytest.fixture
    def tool_preconfigured_powerbi_to_sql(self):
        """Create tool pre-configured for Power BI to SQL conversion"""
        return MeasureConversionPipelineTool(
            inbound_connector="powerbi",
            powerbi_semantic_model_id="model123",
            powerbi_group_id="workspace456",
            powerbi_tenant_id="tenant123",
            powerbi_client_id="client456",
            powerbi_client_secret="secret789",
            outbound_format="sql",
            sql_dialect="databricks",
        )

    def _set_default_config(self, tool, **overrides):
        """Helper to set _default_config values on a bare tool for testing _run().

        The source code's merge strategy protects config_fields
        (inbound_connector, outbound_format, powerbi_semantic_model_id,
        powerbi_group_id) by preferring _default_config over runtime kwargs.
        Tests that use the bare `tool` fixture must pre-populate these values.
        """
        for key, value in overrides.items():
            tool._default_config[key] = value
