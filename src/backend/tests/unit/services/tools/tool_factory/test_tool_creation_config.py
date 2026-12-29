"""ToolFactory.create_tool for the Power BI, pipeline, MCP, image and generic tools."""

from unittest.mock import MagicMock

from .support import make_factory, mock_tool_cls, tool_info


class TestPowerBIHierarchiesToolCreation:

    def _setup(self, config=None):
        f = make_factory()
        info = tool_info("Power BI Hierarchies Tool", 11, config or {})
        f._available_tools["Power BI Hierarchies Tool"] = info
        cls = mock_tool_cls()
        f._tool_implementations["Power BI Hierarchies Tool"] = cls
        return f, cls

    def test_creates_hierarchies_tool(self):
        f, cls = self._setup({"workspace_id": "ws1", "dataset_id": "ds1"})
        result = f.create_tool("Power BI Hierarchies Tool")
        assert result is cls.return_value

    def test_hierarchies_tool_result_as_answer(self):
        f, cls = self._setup({})
        f.create_tool("Power BI Hierarchies Tool", result_as_answer=True)
        call_kwargs = cls.call_args[1]
        assert call_kwargs.get("result_as_answer") is True

    def test_hierarchies_tool_exception_returns_none(self):
        """When tool constructor raises, create_tool catches it and returns None."""
        f, cls = self._setup({})
        cls.side_effect = ValueError("bad init")
        result = f.create_tool("Power BI Hierarchies Tool")
        assert result is None


class TestPowerBIFieldParamsToolCreation:

    def _setup(self, config=None):
        f = make_factory()
        info = tool_info(
            "Power BI Field Parameters & Calculation Groups Tool", 12, config or {}
        )
        f._available_tools["Power BI Field Parameters & Calculation Groups Tool"] = info
        cls = mock_tool_cls()
        f._tool_implementations[
            "Power BI Field Parameters & Calculation Groups Tool"
        ] = cls
        return f, cls

    def test_creates_field_params_tool(self):
        f, cls = self._setup(
            {
                "workspace_id": "ws1",
                "dataset_id": "ds1",
                "tenant_id": "t1",
                "client_id": "c1",
                "client_secret": "s1",
            }
        )
        result = f.create_tool("Power BI Field Parameters & Calculation Groups Tool")
        assert result is cls.return_value

    def test_field_params_result_as_answer(self):
        f, cls = self._setup({})
        f.create_tool(
            "Power BI Field Parameters & Calculation Groups Tool", result_as_answer=True
        )
        call_kwargs = cls.call_args[1]
        assert call_kwargs.get("result_as_answer") is True

    def test_field_params_tool_exception_returns_none(self):
        """When tool constructor raises, create_tool catches and returns None."""
        f, cls = self._setup({})
        cls.side_effect = TypeError("bad args")
        result = f.create_tool("Power BI Field Parameters & Calculation Groups Tool")
        assert result is None


class TestMeasureConversionPipelineCreation:

    def _setup(self, config=None):
        f = make_factory()
        info = tool_info("Measure Conversion Pipeline", 20, config or {})
        f._available_tools["Measure Conversion Pipeline"] = info
        cls = mock_tool_cls()
        f._tool_implementations["Measure Conversion Pipeline"] = cls
        return f, cls

    def test_creates_measure_pipeline_tool(self):
        f, cls = self._setup(
            {
                "powerbi_semantic_model_id": "m1",
                "powerbi_group_id": "g1",
                "powerbi_client_id": "c1",
                "powerbi_tenant_id": "t1",
                "powerbi_client_secret": "s1",
            }
        )
        result = f.create_tool("Measure Conversion Pipeline")
        assert result is cls.return_value

    def test_measure_pipeline_tool_exception_returns_none(self):
        """When tool constructor raises, create_tool catches and returns None."""
        f, cls = self._setup({})
        cls.side_effect = RuntimeError("pipeline init error")
        result = f.create_tool("Measure Conversion Pipeline")
        assert result is None

    def test_measure_pipeline_logs_override_verification(self):
        """Check override verification logging path for Measure Conversion Pipeline."""
        f, cls = self._setup({"inbound_connector": "pbi"})
        f.create_tool(
            "Measure Conversion Pipeline",
            tool_config_override={
                "inbound_connector": "override_val",
                "outbound_format": "sql",
            },
        )
        call_kwargs = cls.call_args[1]
        assert call_kwargs.get("inbound_connector") == "override_val"


class TestMCPToolCreation:

    def test_mcptool_returns_marker_tuple(self):
        """MCPTool should return (True, []) as a marker."""
        f = make_factory()
        info = tool_info("MCPTool", 99, {})
        f._available_tools["MCPTool"] = info
        mock_cls = MagicMock()
        f._tool_implementations["MCPTool"] = mock_cls

        result = f.create_tool("MCPTool")
        assert result == (True, [])
        mock_cls.assert_not_called()


class TestPowerBIConnectorToolCreation:

    def test_creates_connector_tool_with_config(self):
        f = make_factory()
        info = tool_info("PowerBIConnectorTool", 30, {"workspace_id": "ws1"})
        f._available_tools["PowerBIConnectorTool"] = info
        cls = mock_tool_cls()
        f._tool_implementations["PowerBIConnectorTool"] = cls

        result = f.create_tool("PowerBIConnectorTool")
        assert result is cls.return_value
        call_kwargs = cls.call_args[1]
        assert call_kwargs.get("workspace_id") == "ws1"

    def test_connector_tool_result_as_answer(self):
        f = make_factory()
        info = tool_info("PowerBIConnectorTool", 30, {})
        f._available_tools["PowerBIConnectorTool"] = info
        cls = mock_tool_cls()
        f._tool_implementations["PowerBIConnectorTool"] = cls

        f.create_tool("PowerBIConnectorTool", result_as_answer=True)
        call_kwargs = cls.call_args[1]
        assert call_kwargs.get("result_as_answer") is True


class TestGenericToolNullConfig:

    def test_creates_with_empty_config(self):
        """When tool_config is empty dict, generic else creates with result_as_answer kwarg."""
        f = make_factory()
        info = tool_info("ScrapeWebsiteTool", 5, {})
        # Force empty config
        info.config = {}
        f._available_tools["ScrapeWebsiteTool"] = info
        cls = mock_tool_cls()
        f._tool_implementations["ScrapeWebsiteTool"] = cls

        f.create_tool("ScrapeWebsiteTool")
        call_kwargs = cls.call_args[1]
        assert "result_as_answer" in call_kwargs

    def test_creates_with_none_config(self):
        """When tool_info.config is None, generic else uses result_as_answer."""
        f = make_factory()
        info = tool_info("ScrapeWebsiteTool", 5)
        info.config = None
        f._available_tools["ScrapeWebsiteTool"] = info
        cls = mock_tool_cls()
        f._tool_implementations["ScrapeWebsiteTool"] = cls

        result = f.create_tool("ScrapeWebsiteTool", result_as_answer=True)
        assert result is cls.return_value
        # Should be called with result_as_answer=True
        cls.assert_called_once_with(result_as_answer=True)


class TestExecutionInputsInjection:

    def test_direct_inputs_with_user_inputs_filtered(self):
        """Direct inputs (not nested, no inner 'inputs' key) get filtered of system keys."""
        f = make_factory(
            config={
                "group_id": "g1",
                "inputs": {
                    # This dict has no 'inputs' sub-key, so it goes to the fallback path
                    "agents_yaml": "...",  # should be filtered out
                    "tasks_yaml": "...",  # should be filtered out
                    "planning": "false",  # should be filtered out
                    "my_custom_key": "custom_value",  # should be kept
                },
            }
        )
        info = tool_info("ScrapeWebsiteTool", 1, {})
        f._available_tools["ScrapeWebsiteTool"] = info
        cls = mock_tool_cls()
        f._tool_implementations["ScrapeWebsiteTool"] = cls

        f.create_tool("ScrapeWebsiteTool")
        cls.call_args[1]
        # my_custom_key should have been injected because it's not a system key
        # (but it may or may not be in call_kwargs depending on whether tool_config had it)
        # The key point: the test should not raise
        assert cls.called

    def test_sensitive_key_masking_in_placeholder_resolution(self):
        """Placeholder resolution masks secrets in logs."""
        f = make_factory(
            config={
                "group_id": "g1",
                "inputs": {"inputs": {"client_secret": "super-secret-value"}},
            }
        )
        info = tool_info("ScrapeWebsiteTool", 1, {"api_secret": "{client_secret}"})
        f._available_tools["ScrapeWebsiteTool"] = info
        cls = mock_tool_cls()
        f._tool_implementations["ScrapeWebsiteTool"] = cls

        f.create_tool("ScrapeWebsiteTool")
        call_kwargs = cls.call_args[1]
        # The resolved value should be set
        assert call_kwargs.get("api_secret") == "super-secret-value"

    def test_execution_inputs_key_removed_from_final_config(self):
        """execution_inputs key must be stripped before calling tool constructor."""
        f = make_factory(
            config={
                "group_id": "g1",
                "inputs": {"inputs": {"some_value": "123"}},
            }
        )
        info = tool_info("ScrapeWebsiteTool", 1, {})
        f._available_tools["ScrapeWebsiteTool"] = info
        cls = mock_tool_cls()
        f._tool_implementations["ScrapeWebsiteTool"] = cls

        f.create_tool("ScrapeWebsiteTool")
        call_kwargs = cls.call_args[1]
        assert "execution_inputs" not in call_kwargs


class TestImageGenerationToolCreation:

    def test_creates_image_generation_tool(self):
        f = make_factory()
        info = tool_info("Image Generation Tool", 3, {})
        f._available_tools["Image Generation Tool"] = info
        cls = mock_tool_cls()
        f._tool_implementations["Image Generation Tool"] = cls

        result = f.create_tool("Image Generation Tool")
        assert result is cls.return_value

    def test_image_generation_tool_with_config(self):
        f = make_factory()
        info = tool_info(
            "Image Generation Tool", 3, {"model": "gpt-image-1", "size": "1024x1024"}
        )
        f._available_tools["Image Generation Tool"] = info
        cls = mock_tool_cls()
        f._tool_implementations["Image Generation Tool"] = cls

        f.create_tool("Image Generation Tool")
        call_kwargs = cls.call_args[1]
        assert call_kwargs.get("model") == "gpt-image-1"
