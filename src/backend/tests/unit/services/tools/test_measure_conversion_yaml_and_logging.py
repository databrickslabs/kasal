"""Bugs fixed in the measure conversion tool: the YAML file read, stdout
noise, and Power BI credentials in the logs."""

import logging
from unittest.mock import Mock, patch

from src.services.tools.measure_conversion_pipeline_tool import (
    MeasureConversionPipelineTool,
)

_PARSER = "src.services.converters.common.transformers.yaml.YAMLKPIParser"


def _yaml_tool(outbound_format):
    return MeasureConversionPipelineTool(
        inbound_connector="yaml", outbound_format=outbound_format
    )


def test_yaml_content_is_parsed_in_memory():
    """YAML content used to go through a temporary file on disk, which a parse
    error left behind. It is now parsed in memory; no file is involved."""
    with patch(_PARSER) as parser_class:
        parser_class.return_value.parse_content.side_effect = ValueError("bad yaml")
        result = _yaml_tool("dax")._run(yaml_content="kpis: [")

    assert result == "Error: YAML conversion failed - bad yaml"
    parser_class.return_value.parse_content.assert_called_once_with("kpis: [")
    parser_class.return_value.parse_file.assert_not_called()


def test_a_file_path_from_the_agent_is_never_read(tmp_path):
    """The tool used to take a ``yaml_file_path`` and open it on the server, so
    the agent (or anyone who could steer it) could read any file the app can.
    The input is gone: a path passed anyway is not opened."""
    secret = tmp_path / "secret.yaml"
    secret.write_text("kpis: []\n", encoding="utf-8")

    with patch(_PARSER) as parser_class:
        result = _yaml_tool("dax")._run(yaml_file_path=str(secret))

    assert result == "Error: YAML requires yaml_content"
    parser_class.return_value.parse_file.assert_not_called()
    parser_class.return_value.parse_content.assert_not_called()


def test_yaml_to_sql_writes_nothing_to_stdout(capsys):
    """The YAML/SQL path used to print debug lines (and a traceback) to stdout."""
    definition = Mock()
    definition.kpis = [Mock()]
    with (
        patch(_PARSER) as parser_class,
        patch("src.services.converters.formats.sql.SQLGenerator") as generator_class,
        patch("src.services.converters.formats.sql.SQLTranslationOptions"),
    ):
        parser_class.return_value.parse_file.return_value = definition
        generator_class.return_value.generate_sql_from_kbi_definition.side_effect = (
            RuntimeError("generator broke")
        )
        result = _yaml_tool("sql")._run(yaml_content="kpis: []")

    assert "No SQL queries generated" in result
    assert capsys.readouterr().out == ""


def test_power_bi_credentials_are_logged_by_name_never_by_value(caplog):
    """The tool logged the configured tenant, client and user names (and the
    tenant/client again before validating) at INFO."""
    secrets = {
        "powerbi_tenant_id": "tenant-0f3c",
        "powerbi_client_id": "client-7a9d",
        "powerbi_client_secret": "secret-5e1b",
        "powerbi_username": "someone@example.com",
        "powerbi_password": "password-2c8f",
    }
    caplog.set_level(logging.DEBUG)
    tool = MeasureConversionPipelineTool(
        inbound_connector="powerbi",
        outbound_format="dax",
        powerbi_semantic_model_id="model-1",
        powerbi_group_id="workspace-1",
        **secrets,
    )
    with patch.object(tool._pipeline, "execute") as execute:
        execute.return_value = {"success": False, "errors": ["stop"]}
        tool._run(powerbi_username="other@example.com")

    for value in [*secrets.values(), "other@example.com"]:
        assert value not in caplog.text
    assert "powerbi_username" in caplog.text
    assert "model-1" in caplog.text
    assert execute.call_args.kwargs["inbound_params"]["username"] == (
        "someone@example.com"
    )
