"""The Power BI tools take their merged config; secrets never reach the log."""

import logging
from unittest.mock import MagicMock

import pytest

from src.services.tools.tool_factory_utils.powerbi_builders import (
    CONNECTOR,
    FIELD_PARAMETERS,
    HIERARCHIES,
    MEASURE_CONVERSION,
    build_powerbi_tool,
    log_override_check,
)


@pytest.mark.parametrize(
    "tool_name", [MEASURE_CONVERSION, HIERARCHIES, FIELD_PARAMETERS, CONNECTOR]
)
def test_the_tool_gets_its_config_and_result_as_answer(tool_name):
    tool_class = MagicMock(return_value="tool")
    config = {"workspace_id": "w" * 40, "client_secret": "s3cr3t"}
    assert build_powerbi_tool(tool_name, tool_class, config, True) == "tool"
    tool_class.assert_called_once_with(
        workspace_id="w" * 40, client_secret="s3cr3t", result_as_answer=True
    )


def test_the_log_names_ids_cut_short_and_never_the_secret(caplog):
    config = {
        "workspace_id": "w" * 40,
        "dataset_id": "d",
        "tenant_id": "t",
        "client_id": "c",
        "client_secret": "s3cr3t",
    }
    with caplog.at_level(logging.INFO):
        build_powerbi_tool(HIERARCHIES, MagicMock(), config, False)
    assert "w" * 30 + "..." in caplog.text
    assert "w" * 31 not in caplog.text
    assert "Service Principal credentials present: True" in caplog.text
    assert "s3cr3t" not in caplog.text


def test_a_build_error_is_raised_to_the_factory():
    tool_class = MagicMock(side_effect=ValueError("bad config"))
    with pytest.raises(ValueError):
        build_powerbi_tool(MEASURE_CONVERSION, tool_class, {}, False)


def test_the_override_check_masks_the_secret(caplog):
    with caplog.at_level(logging.INFO):
        log_override_check(
            FIELD_PARAMETERS,
            {"client_secret": "base-secret"},
            {"client_secret": "override-secret"},
            {"client_secret": "merged-secret"},
        )
    assert "client_secret: base='***' → override='***' → merged='***'" in caplog.text
    for secret in ("base-secret", "override-secret", "merged-secret"):
        assert secret not in caplog.text


def test_the_override_check_for_measure_conversion_needs_an_override(caplog):
    with caplog.at_level(logging.INFO):
        log_override_check(MEASURE_CONVERSION, {}, None, {})
        log_override_check("SerperDevTool", {}, {"x": 1}, {})
    assert caplog.text == ""
    with caplog.at_level(logging.INFO):
        log_override_check(MEASURE_CONVERSION, {}, {"outbound_format": "dax"}, {})
    assert "outbound_format: base='NOT IN BASE' → override='dax'" in caplog.text
