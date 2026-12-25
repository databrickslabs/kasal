"""A measure conversion call's arguments, turned into pipeline parameters."""

from src.services.converters.pipeline import OutboundFormat
from src.services.tools.measure_conversion_utils import (
    OUTBOUND_FORMATS,
    describe_auth_method,
    is_placeholder,
    outbound_params,
    powerbi_auth_config,
    powerbi_extract_params,
    powerbi_inbound_params,
    redact_credentials,
    resolve_placeholders,
    selection_error,
    set_credentials,
)


def test_placeholders_agents_make_up_are_recognised():
    assert is_placeholder("YOUR_TENANT_ID")
    assert is_placeholder("<your-model>")
    assert is_placeholder("xxx-123")
    assert not is_placeholder("sales_model")
    assert not is_placeholder(42)


def test_execution_inputs_fill_placeholders_and_leave_unknown_ones():
    inputs = {"catalog": "main", "schema": "sales"}
    assert resolve_placeholders("{catalog}.{schema}", inputs) == "main.sales"
    assert resolve_placeholders("{missing}_x", inputs) == "{missing}_x"
    assert resolve_placeholders(True, inputs) is True


def test_a_resolved_value_is_never_logged(caplog):
    """An execution input can be a credential; only its name is logged."""
    with caplog.at_level(
        "DEBUG", logger="src.services.tools.measure_conversion_utils.arguments"
    ):
        resolved = resolve_placeholders("{client_secret}", {"client_secret": "s3cr3t"})

    assert resolved == "s3cr3t"
    assert "{client_secret}" in caplog.text
    assert "s3cr3t" not in caplog.text


def test_unsupported_connectors_and_formats_are_named():
    assert selection_error("powerbi", "sql") is None
    assert selection_error("yaml", "uc_metrics") is None
    assert selection_error("tableau", "sql") == (
        "Error: Unsupported inbound_connector 'tableau'. Must be: powerbi, yaml"
    )
    assert selection_error("powerbi", "yaml") == (
        "Error: Unsupported outbound_format 'yaml'. Must be: dax, sql, uc_metrics"
    )
    assert OUTBOUND_FORMATS["uc_metrics"] is OutboundFormat.UC_METRICS


def test_an_access_token_is_passed_alone():
    merged = {"powerbi_access_token": "tok", "powerbi_client_secret": "s"}
    params = powerbi_inbound_params("m", "g", merged, powerbi_auth_config(merged))
    assert params == {
        "semantic_model_id": "m",
        "group_id": "g",
        "info_table_name": "Info Measures",
        "access_token": "tok",
    }


def test_without_a_token_every_credential_that_is_set_is_passed():
    merged = {
        "powerbi_tenant_id": "t",
        "powerbi_client_id": "c",
        "powerbi_client_secret": "s",
        "powerbi_username": "",
        "powerbi_auth_method": "service_principal",
        "powerbi_info_table_name": "Custom",
    }
    params = powerbi_inbound_params("m", "g", merged, powerbi_auth_config(merged))
    assert params == {
        "semantic_model_id": "m",
        "group_id": "g",
        "info_table_name": "Custom",
        "tenant_id": "t",
        "client_id": "c",
        "client_secret": "s",
        "auth_method": "service_principal",
    }


def test_extract_and_outbound_parameters_fall_back_to_their_defaults():
    assert powerbi_extract_params({}) == {"include_hidden": False}
    assert powerbi_extract_params({"powerbi_filter_pattern": "Rev.*"}) == {
        "include_hidden": False,
        "filter_pattern": "Rev.*",
    }
    assert outbound_params("sql", {"sql_dialect": "snowflake"}) == {
        "dialect": "snowflake",
        "include_comments": True,
        "process_structures": True,
    }
    assert outbound_params("uc_metrics", {}) == {
        "catalog": "main",
        "schema": "default",
        "process_structures": True,
    }
    assert outbound_params("dax", {}) == {"process_structures": True}
    assert outbound_params("yaml", {}) == {}


def test_the_auto_detected_method_follows_the_credentials_present():
    assert describe_auth_method({"access_token": "t", "password": "p"}).startswith(
        "user_oauth"
    )
    assert describe_auth_method({"username": "u", "password": "p"}).startswith(
        "service_account"
    )
    assert describe_auth_method({"client_secret": "s"}).startswith("service_principal")
    assert describe_auth_method({"username": "u"}) == "unknown"


def test_credentials_are_reported_by_name_and_redacted_by_value():
    config = {
        "powerbi_username": "someone@example.com",
        "powerbi_tenant_id": "",
        "powerbi_semantic_model_id": "model",
    }
    assert set_credentials(config) == ["powerbi_username"]
    redacted = redact_credentials(config)
    assert "someone@example.com" not in str(redacted)
    assert redacted["powerbi_tenant_id"] == ""
    assert redacted["powerbi_semantic_model_id"] == "model"
