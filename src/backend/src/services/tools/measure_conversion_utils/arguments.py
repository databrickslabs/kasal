"""One conversion call's arguments, turned into the pipeline's parameters.

Pure: everything here reads the merged arguments (agent argument >
configuration > schema default, see ``merge_tool_args``) and returns plain
dictionaries for ``ConversionPipeline.execute``.
"""

import logging
import re
from typing import Dict, Final, List, Mapping, Optional, Tuple

from src.services.converters.pipeline import OutboundFormat
from src.utils.sensitive_data_utils import REDACTED_PLACEHOLDER

logger = logging.getLogger(__name__)

#: Source connectors the tool converts from.
INBOUND_CONNECTORS: Final = ("powerbi", "yaml")

#: Target formats the tool converts to, and the pipeline's name for each.
OUTBOUND_FORMATS: Final[Dict[str, OutboundFormat]] = {
    "dax": OutboundFormat.DAX,
    "sql": OutboundFormat.SQL,
    "uc_metrics": OutboundFormat.UC_METRICS,
}

#: Fragments of the made-up values agents write when they have no real one.
_PLACEHOLDER_PATTERNS: Final = (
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
)

#: ``{name}`` in a configured value, filled from the run's execution inputs.
_PLACEHOLDER: Final = re.compile(r"\{(\w+)\}")

#: Power BI credential fields: (name the connector uses, tool argument).
_AUTH_FIELDS: Final = (
    ("tenant_id", "powerbi_tenant_id"),
    ("client_id", "powerbi_client_id"),
    ("client_secret", "powerbi_client_secret"),
    ("username", "powerbi_username"),
    ("password", "powerbi_password"),
    ("auth_method", "powerbi_auth_method"),
    ("access_token", "powerbi_access_token"),
)

#: Tool arguments that hold a Power BI credential or account identity: logged
#: as set or not, never by value.
CREDENTIAL_ARGUMENTS: Final = (
    "powerbi_tenant_id",
    "powerbi_client_id",
    "powerbi_client_secret",
    "powerbi_username",
    "powerbi_password",
    "powerbi_access_token",
)

#: Credentials passed on to the connector when there is no access token.
_PASSED_AUTH_FIELDS: Final = (
    "tenant_id",
    "client_id",
    "client_secret",
    "username",
    "password",
    "auth_method",
)

#: Per target format: (pipeline parameter, tool argument, default).
_OUTBOUND_PARAMS: Final[Dict[str, Tuple[Tuple[str, str, object], ...]]] = {
    "sql": (
        ("dialect", "sql_dialect", "databricks"),
        ("include_comments", "sql_include_comments", True),
        ("process_structures", "sql_process_structures", True),
    ),
    "uc_metrics": (
        ("catalog", "uc_catalog", "main"),
        ("schema", "uc_schema", "default"),
        ("process_structures", "uc_process_structures", True),
    ),
    "dax": (("process_structures", "dax_process_structures", True),),
}


def is_placeholder(value: object) -> bool:
    """Whether a value looks like an agent-generated placeholder."""
    if not isinstance(value, str):
        return False
    value_lower = value.lower()
    return any(pattern in value_lower for pattern in _PLACEHOLDER_PATTERNS)


def resolve_placeholders(
    value: object, execution_inputs: Mapping[str, object]
) -> object:
    """A configured value with its ``{name}`` placeholders filled in.

    Supports dynamic parameter injection for external app integration:
    "powerbi" stays "powerbi"; "{dataset_id}" becomes
    ``execution_inputs["dataset_id"]``; "{source}_config" fills only
    ``{source}``. A placeholder with no input is left as written.
    """
    if not isinstance(value, str):
        return value
    placeholders = _PLACEHOLDER.findall(value)
    resolved_value = value
    for placeholder in placeholders:
        if placeholder in execution_inputs:
            replacement = str(execution_inputs[placeholder])
            resolved_value = resolved_value.replace(f"{{{placeholder}}}", replacement)
            # The name only: an execution input can be a credential.
            logger.info("[PARAM RESOLUTION] Resolved {%s}", placeholder)
        else:
            logger.warning(
                "[PARAM RESOLUTION] Placeholder {%s} not found in execution_inputs",
                placeholder,
            )
    return resolved_value


def set_credentials(values: Mapping[str, object]) -> List[str]:
    """The credential arguments that hold a value, by name."""
    return [name for name in CREDENTIAL_ARGUMENTS if values.get(name)]


def redact_credentials(config: Mapping[str, object]) -> Dict[str, object]:
    """The configuration with every credential that is set replaced for logging."""
    return {
        key: REDACTED_PLACEHOLDER if key in CREDENTIAL_ARGUMENTS and value else value
        for key, value in config.items()
    }


def selection_error(
    inbound_connector: object, outbound_format: object
) -> Optional[str]:
    """Why this source/target pair cannot be converted, or None."""
    if inbound_connector not in INBOUND_CONNECTORS:
        return (
            f"Error: Unsupported inbound_connector '{inbound_connector}'. "
            "Must be: powerbi, yaml"
        )
    if outbound_format not in tuple(OUTBOUND_FORMATS):
        return (
            f"Error: Unsupported outbound_format '{outbound_format}'. "
            "Must be: dax, sql, uc_metrics"
        )
    return None


def powerbi_auth_config(merged: Mapping[str, object]) -> Dict[str, object]:
    """The Power BI credentials, under the names the connector uses."""
    return {name: merged.get(argument) for name, argument in _AUTH_FIELDS}


def describe_auth_method(auth_config: Mapping[str, object]) -> str:
    """Which credentials the connector will try when no method is configured."""
    if auth_config.get("access_token"):
        return "user_oauth (access_token provided)"
    if auth_config.get("username") and auth_config.get("password"):
        return "service_account (username + password)"
    if auth_config.get("client_secret"):
        return "service_principal (client_secret)"
    return "unknown"


def powerbi_inbound_params(
    semantic_model_id: object,
    group_id: object,
    merged: Mapping[str, object],
    auth_config: Mapping[str, object],
) -> Dict[str, object]:
    """The Power BI connector's parameters.

    An access token is used alone; otherwise every credential that is set is
    passed and the connector uses what it needs.
    """
    params: Dict[str, object] = {
        "semantic_model_id": semantic_model_id,
        "group_id": group_id,
        "info_table_name": merged.get("powerbi_info_table_name", "Info Measures"),
    }
    if auth_config.get("access_token"):
        params["access_token"] = auth_config["access_token"]
        return params
    for name in _PASSED_AUTH_FIELDS:
        if auth_config.get(name):
            params[name] = auth_config[name]
    return params


def powerbi_extract_params(merged: Mapping[str, object]) -> Dict[str, object]:
    """Which Power BI measures to extract."""
    params: Dict[str, object] = {
        "include_hidden": merged.get("powerbi_include_hidden", False)
    }
    if merged.get("powerbi_filter_pattern"):
        params["filter_pattern"] = merged["powerbi_filter_pattern"]
    return params


def outbound_params(
    outbound_format: str, merged: Mapping[str, object]
) -> Dict[str, object]:
    """The target format's parameters (dialect, UC catalog/schema, ...)."""
    return {
        name: merged.get(argument, default)
        for name, argument, default in _OUTBOUND_PARAMS.get(outbound_format, ())
    }
