"""Power BI ids, the tool builder and TMDL fragments shared by the field-parameters tool tests."""

import base64

from src.services.tools.powerbi_field_parameters_calculation_groups_tool import (
    PowerBIFieldParametersCalculationGroupsTool,
)

WS_ID = "ws-aaaaaa-1111-2222-3333-bbbbbbbbbbbb"
DS_ID = "ds-cccccc-4444-5555-6666-dddddddddddd"
ACCESS_TOKEN = "ey.fake.access.token"


def make_tool(**kwargs):
    defaults = dict(workspace_id=WS_ID, dataset_id=DS_ID, access_token=ACCESS_TOKEN)
    defaults.update(kwargs)
    return PowerBIFieldParametersCalculationGroupsTool(**defaults)


def b64(text: str) -> str:
    return base64.b64encode(text.encode()).decode()


def make_field_parameter_tmdl(table_name: str, items: list) -> str:
    """Build minimal TMDL for a field parameter table."""
    lines = [f"table '{table_name}'"]
    # Construct the partition source
    source_items = []
    for label, src_table, src_measure, ordinal in items:
        source_items.append(
            f"(\"{label}\", NAMEOF('{src_table}'[{src_measure}]), {ordinal})"
        )
    source_str = ", ".join(source_items)
    lines += [
        "\tpartition 'FieldParam' = calculated",
        "\t\tsource = {" + source_str + "}",
    ]
    return "\n".join(lines)


def make_calculation_group_tmdl(table_name: str, precedence: int, items: list) -> str:
    """Build minimal TMDL for a calculation group."""
    lines = [f"table '{table_name}'"]
    lines.append("\tcalculationGroup")
    lines.append(f"\t\tprecedence: {precedence}")
    for item_name, expr in items:
        lines += [
            f"\n\tcalculationItem '{item_name}' = {expr}",
            "\t\tlineageTag: abc",
        ]
    return "\n".join(lines)


def make_measure_tmdl(table_name: str, measures: list) -> str:
    """Build minimal TMDL for a regular table with measures."""
    lines = [f"table '{table_name}'"]
    for m_name, expr in measures:
        lines += [
            f"\tmeasure '{m_name}' = {expr}",
            "\t\tlineageTag: xyz",
        ]
    return "\n".join(lines)
