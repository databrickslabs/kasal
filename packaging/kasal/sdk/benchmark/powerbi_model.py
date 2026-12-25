"""Build a Power BI semantic model (TMSL, ``model.bim``) from a benchmark model folder.

The model is the one the benchmark's JSON files describe: the tables and their
columns, the relationships of ``relationships.json`` and the measures of
``measures.json``. Each table is an import partition whose Power Query
expression carries its rows inline (``#table``), so a refresh needs no data
source and no credential. The rows are read from the source tables by the
caller; this module only turns them into the model.

Pure: no network, no I/O. The REST calls are in ``powerbi_api``.
"""

from __future__ import annotations

import base64
import json
import math
import re
from dataclasses import dataclass
from typing import Any, Sequence

__all__ = [
    "ModelColumn",
    "ModelTable",
    "PowerBiModelError",
    "bim_parts",
    "build_model",
    "column_type",
    "m_expression",
    "table_from_source",
]

#: TMSL compatibility level of the model, a level every Power BI service reads.
COMPATIBILITY_LEVEL = 1567
#: Power BI names the measures and tables of the model by these folder files.
_DATABRICKS_INT = {"TINYINT", "SMALLINT", "INT", "INTEGER", "BIGINT", "LONG", "SHORT"}
_DATABRICKS_NUMBER = {"FLOAT", "DOUBLE", "REAL"}
_DATABRICKS_TEXT = {"STRING", "VARCHAR", "CHAR"}


class PowerBiModelError(ValueError):
    """The model folder or its rows cannot be turned into a semantic model."""


@dataclass(frozen=True)
class ModelColumn:
    """One column of a table: its name, its Databricks type and its values as text."""

    name: str
    databricks_type: str


@dataclass(frozen=True)
class ModelTable:
    """One table of the model, with the rows read from its source table.

    ``rows`` holds each value as the SQL warehouse returned it (text, or None for
    NULL). ``columns`` gives the type of each column in the same order.
    """

    name: str
    columns: tuple[ModelColumn, ...]
    rows: tuple[tuple[str | None, ...], ...]
    source: str = ""


def column_type(databricks_type: str) -> str:
    """The TMSL data type and the Power Query type of a Databricks column type."""
    base = databricks_type.strip().upper().split("(")[0]
    if base in _DATABRICKS_INT:
        return "int64"
    if base in _DATABRICKS_NUMBER or base == "DECIMAL":
        return "double"
    if base == "DATE":
        return "dateTime"
    if base == "TIMESTAMP":
        return "dateTime"
    if base in _DATABRICKS_TEXT:
        return "string"
    if base == "BOOLEAN":
        return "boolean"
    raise PowerBiModelError(
        f"no Power BI type for the Databricks type {databricks_type!r}"
    )


def _m_type(tmsl_type: str) -> str:
    """The column's type as written inside ``type table [...]``.

    Inside a type the primitive types are named bare (``number``, not ``type
    number``): the Power Query engine refuses the second form there with
    "Token ',' expected".
    """
    return {
        "int64": "Int64.Type",
        "double": "number",
        "dateTime": "datetime",
        "string": "text",
        "boolean": "logical",
    }[tmsl_type]


def _m_value(value: str | None, tmsl_type: str) -> str:
    if value is None:
        return "null"
    if tmsl_type == "string":
        return '"' + value.replace('"', '""') + '"'
    if tmsl_type == "int64":
        if not re.fullmatch(r"-?\d+", value):
            raise PowerBiModelError(f"not an integer: {value!r}")
        return value
    if tmsl_type == "double":
        number = float(value)
        if not math.isfinite(number):
            raise PowerBiModelError(f"not a finite number: {value!r}")
        return repr(number)
    if tmsl_type == "boolean":
        return "true" if value.lower() in {"true", "t", "1"} else "false"
    if tmsl_type == "dateTime":
        match = re.match(
            r"(\d{4})-(\d{2})-(\d{2})(?:[ T](\d{2}):(\d{2}):(\d{2}))?", value
        )
        if not match:
            raise PowerBiModelError(f"not a date: {value!r}")
        year, month, day = (int(match.group(i)) for i in (1, 2, 3))
        # Always a datetime, also for a DATE: the column is typed datetime, and a
        # #date value in it is loaded as blank (the refresh then fails on a key).
        hour, minute, second = (int(match.group(i) or 0) for i in (4, 5, 6))
        return f"#datetime({year}, {month}, {day}, {hour}, {minute}, {second})"
    raise PowerBiModelError(f"unsupported type {tmsl_type}")


def m_expression(table: ModelTable) -> list[str]:
    """The Power Query expression of the table's partition, one string per line."""
    if not table.columns:
        raise PowerBiModelError(f"table {table.name} has no columns")
    header = ", ".join(
        f"{_m_identifier(column.name)} = {_m_type(column_type(column.databricks_type))}"
        for column in table.columns
    )
    lines = ["let", f"    Source = #table(type table [{header}], {{"]
    row_lines = []
    for row in table.rows:
        if len(row) != len(table.columns):
            raise PowerBiModelError(f"a row of {table.name} has {len(row)} values")
        values = [
            _m_value(value, column_type(column.databricks_type))
            for value, column in zip(row, table.columns, strict=True)
        ]
        row_lines.append("        {" + ", ".join(values) + "}")
    for index, line in enumerate(row_lines):
        lines.append(line + ("," if index < len(row_lines) - 1 else ""))
    lines.append("    })")
    lines.append("in")
    lines.append("    Source")
    return lines


def _m_identifier(name: str) -> str:
    if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
        return name
    return '#"' + name.replace('"', '""') + '"'


def _tmsl_table(
    table: ModelTable, measures: Sequence[dict[str, str]]
) -> dict[str, Any]:
    columns = [
        {
            "name": column.name,
            "dataType": column_type(column.databricks_type),
            "sourceColumn": column.name,
            "summarizeBy": "none",
        }
        for column in table.columns
    ]
    body: dict[str, Any] = {
        "name": table.name,
        "columns": columns,
        "partitions": [
            {
                "name": table.name,
                "mode": "import",
                "source": {"type": "m", "expression": m_expression(table)},
            }
        ],
    }
    if measures:
        body["measures"] = [
            {"name": m["name"], "expression": m["expression"]} for m in measures
        ]
    return body


def build_model(
    *,
    name: str,
    tables: Sequence[ModelTable],
    relationships: Sequence[dict[str, Any]],
    measures: dict[str, list[dict[str, str]]],
) -> dict[str, Any]:
    """The TMSL document (``model.bim``) of the semantic model.

    Args:
        name: The model's name inside the document.
        tables: The tables with their rows.
        relationships: The entries of ``relationships.json`` (from/to table and column).
        measures: The measures by table name: ``{"name", "expression"}`` each.
    """
    names = {table.name for table in tables}
    for relation in relationships:
        for key in ("from_table", "to_table"):
            if relation[key] not in names:
                raise PowerBiModelError(
                    f"relationship to an unknown table: {relation[key]}"
                )
    return {
        "name": name,
        "compatibilityLevel": COMPATIBILITY_LEVEL,
        "model": {
            "culture": "en-US",
            "defaultPowerBIDataSourceVersion": "powerBI_V3",
            "tables": [
                _tmsl_table(table, measures.get(table.name, [])) for table in tables
            ],
            "relationships": [
                {
                    "name": f"{r['from_table']}_{r['from_column']}_{r['to_table']}",
                    "fromTable": r["from_table"],
                    "fromColumn": r["from_column"],
                    "toTable": r["to_table"],
                    "toColumn": r["to_column"],
                    "fromCardinality": str(r.get("from_cardinality", "Many")).lower(),
                    "toCardinality": str(r.get("to_cardinality", "One")).lower(),
                    "isActive": bool(r.get("is_active", True)),
                }
                for r in relationships
            ],
        },
    }


def bim_parts(model: dict[str, Any]) -> list[dict[str, str]]:
    """The definition parts of the Fabric create call: ``model.bim`` and ``definition.pbism``."""
    pbism = {"version": "4.0", "settings": {}}
    return [
        {
            "path": "model.bim",
            "payload": _b64(json.dumps(model, ensure_ascii=False)),
            "payloadType": "InlineBase64",
        },
        {
            "path": "definition.pbism",
            "payload": _b64(json.dumps(pbism)),
            "payloadType": "InlineBase64",
        },
    ]


def _b64(text: str) -> str:
    return base64.b64encode(text.encode("utf-8")).decode("ascii")


def table_from_source(
    name: str,
    *,
    columns: Sequence[ModelColumn],
    rows: Sequence[Sequence[str | None]],
    source: str,
) -> ModelTable:
    """A table of the model from the rows its source table returned."""
    return ModelTable(
        name=name,
        columns=tuple(columns),
        rows=tuple(tuple(row) for row in rows),
        source=source,
    )
