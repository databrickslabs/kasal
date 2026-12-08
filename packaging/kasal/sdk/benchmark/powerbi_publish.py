"""Publish a benchmark model to Power BI: its definition, its rows, a refresh, a check.

The definition is the model folder's JSON files (``measures.json``,
``mquery.json``, ``relationships.json``). The rows are read from the source
tables that ``mquery.json`` names, so the Power BI model and the metric views
compute over the same data. Only names with the prefix ``kasal_benchmark_`` are
published or dropped; an existing model of that name is never overwritten.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol

from kasal.sdk.benchmark.powerbi_api import PowerBiApi
from kasal.sdk.benchmark.powerbi_model import (
    ModelColumn,
    ModelTable,
    bim_parts,
    build_model,
    table_from_source,
)

__all__ = [
    "PUBLISH_PREFIX",
    "Published",
    "PublishError",
    "SqlRows",
    "build_definition",
    "drop_model",
    "publish_model",
]

#: Every model this module publishes or drops has a name that starts with this.
PUBLISH_PREFIX = "kasal_benchmark_"
_FROM = re.compile(r"\bFROM\s+([A-Za-z0-9_.`]+)", re.IGNORECASE)


class PublishError(ValueError):
    """The publish cannot go ahead: a name, a source table or a model that is not as expected."""


class SqlRows(Protocol):
    """Runs one statement and returns its rows as ``{column: text}``."""

    def rows(self, statement: str) -> list[dict[str, str | None]]: ...


@dataclass(frozen=True)
class Published:
    """What a publish left in Power BI: the model's name, its id and the rows per table."""

    name: str
    workspace_id: str
    dataset_id: str
    refresh_status: str
    rows_per_table: dict[str, int] = field(default_factory=dict)
    check_value: str | None = None

    def as_json(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "workspace_id": self.workspace_id,
            "dataset_id": self.dataset_id,
            "refresh_status": self.refresh_status,
            "rows_per_table": self.rows_per_table,
            "check_value": self.check_value,
        }


def _check_name(name: str) -> None:
    if not name.startswith(PUBLISH_PREFIX) or not re.fullmatch(r"[A-Za-z0-9_]+", name):
        raise PublishError(
            f"the model name must start with {PUBLISH_PREFIX!r} and use letters, digits "
            f"and underscores only: {name!r}"
        )


def _read_json(path: Path) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as error:
        raise PublishError(f"cannot read {path.name}: {error}") from error


def _source_of(sql: str) -> str:
    match = _FROM.search(sql)
    if not match:
        raise PublishError("a table query of mquery.json has no FROM clause")
    return match.group(1).replace("`", "")


def _columns(executor: SqlRows, source: str) -> list[ModelColumn]:
    rows = executor.rows(f"DESCRIBE TABLE {source}")
    columns = []
    for row in rows:
        name = (row.get("col_name") or "").strip()
        if not name or name.startswith("#"):
            break
        columns.append(
            ModelColumn(name=name, databricks_type=(row.get("data_type") or "").strip())
        )
    if not columns:
        raise PublishError(f"{source} has no columns")
    return columns


def _table(executor: SqlRows, name: str, source: str) -> ModelTable:
    columns = _columns(executor, source)
    quoted = ", ".join(f"`{c.name}`" for c in columns)
    rows = executor.rows(f"SELECT {quoted} FROM {source} ORDER BY `{columns[0].name}`")
    values = [tuple(row.get(c.name) for c in columns) for row in rows]
    return table_from_source(name, columns=columns, rows=values, source=source)


def build_definition(
    model_dir: Path,
    *,
    executor: SqlRows,
    model_name: str,
    source_schema: str,
    table_prefix: str,
) -> tuple[dict[str, Any], list[ModelTable]]:
    """The TMSL document of a model folder, with the rows read from ``source_schema``.

    Each table of ``mquery.json`` is read from ``<source_schema>.<table_prefix><last
    name in its FROM clause>``. The prefix lets the source tables and the metric
    views share one schema without the names clashing.
    """
    mquery = _read_json(model_dir / "mquery.json")
    measures = _read_json(model_dir / "measures.json")
    relationships = _read_json(model_dir / "relationships.json")
    tables = []
    for entry in mquery:
        last = _source_of(entry["transpiled_sql"]).split(".")[-1]
        source = f"{source_schema}.{table_prefix}{last}"
        tables.append(_table(executor, entry["table_name"], source))
    by_table: dict[str, list[dict[str, str]]] = {}
    for measure in measures:
        by_table.setdefault(measure["proposed_allocation"], []).append(
            {"name": measure["original_name"], "expression": measure["dax_expression"]}
        )
    model = build_model(
        name=model_name,
        tables=tables,
        relationships=relationships,
        measures=by_table,
    )
    return model, tables


def publish_model(
    model_dir: Path,
    *,
    api: PowerBiApi,
    executor: SqlRows,
    workspace_id: str,
    model_name: str,
    source_schema: str,
    table_prefix: str = "src_",
) -> Published:
    """Build the model from its folder and rows, publish it, refresh it and check it.

    Raises:
        PublishError: a name outside the prefix, a model already there, a refresh
            that did not complete, or a check that returned no value.
    """
    _check_name(model_name)
    if api.dataset_id(workspace_id, model_name) is not None:
        raise PublishError(
            f"a semantic model named {model_name!r} is already in the workspace"
        )
    model, tables = build_definition(
        model_dir,
        executor=executor,
        model_name=model_name,
        source_schema=source_schema,
        table_prefix=table_prefix,
    )
    dataset_id = api.create_model(workspace_id, model_name, bim_parts(model))
    refresh = api.refresh(workspace_id, dataset_id)
    if refresh != "Completed":
        raise PublishError(f"the refresh of {model_name!r} ended as {refresh}")
    rows = {table.name: len(table.rows) for table in tables}
    check = _smoke_check(api, workspace_id, dataset_id, tables[0].name)
    return Published(
        name=model_name,
        workspace_id=workspace_id,
        dataset_id=dataset_id,
        refresh_status=refresh,
        rows_per_table=rows,
        check_value=check,
    )


def _smoke_check(
    api: PowerBiApi, workspace_id: str, dataset_id: str, table: str
) -> str:
    """The row count of one table, read through executeQueries: it must have a value."""
    rows = api.execute(
        workspace_id,
        dataset_id,
        f"EVALUATE ROW(\"check\", COUNTROWS('{table}'))",
    )
    if not rows:
        raise PublishError("the check query returned no row")
    value = next(iter(rows[0].values()), None)
    if value is None:
        raise PublishError("the check query returned no value")
    return str(value)


def drop_model(api: PowerBiApi, *, workspace_id: str, model_name: str) -> bool:
    """Delete the model of that name, if it is there. True when one was deleted."""
    _check_name(model_name)
    dataset_id = api.dataset_id(workspace_id, model_name)
    if dataset_id is None:
        return False
    api.delete_model(workspace_id, dataset_id)
    return True
