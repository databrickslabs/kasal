"""Compare the deployed metric views with the published Power BI model, cell by cell.

The Power BI side of a cell is the model's own measure, read through
``executeQueries``: no DAX is written by hand for it. A model keeps a
``powerbi_reference.yml`` that names, for each view dimension a check groups
by, the Power BI column that holds the same values, and for each Power BI
measure the groupings to compare:

    model: example_sales
    dimensions:
      date_month: Dim_Calendar[year_month]
    measures:
      Order Count:
        checks:
          - name: total
            group_by: []
          - name: by month
            group_by: [date_month]

The comparison is the one of ``reference_compare`` (same cells, same
tolerances); only the reference side differs. The answer carries
``"comparison": "power_bi"`` and names no workspace and no model id.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping, Protocol, Sequence

import yaml

from kasal.sdk.benchmark.powerbi_api import ApiError
from kasal.sdk.benchmark.record import COMPARED_WITH_POWER_BI
from kasal.sdk.benchmark.reference import (
    Cell,
    ReferenceSpecError,
    SqlError,
    SqlRows,
    cells_of,
)
from kasal.sdk.benchmark.reference_compare import compare_views

__all__ = [
    "DaxRows",
    "PowerBiCheck",
    "PowerBiSpec",
    "dax_query",
    "load_powerbi_spec",
    "parse_powerbi_spec",
    "powerbi_answer",
    "rows_of_dax",
]

_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_COLUMN = re.compile(r"^([^\[\]']+)\[([^\[\]]+)\]$")
_ISO_DATETIME = re.compile(r"^(\d{4}-\d{2}-\d{2})T(\d{2}:\d{2}:\d{2})(?:\.0+)?$")


class DaxRows(Protocol):
    """Runs one DAX query on a semantic model; ``PowerBiApi`` provides it."""

    def execute(
        self, workspace_id: str, dataset_id: str, dax: str
    ) -> list[dict[str, Any]]: ...


@dataclass(frozen=True)
class PowerBiCheck:
    """One grouping of one Power BI measure: its name and the view dimensions it groups by."""

    name: str
    group_by: tuple[str, ...]
    measure: str


@dataclass(frozen=True)
class PowerBiSpec:
    """What to compare with Power BI for one benchmark model.

    Attributes:
        model: The benchmark model's name.
        dimensions: ``{view dimension: "Table[Column]"}``: the Power BI column
            that holds the same values as the view dimension.
        measures: The checks of each Power BI measure, by its name in Power BI.
    """

    model: str
    dimensions: Mapping[str, str]
    measures: Mapping[str, tuple[PowerBiCheck, ...]]


def _check(
    measure: str, number: int, item: Any, dimensions: Mapping[str, str]
) -> PowerBiCheck:
    where = f"{measure!r}, check {number}"
    if not isinstance(item, Mapping):
        raise ReferenceSpecError(f"{where} is not a mapping")
    group = item.get("group_by", [])
    if not isinstance(group, list) or not all(isinstance(g, str) for g in group):
        raise ReferenceSpecError(f"{where}: `group_by` must be a list of names")
    if len(set(group)) != len(group):
        raise ReferenceSpecError(f"{where}: `group_by` names a dimension twice")
    unknown = [name for name in group if name not in dimensions]
    if unknown:
        raise ReferenceSpecError(
            f"{where}: no Power BI column is given for {', '.join(unknown)}"
        )
    name = item.get("name")
    return PowerBiCheck(str(name) if name else f"check {number}", tuple(group), measure)


def parse_powerbi_spec(data: Any) -> PowerBiSpec:
    """The checks from the parsed content of a ``powerbi_reference.yml``.

    Raises:
        ReferenceSpecError: the content is not such a file.
    """
    if not isinstance(data, Mapping):
        raise ReferenceSpecError("the Power BI reference file is not a mapping")
    model = data.get("model")
    if not isinstance(model, str) or not model.strip():
        raise ReferenceSpecError("`model` must be a name")
    raw_dimensions = data.get("dimensions") or {}
    if not isinstance(raw_dimensions, Mapping):
        raise ReferenceSpecError("`dimensions` must map view dimensions to columns")
    dimensions: dict[str, str] = {}
    for name, column in raw_dimensions.items():
        if not isinstance(name, str) or not _IDENTIFIER.match(name):
            raise ReferenceSpecError(f"{name!r} is not a view dimension name")
        if not isinstance(column, str) or not _COLUMN.match(column.strip()):
            raise ReferenceSpecError(f"{name}: {column!r} is not Table[Column]")
        dimensions[name] = column.strip()
    raw = data.get("measures")
    if not isinstance(raw, Mapping) or not raw:
        raise ReferenceSpecError("`measures` names no measure")
    measures: dict[str, tuple[PowerBiCheck, ...]] = {}
    for name, body in raw.items():
        measure = str(name)
        checks = body.get("checks") if isinstance(body, Mapping) else None
        if not isinstance(checks, list) or not checks:
            raise ReferenceSpecError(f"{measure!r}: `checks` must be a non-empty list")
        measures[measure] = tuple(
            _check(measure, number, item, dimensions)
            for number, item in enumerate(checks, start=1)
        )
    return PowerBiSpec(model=model.strip(), dimensions=dimensions, measures=measures)


def load_powerbi_spec(path: Path) -> PowerBiSpec:
    """The checks of a ``powerbi_reference.yml`` file.

    Raises:
        ReferenceSpecError: the file cannot be read or is not such a file.
    """
    try:
        data = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    except (OSError, yaml.YAMLError) as error:
        raise ReferenceSpecError(
            f"{path} cannot be read ({type(error).__name__})"
        ) from None
    return parse_powerbi_spec(data)


def _dax_column(column: str) -> str:
    match = _COLUMN.match(column)
    if not match:
        raise ReferenceSpecError(f"{column!r} is not Table[Column]")
    return f"'{match.group(1)}'[{match.group(2)}]"


def dax_query(
    measure: str, group_by: Sequence[str], dimensions: Mapping[str, str]
) -> str:
    """The DAX query that reads the model's measure by the checks' dimensions.

    The total is one row; a grouping is ``SUMMARIZECOLUMNS``, which returns no
    row for a group whose measure is blank (an empty cell on the Power BI side).
    """
    reference = "[" + measure.replace("]", "]]") + "]"
    if not group_by:
        return f'EVALUATE ROW("value", {reference})'
    columns = ", ".join(_dax_column(dimensions[name]) for name in group_by)
    return f'EVALUATE SUMMARIZECOLUMNS({columns}, "value", {reference})'


def _group_text(value: Any) -> str | None:
    """A Power BI group value as the text the view gives for the same value."""
    if value is None:
        return None
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    text = str(value)
    stamp = _ISO_DATETIME.match(text)
    # A view's month is a timestamp, shown as 'YYYY-MM-DD HH:MM:SS'.
    return f"{stamp.group(1)} {stamp.group(2)}" if stamp else text


def rows_of_dax(
    rows: Sequence[Mapping[str, Any]],
    group_by: Sequence[str],
    dimensions: Mapping[str, str],
) -> list[dict[str, str | None]]:
    """The rows of ``dax_query`` under the view's names: the dimensions and ``value``.

    Raises:
        SqlError: a row lacks a column the query asked for.
    """
    shaped: list[dict[str, str | None]] = []
    for row in rows:
        if "[value]" not in row:
            raise SqlError("a Power BI row has no [value]")
        out: dict[str, str | None] = {}
        for name in group_by:
            key = dimensions[name]
            if key not in row:
                raise SqlError(f"a Power BI row has no {key}")
            out[name] = _group_text(row[key])
        value = row["[value]"]
        out["value"] = None if value is None else str(value)
        shaped.append(out)
    return shaped


def powerbi_answer(
    *,
    generator: Mapping[str, Any],
    deploy: Mapping[str, Any],
    spec: PowerBiSpec,
    executor: SqlRows,
    api: DaxRows,
    workspace_id: str,
    dataset_id: str,
) -> dict[str, Any]:
    """The comparison of the deployed views with the published Power BI model.

    Args:
        generator: The metric view generator's answer.
        deploy: The deployer's answer in mode ``deploy``: the view names.
        spec: The model's Power BI checks.
        executor: Runs the view statements, on the warehouse that holds the views.
        api: Runs the DAX queries.
        workspace_id: The Power BI workspace of the model. Not written to the answer.
        dataset_id: The semantic model. Not written to the answer.
    """

    def reference_cells(check: PowerBiCheck) -> dict[Cell, float | None]:
        dax = dax_query(check.measure, check.group_by, spec.dimensions)
        rows = api.execute(workspace_id, dataset_id, dax)
        return cells_of(
            rows_of_dax(rows, check.group_by, spec.dimensions), check.group_by
        )

    return {
        "comparison": COMPARED_WITH_POWER_BI,
        "reference_model": spec.model,
        "reference_source": "the published Power BI semantic model (executeQueries)",
        **compare_views(
            generator=generator,
            deploy=deploy,
            measures=spec.measures,
            reference_cells=reference_cells,
            reference_name="Power BI",
            executor=executor,
            failures=(SqlError, ApiError),
        ),
    }
