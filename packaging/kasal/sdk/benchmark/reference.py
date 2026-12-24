"""Reference values for a live benchmark: what a measure should return, by plain SQL.

A benchmark model keeps a ``reference_sql.yml``. For each Power BI measure it
checks, it lists one or more checks. A check names the view dimensions it
groups by (``group_by``) and a SQL statement that returns one row per group:
the dimension columns, then ``value``. The statement is written from the
meaning of the DAX, on the source tables, and never from the translation. So a
comparison says whether a metric view agrees with the source data, not whether
it agrees with Power BI.

The comparison is cell by cell. A cell is one check's group of one measure.
A group that one side does not return is empty on that side, as is a group
whose value is NULL. A cell empty on both sides is neither compared nor
matching; it is counted apart. Any other cell is compared: it agrees when both
sides are numbers equal to a relative tolerance ``REL_TOL``, or within the
absolute tolerance ``ABS_TOL`` near zero. A value on one side only disagrees.
"""

from __future__ import annotations

import math
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping, Protocol, Sequence

import yaml

from kasal.sdk.benchmark.sql_text import Name, Text, compose, join

__all__ = [
    "ABS_TOL",
    "REL_TOL",
    "Alignment",
    "Cell",
    "ReferenceCheck",
    "ReferenceSpec",
    "ReferenceSpecError",
    "SqlError",
    "SqlRows",
    "agree",
    "align_cells",
    "cells_of",
    "load_reference",
    "parse_reference",
    "reference_query",
    "view_name_sql",
    "view_query",
]

REL_TOL = 1e-6
ABS_TOL = 1e-9
_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

#: One group of a statement's rows: its dimension values as text, NULL as ``None``.
Cell = tuple[str | None, ...]


class ReferenceSpecError(ValueError):
    """A reference file is missing, unreadable or not in the expected form."""


class SqlError(RuntimeError):
    """A statement failed, or its answer cannot be used for a comparison."""


class SqlRows(Protocol):
    """Runs one SQL statement and returns its rows, each as ``{column: text}``.

    Values come back as text, or ``None`` for NULL. An implementation raises
    ``SqlError`` for a statement that fails.
    """

    def rows(self, statement: str) -> list[dict[str, str | None]]: ...


@dataclass(frozen=True)
class ReferenceCheck:
    """One reference query of one measure.

    Attributes:
        name: What the check is, for the reader.
        group_by: The view dimensions the check groups by; empty for the total.
        sql: One SELECT returning the dimension columns and ``value``.
    """

    name: str
    group_by: tuple[str, ...]
    sql: str


@dataclass(frozen=True)
class ReferenceSpec:
    """The reference checks of one benchmark model.

    Attributes:
        model: The benchmark model's name.
        source: Where the reference values are read from, for the reader.
        measures: The checks of each Power BI measure, by its name in Power BI.
    """

    model: str
    source: str
    measures: Mapping[str, tuple[ReferenceCheck, ...]]


def _text(data: Mapping[str, Any], key: str) -> str:
    value = data.get(key)
    if not isinstance(value, str) or not value.strip():
        raise ReferenceSpecError(f"`{key}` must be a name")
    return value.strip()


def _check(measure: str, number: int, item: Any) -> ReferenceCheck:
    where = f"{measure!r}, check {number}"
    if not isinstance(item, Mapping):
        raise ReferenceSpecError(f"{where} is not a mapping")
    group = item.get("group_by", [])
    if not isinstance(group, list) or not all(
        isinstance(name, str) and _IDENTIFIER.match(name) for name in group
    ):
        raise ReferenceSpecError(f"{where}: `group_by` must be a list of names")
    if len(set(group)) != len(group):
        raise ReferenceSpecError(f"{where}: `group_by` names a dimension twice")
    sql = item.get("sql")
    if not isinstance(sql, str) or not sql.strip():
        raise ReferenceSpecError(f"{where}: `sql` is empty")
    if ";" in sql:
        raise ReferenceSpecError(f"{where}: one statement only, without `;`")
    name = item.get("name")
    return ReferenceCheck(
        str(name) if name else f"check {number}", tuple(group), sql.strip()
    )


def parse_reference(data: Any) -> ReferenceSpec:
    """The reference checks from the parsed content of a reference file.

    Raises:
        ReferenceSpecError: the content is not a reference file.
    """
    if not isinstance(data, Mapping):
        raise ReferenceSpecError("the reference file is not a mapping")
    raw = data.get("measures")
    if not isinstance(raw, Mapping) or not raw:
        raise ReferenceSpecError("`measures` names no measure")
    measures: dict[str, tuple[ReferenceCheck, ...]] = {}
    for name, body in raw.items():
        measure = str(name)
        checks = body.get("checks") if isinstance(body, Mapping) else None
        if not isinstance(checks, list) or not checks:
            raise ReferenceSpecError(f"{measure!r}: `checks` must be a non-empty list")
        measures[measure] = tuple(
            _check(measure, number, item) for number, item in enumerate(checks, start=1)
        )
    return ReferenceSpec(
        model=_text(data, "model"),
        source=_text(data, "source"),
        measures=measures,
    )


def load_reference(path: Path) -> ReferenceSpec:
    """The reference checks of a ``reference_sql.yml`` file.

    Raises:
        ReferenceSpecError: the file cannot be read or is not a reference file.
    """
    try:
        data = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    except (OSError, yaml.YAMLError) as error:
        raise ReferenceSpecError(
            f"{path} cannot be read ({type(error).__name__})"
        ) from None
    return parse_reference(data)


def _view_parts(full_name: str) -> list[str]:
    """The three parts of ``catalog.schema.view``, checked.

    Raises:
        ReferenceSpecError: the name is not three parts.
    """
    parts = full_name.split(".")
    if len(parts) != 3 or not all(part.strip() for part in parts):
        raise ReferenceSpecError(f"{full_name!r} is not catalog.schema.view")
    if any("`" in part for part in parts):
        raise ReferenceSpecError(f"{full_name!r} holds a backtick")
    return parts


def view_name_sql(full_name: str) -> str:
    """``catalog.schema.view`` as a quoted name for a statement.

    Raises:
        ReferenceSpecError: the name is not three parts.
    """
    return Name(*_view_parts(full_name), quote=True).render()


def view_query(view: str, measure: str, group_by: Sequence[str]) -> str:
    """The statement that reads one measure of a view, by ``group_by``.

    Every dimension is returned as text, so it compares with the reference
    query's dimension whatever type either side gives it.
    """
    if "`" in measure:
        raise ReferenceSpecError(f"measure {measure!r} holds a backtick")
    columns = [
        compose("CAST({name} AS STRING) AS {name}", name=Name(name))
        for name in group_by
    ]
    columns.append(
        compose(
            "CAST(MEASURE({measure}) AS DOUBLE) AS value",
            measure=Name(measure, quote=True),
        )
    )
    tail = Text("")
    if group_by:
        tail = compose(" GROUP BY {names}", names=join(Name(name) for name in group_by))
    return compose(
        "SELECT {columns} FROM {view}{tail}",
        columns=join(columns),
        view=Name(*_view_parts(view), quote=True),
        tail=tail,
    ).render()


def reference_query(check: ReferenceCheck) -> str:
    """The check's statement, with its dimensions and value as text and as numbers.

    The check's SQL is the statement the benchmark author wrote in
    ``reference_sql.yml``; it is embedded as a subquery, not a bound value.
    """
    columns = [
        compose("CAST({name} AS STRING) AS {name}", name=Name(name))
        for name in check.group_by
    ]
    columns.append(Text("CAST(value AS DOUBLE) AS value"))
    return compose(
        "SELECT {columns} FROM ({sql}) AS reference_check",
        columns=join(columns),
        sql=Text(check.sql),
    ).render()


def cells_of(
    rows: Sequence[Mapping[str, str | None]], group_by: Sequence[str]
) -> dict[Cell, float | None]:
    """``{group: value}`` of a statement's rows.

    Raises:
        SqlError: a group comes back twice, or a value is not a number.
    """
    cells: dict[Cell, float | None] = {}
    for row in rows:
        key: Cell = tuple(_text_or_none(row.get(name)) for name in group_by)
        if key in cells:
            raise SqlError(f"the group {_label(key)} is returned twice")
        cells[key] = _number(row.get("value"))
    return cells


def agree(reference: float | None, view: float | None) -> bool:
    """Whether two values agree: both numbers, equal within ``REL_TOL`` or ``ABS_TOL``.

    A NULL on either side never agrees here; ``align_cells`` decides what an
    empty cell means.
    """
    if reference is None or view is None:
        return False
    return math.isclose(reference, view, rel_tol=REL_TOL, abs_tol=ABS_TOL)


@dataclass(frozen=True)
class Alignment:
    """The result of comparing the cells of two statements.

    Attributes:
        cells: Groups compared: those not empty on both sides.
        matching: Compared groups whose values agree.
        differences: ``(group, reference value, view value)`` of the others.
        empty_on_both: Groups empty on both sides (NULL, or not returned), which
            are neither compared nor matching.
    """

    cells: int
    matching: int
    differences: tuple[tuple[Cell, float | None, float | None], ...]
    empty_on_both: int = 0


def align_cells(
    reference: Mapping[Cell, float | None], view: Mapping[Cell, float | None]
) -> Alignment:
    """Compare two sets of cells group by group.

    A group that one side does not return is empty on that side. A group empty
    on both sides is counted in ``empty_on_both`` and is neither compared nor
    matching. Every other group is compared: a group present with a value on one
    side only, or with NULL on one side and a value on the other, is a difference.
    """
    compared = matching = empty = 0
    differences: list[tuple[Cell, float | None, float | None]] = []
    for group in sorted(set(reference) | set(view), key=repr):
        expected, actual = reference.get(group), view.get(group)
        if expected is None and actual is None:
            empty += 1
            continue
        compared += 1
        if agree(expected, actual):
            matching += 1
        else:
            differences.append((group, expected, actual))
    return Alignment(compared, matching, tuple(differences), empty)


def _text_or_none(value: Any) -> str | None:
    return None if value is None else str(value)


def _number(value: Any) -> float | None:
    if value is None:
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        raise SqlError(f"{value!r} is not a number") from None
    if math.isnan(number):
        raise SqlError("a value is NaN")
    return number


def _label(group: Cell) -> str:
    return ", ".join("NULL" if part is None else part for part in group) or "total"
