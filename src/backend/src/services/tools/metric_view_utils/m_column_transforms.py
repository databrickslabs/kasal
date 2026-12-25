"""Column expressions of Power Query column-transform steps (``MTransformFolder``).

``build_column_transforms`` folds the column steps of one table, in author order,
into ``{column: SQL expression}``; ``None`` marks a column the steps remove. Each
step type has its own handler (``_HANDLERS``); a step none covers is skipped, and a
step whose shape is not reproduced is named as a TODO, never dropped silently.
"""

from __future__ import annotations

import re
from collections.abc import Callable
from dataclasses import dataclass

from .data_classes import MStep
from .dax_condition_sql import _sql_str_literal

_REPLACE_VALUE = re.compile(
    r'Table\.ReplaceValue\([^,]+,\s*(null|"[^"]*")\s*,\s*"([^"]*)"\s*,'
    r'\s*Replacer\.(\w+)\s*,\s*\{"([^"]+)"\}'
)
_ACCUMULATE_COLUMN = re.compile(r'Replacer\.\w+\s*,\s*\{"([^"]+)"\}')
_CODE_PAIR = re.compile(r'\{\s*"([^"]*)"\s*,\s*"([^"]*)"\s*\}')
_DUPLICATE_COLUMN = re.compile(
    r'Table\.DuplicateColumn\([^,]+,\s*"([^"]+)",\s*"([^"]+)"'
)
_DUPLICATE_PAIR = re.compile(r'DuplicateColumn\([^,]+,\s*"([^"]+)"\s*,\s*"([^"]+)"')
_SPLIT_POSITIONS = re.compile(
    r"SplitTextByPositions\(\{([\d,\s]+)\}"  # optional ", false" follows
)
_SPLIT_NAMES = re.compile(r",\s*\{([^}]+)\}\s*\)\s*$")
_COLUMN_TYPE = re.compile(r'\{"([^"]+)",\s*([\w.]+)\.Type\}')
# The entry may carry a type after the function: {"c", each ..., type text}.
_STARTS_WITH_REMAP = re.compile(
    r'\{"([^"]+)",\s*each\s+if\s+Text\.StartsWith\(_,\s*"([^"]+)"\)\s+then\s+"([^"]+)"\s+else\s+_\s*(?:,\s*[\w. ]+)?\}'
)


def todo_note(step: MStep) -> str:
    """Render an M step that could not be translated as a one-line SQL comment."""
    compact = " ".join(step.raw_expression.split())
    if len(compact) > 240:
        compact = compact[:237] + "..."
    return f"-- TODO: M step not translatable to SQL, apply manually: {compact}"


@dataclass
class ColumnTransformState:
    """What the steps folded so far: expressions, renames, removals, a pending duplicate."""

    col_exprs: dict[str, str | None]
    renames: dict[str, str]
    remove: set[str]
    added: set[str]
    note_todo: Callable[[MStep], None]
    dup_source: str | None = None

    def prior(self, col: str) -> str:
        """The column's expression so far, else the column itself (chained steps compose)."""
        expr = self.col_exprs.get(col)
        return expr if expr is not None else col


def _replace_value(state: ColumnTransformState, step: MStep) -> None:
    """``Table.ReplaceValue``: null → COALESCE, or a text replacement (nested REPLACE)."""
    m = _REPLACE_VALUE.search(step.raw_expression)
    if not m:
        return
    old_val, new_val, replacer_type, col = m.groups()
    if old_val == "null" and replacer_type == "ReplaceValue":
        state.col_exprs[col] = (
            f"COALESCE({state.prior(col)}, {_sql_str_literal(new_val)})"
        )
    elif replacer_type == "ReplaceText":
        # Nest onto any prior expression for this column so chained replaces compose
        # (Baltics→Estonia THEN Rep.of Ireland→Ireland) instead of the later one
        # clobbering the earlier.
        old_str = old_val.strip('"')
        state.col_exprs[col] = (
            f"REPLACE({state.prior(col)}, {_sql_str_literal(old_str)}, "
            f"{_sql_str_literal(new_val)})"
        )


def _replace_value_accumulate(state: ColumnTransformState, step: MStep) -> None:
    """``List.Accumulate({{"ROI","IE"},…}, state, (s,c)=>Table.ReplaceValue(s, c{0}, c{1},
    Replacer.ReplaceText, {"col"}))``: each code pair as a nested REPLACE() on the target
    column (the classic "these codes differ between this table and the fact" remap).
    Deterministic; Power BI applies the pairs left-to-right."""
    colm = _ACCUMULATE_COLUMN.search(step.raw_expression)
    pairs = _CODE_PAIR.findall(step.raw_expression)
    if not (colm and pairs):
        return
    col = colm.group(1)
    expr = state.prior(col)
    for old_code, new_code in pairs:
        expr = (
            f"REPLACE({expr}, {_sql_str_literal(old_code)}, "
            f"{_sql_str_literal(new_code)})"
        )
    state.col_exprs[col] = expr


def _duplicate_column(state: ColumnTransformState, step: MStep) -> None:
    """``Table.DuplicateColumn``: the column a following split reads."""
    m = _DUPLICATE_COLUMN.search(step.raw_expression)
    if m:
        state.dup_source = m.group(1)


def _split_column(state: ColumnTransformState, step: MStep) -> None:
    """``Table.SplitColumn`` of the duplicated column by positions: each part renamed
    later is a SUBSTRING of the source; a part never renamed is removed."""
    dup_source = state.dup_source
    if not dup_source:
        return
    positions_match = _SPLIT_POSITIONS.search(step.raw_expression)
    names_match = _SPLIT_NAMES.search(step.raw_expression)
    names = re.findall(r'"([^"]+)"', names_match.group(1)) if names_match else []
    if positions_match and names:
        positions = [int(p.strip()) for p in positions_match.group(1).split(",")]
        for i, name in enumerate(names):
            start = positions[i] + 1
            length = (
                (positions[i + 1] - positions[i]) if (i + 1) < len(positions) else None
            )
            if name not in state.renames:
                state.remove.add(name)
            elif length:
                state.col_exprs[state.renames[name]] = (
                    f"SUBSTRING({dup_source}, {start}, {length})"
                )
            else:
                state.col_exprs[state.renames[name]] = (
                    f"SUBSTRING({dup_source}, {start})"
                )
    state.dup_source = None


def _transform_column_types(state: ColumnTransformState, step: MStep) -> None:
    """``Table.TransformColumnTypes``: a CAST to BIGINT (Int64) or STRING."""
    for m in _COLUMN_TYPE.finditer(step.raw_expression):
        col = m.group(1)
        # A split part renamed later (Year.1 -> Year) is cast under its final name.
        if state.renames.get(col) in state.col_exprs:
            col = state.renames[col]
        sql_type = "BIGINT" if m.group(2) == "Int64" else "STRING"
        state.col_exprs[col] = f"CAST({state.prior(col)} AS {sql_type})"


def _transform_columns(state: ColumnTransformState, step: MStep) -> None:
    """``Table.TransformColumns`` of a ``Text.StartsWith`` remap; any other value
    transform is not reproduced: named, never dropped silently."""
    m = _STARTS_WITH_REMAP.search(step.raw_expression)
    if not m:
        state.note_todo(step)
        return
    col, prefix, replacement = m.groups()
    base = state.col_exprs.get(col) or col
    # M text inside SQL quotes: escaped literals, never raw '{v}'.
    state.col_exprs[col] = (
        f"CASE WHEN {base} LIKE {_sql_str_literal(prefix + '%')} "  # literals escaped — nosemgrep: tmp.databricks.sql-injection.fstring-like
        f"THEN {_sql_str_literal(replacement)} ELSE {base} END"
    )


def add_columns(state: ColumnTransformState, step: MStep) -> None:
    """``Table.AddColumn``: a new column from an ``each`` expression. One that does
    not translate is a TODO, never dropped silently."""
    from .generated_table_emitter import _find_addcols
    from .m_column_expressions import m_column_expression_to_sql

    found = _find_addcols(step.raw_expression)
    for name, body in found:
        sql = m_column_expression_to_sql(body)
        if sql is None or not re.match(r"^[A-Za-z_]\w*$", name):
            state.note_todo(step)
            return
        state.col_exprs[name] = sql
        state.added.add(name)
    if not found:
        state.note_todo(step)


_HANDLERS: dict[str, Callable[[ColumnTransformState, MStep], None]] = {
    "AddColumn": add_columns,
    "ReplaceValue": _replace_value,
    "ReplaceValueAccumulate": _replace_value_accumulate,
    "DuplicateColumn": _duplicate_column,
    "SplitColumn": _split_column,
    "TransformColumnTypes": _transform_column_types,
    "TransformColumns": _transform_columns,
}


def removed_columns(remove_steps: list[MStep]) -> set[str]:
    """The columns ``Table.RemoveColumns`` steps name."""
    remove: set[str] = set()
    for step in remove_steps:
        for rm in re.finditer(r'"([^"]+)"', step.raw_expression.split("{", 1)[-1]):
            remove.add(rm.group(1))
    return remove


def build_column_transforms(
    transforms: list[MStep], state: ColumnTransformState
) -> dict[str, str | None]:
    """Fold ``transforms`` into ``state``; the removed columns are mapped to ``None``."""
    for step in transforms:
        handler = _HANDLERS.get(step.step_type)
        if handler is not None:
            handler(state, step)
    for col in state.remove:
        state.col_exprs[col] = None
    return state.col_exprs


def duplicate_sources(transforms: list[MStep]) -> dict[str, str]:
    """``{duplicate column: its source}`` of the ``Table.DuplicateColumn`` steps."""
    return {
        new: src
        for step in transforms
        for src, new in _DUPLICATE_PAIR.findall(step.raw_expression)
    }
