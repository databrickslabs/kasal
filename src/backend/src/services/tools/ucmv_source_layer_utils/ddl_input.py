"""The generator's ``source_layer_ddl`` as input to emit / deploy.

The UC Metric View Generator returns ``source_layer_ddl``: a JSON object keyed by Power BI
table, each value ``{"ddl", "error", "todo_steps"}``, where ``ddl`` is a full
``CREATE ... VIEW <name> [COMMENT ...] [WITH ROW FILTER ...] AS <body>``. This module turns
it into view_specs_json entries so the object can be passed as it is:

- the body (everything after the ``AS`` line) becomes the entry's ``native_sql``, so it goes
  through the same read-only view-body guard as any native query;
- the view keeps the generator's leaf name, created in this tool's catalog / schema_name;
- ``todo_steps`` are carried over to the result;
- an entry with an ``error`` or without DDL is reported, not deployed;
- a row filter is never taken from the DDL: the tool's ``row_filters`` set it. A DDL that
  carries one while ``row_filters`` has none for that table is refused, so a view is never
  created without the filter the generator meant it to have.
"""

from __future__ import annotations

import re
from collections.abc import Callable
from dataclasses import dataclass, field

from src.services.tools.ucmv_source_layer_utils.inputs import load_json
from src.services.tools.ucmv_source_layer_utils.names import is_uc_fqn

_AS_LINE = re.compile(r"^\s*AS\s*$", re.MULTILINE | re.IGNORECASE)
_VIEW_NAME = re.compile(
    r"CREATE\s+(?:OR\s+REPLACE\s+)?(?:MATERIALIZED\s+)?VIEW\s+(\S+)", re.IGNORECASE
)


@dataclass
class DdlEntries:
    """view_specs_json entries, and per table why a DDL entry was not taken."""

    entries: list[dict[str, object]] = field(default_factory=list)
    errors: dict[str, dict[str, object]] = field(default_factory=dict)


def _ddl_map(raw: object) -> dict[str, object] | None:
    value = load_json(raw, "source_layer_ddl")
    if value is None:
        return None
    if isinstance(value, dict) and isinstance(value.get("source_layer_ddl"), dict):
        value = value["source_layer_ddl"]  # the generator's whole result object
    if not isinstance(value, dict) or not all(
        isinstance(v, dict) for v in value.values()
    ):
        raise ValueError(
            'source_layer_ddl must be a JSON object {"PBI table": {"ddl", "error", '
            '"todo_steps"}}, as the UC Metric View Generator returns it'
        )
    return value


def _todo_steps(entry: dict[str, object]) -> list[str]:
    steps = entry.get("todo_steps")
    return [str(s) for s in steps] if isinstance(steps, list) else []


def entries_from_source_layer_ddl(
    raw: object,
    catalog: str,
    schema: str,
    has_row_filter: Callable[[str], bool],
) -> DdlEntries | None:
    """view_specs_json entries from ``source_layer_ddl``; None when it is not given."""
    ddl_map = _ddl_map(raw)
    if ddl_map is None:
        return None
    out = DdlEntries()
    for table, value in ddl_map.items():
        entry = dict(value) if isinstance(value, dict) else {}
        todos = _todo_steps(entry)
        ddl = str(entry.get("ddl") or "")
        reason = _refusal(str(table), entry, ddl, has_row_filter)
        if reason:
            out.errors[str(table)] = {"error": reason, "todo_steps": todos}
            continue
        header, body = _split(ddl)
        leaf = _leaf(header)
        out.entries.append(
            {
                "table": str(table),
                "native_sql": body,
                "target": f"{catalog}.{schema}.{leaf}",
                "todo_steps": todos,
            }
        )
    return out


def _split(ddl: str) -> tuple[str, str]:
    match = _AS_LINE.search(ddl)
    if not match:
        return ddl, ""
    return ddl[: match.start()], ddl[match.end() :].strip().rstrip(";").strip()


def _leaf(header: str) -> str:
    match = _VIEW_NAME.search(header)
    if not match:
        return ""
    return match.group(1).rsplit(".", 1)[-1].strip("`")


def _refusal(
    table: str,
    entry: dict[str, object],
    ddl: str,
    has_row_filter: Callable[[str], bool],
) -> str:
    if entry.get("error"):
        return f"the generator could not emit this view: {entry['error']}"
    if not ddl.strip():
        return "the generator emitted no DDL for this table"
    header, body = _split(ddl)
    if not body:
        return "the DDL has no 'AS' line before the view body"
    if not is_uc_fqn(f"c.s.{_leaf(header)}"):
        return "the DDL names no usable view"
    if "ROW FILTER" in header.upper() and not has_row_filter(table):
        return (
            "the generator's DDL sets a row filter; configure row_filters for this "
            "table so the view is created with it"
        )
    return ""
