"""Read a semantic model's TMDL parts into the admin-scan table and expression shapes.

Split out of ``pipeline_config.py``, which keeps the TMDL fetch (``fetch_tmdl``). The parsers here
return the SAME shapes as ``admin_parse``, so ``build_config`` consumes either source identically.
Loaded standalone too (see ``pipeline_config``), so the sibling import mirrors its two branches.
"""

from __future__ import annotations

import base64
import contextlib
import re

if __package__:
    from .tmdl_text import (
        indent_width,
        read_expression,
        shared_expressions,
        unquote_name,
    )
else:
    import importlib.util as _ilu
    from pathlib import Path as _Path
    from types import ModuleType

    def _load_sibling(_mod_name: str, _filename: str) -> ModuleType:
        _spec = _ilu.spec_from_file_location(
            _mod_name, _Path(__file__).resolve().parent / _filename
        )
        if _spec is None or _spec.loader is None:
            raise ImportError(_filename)
        _mod = _ilu.module_from_spec(_spec)
        _spec.loader.exec_module(_mod)
        return _mod

    _tmdl_text_mod = _load_sibling("kasal_tmdl_text_cli", "tmdl_text.py")
    indent_width = _tmdl_text_mod.indent_width
    read_expression = _tmdl_text_mod.read_expression
    shared_expressions = _tmdl_text_mod.shared_expressions
    unquote_name = _tmdl_text_mod.unquote_name

_TMDL_MEASURE = re.compile(
    r"^([ \t]*)(?:measure|calculationItem)\s+('(?:[^']|'')+'|[^\s=']+)\s*=[ \t]*(.*)$"
)


def parse_tmdl_to_admin_tables(
    tmdl_parts: list[dict], dataset_id: str | None = None
) -> dict[str, dict]:
    """Parse TMDL parts into the SAME shape as :func:`admin_parse.parse_admin_tables`.

    Returns ``{table_name: {columns: [...], mquery_expression: "...",
    measures: [...]}}`` so ``build_config`` consumes it identically to admin-scan
    output. ``dataset_id`` is accepted for signature parity; TMDL is already
    scoped to one model so it is not used to filter.
    """
    tables: dict[str, dict] = {}
    for part in tmdl_parts or []:
        path = part.get("path", "")
        payload = part.get("payload", "")
        if not path.startswith("definition/tables/") or not path.endswith(".tmdl"):
            continue
        with contextlib.suppress(Exception):  # a malformed table block is skipped
            parsed = _parse_table_part(payload)
            if parsed is not None:
                tables[parsed[0]] = parsed[1]
    return tables


def _parse_table_part(payload: str) -> tuple[str, dict] | None:
    """``(table_name, entry)`` of one ``definition/tables/*.tmdl`` part, or None to skip it."""
    content = base64.b64decode(payload).decode("utf-8")
    tmatch = re.match(r"table\s+(?:'([^']+)'|(\w+))", content.strip())
    if not tmatch:
        return None
    table_name = tmatch.group(1) or tmatch.group(2)
    if "LocalDateTable" in table_name or "DateTableTemplate" in table_name:
        return None

    columns = [
        {
            "name": cmatch.group(1) or cmatch.group(2),
            "dataType": "",
            "isHidden": False,
        }
        for cmatch in re.finditer(
            r"column\s+(?:'([^']+)'|(\w+))", content, re.MULTILINE
        )
    ]
    entry = {
        "columns": columns,
        "mquery_expression": _partition_source(content),
        "measures": _tmdl_measures(content),
    }
    return table_name, entry


def _partition_source(content: str) -> str:
    """The partition source: ``source =`` then the M, read as TMDL writes an
    expression (indented below it, or between three backticks)."""
    smatch = re.search(r"^([ \t]*)source\s*=[ \t]*(.*)$", content, re.MULTILINE)
    if not smatch:
        return ""
    after = content[smatch.end() :].split("\n")[1:]
    source_expr, _ = read_expression(
        after, 0, smatch.group(2), indent_width(smatch.group(1))
    )
    return source_expr.strip()


def _tmdl_measures(content: str) -> list[dict[str, str]]:
    """``[{name, expression}]`` of a table's measures and calculation items (``tmdl_text``)."""
    lines = content.replace("\r\n", "\n").split("\n")
    found: list[dict[str, str]] = []
    i = 0
    while i < len(lines):
        match = _TMDL_MEASURE.match(lines[i])
        i += 1
        if match:
            expr, i = read_expression(
                lines, i, match.group(3), indent_width(match.group(1))
            )
            found.append(
                {"name": unquote_name(match.group(2)), "expression": expr.strip()}
            )
    return found


def parse_tmdl_expressions(tmdl_parts: list[dict] | None) -> dict[str, str]:
    """Fabric TMDL equivalent of ``parse_admin_expressions``: ``{name: M}`` of the model's
    shared queries and parameters, from ``definition/expressions.tmdl`` (or a
    ``definition/expressions/`` folder). The M is read as TMDL writes an expression
    (``tmdl_text``): without the three-backtick delimiters and the TMDL indentation.
    """
    expressions: dict[str, str] = {}
    for part in tmdl_parts or []:
        path = part.get("path", "")
        if not (
            path == "definition/expressions.tmdl"
            or path.startswith("definition/expressions/")
        ):
            continue
        try:
            content = base64.b64decode(part.get("payload", "")).decode("utf-8")
        except ValueError:  # not base64 or not UTF-8: nothing to read from this part
            content = ""
        expressions.update(shared_expressions(content))
    return expressions
