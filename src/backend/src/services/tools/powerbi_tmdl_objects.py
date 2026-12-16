"""Field parameters, calculation groups and measures read from Fabric TMDL parts.

Pure parsing for ``PowerBIFieldParametersCalculationGroupsTool``. Every expression
(a partition ``source``, a ``calculationItem``, a ``measure``) is read with
``tmdl_text.read_expression``, so the three-backtick delimiters TMDL writes around
a multi-line expression are not part of the text. The regexes this replaced kept
them: a field parameter whose ``source = ```` was missed entirely, and every
fenced calculation item came out wrapped in a second fence.
"""

from __future__ import annotations

import base64
import logging
import re
from typing import Dict, Iterator, List, Mapping, Optional, Sequence, Tuple

from src.services.powerbi.tmdl_text import indent_width, read_expression, unquote_name

logger = logging.getLogger(__name__)

_NAME = r"('(?:[^']|'')+'|[^\s=']+)"
_TABLE = re.compile(r"^\s*table\s+" + _NAME)
_MEASURE = re.compile(r"^([ \t]*)measure\s+" + _NAME + r"\s*=[ \t]*(.*)$")
_CALC_ITEM = re.compile(r"^([ \t]*)calculationItem\s+" + _NAME + r"\s*=[ \t]*(.*)$")
_PARTITION = re.compile(r"^([ \t]*)partition\s+" + _NAME + r"\s*=\s*calculated\b")
_SOURCE = re.compile(r"^([ \t]*)source\s*=[ \t]*(.*)$")
_PRECEDENCE = re.compile(r"precedence:\s*(\d+)")
# ("Label", NAMEOF('table'[column]), ordinal) -- the table may be unquoted
_FIELD_ITEM = re.compile(
    r'\(\s*"((?:[^"]|"")+)"\s*,\s*NAMEOF\s*\(\s*(?:\'((?:[^\']|\'\')+)\'|([\w.]+))'
    r"\s*\[([^\]]+)\]\s*\)\s*,\s*(\d+)\s*\)",
    re.IGNORECASE,
)

TmdlParts = Sequence[Mapping[str, object]]
TmdlObject = Dict[str, object]


def _tables(tmdl_parts: TmdlParts) -> Iterator[Tuple[str, str, List[str]]]:
    """``(table name, content, lines)`` of every table part that decodes."""
    for part in tmdl_parts:
        path = str(part.get("path", ""))
        if not path.startswith("definition/tables/") or not path.endswith(".tmdl"):
            continue
        try:
            content = base64.b64decode(str(part.get("payload", ""))).decode("utf-8")
        except Exception as e:  # noqa: BLE001 - one bad part must not stop the rest
            logger.warning("Could not decode %s: %s", path, e)
            continue
        lines = content.replace("\r\n", "\n").split("\n")
        first = next((ln for ln in lines if ln.strip()), "")
        match = _TABLE.match(first)
        if match:
            yield unquote_name(match.group(1)), content, lines


def _declarations(
    lines: List[str], pattern: "re.Pattern[str]"
) -> Iterator[Tuple[str, str]]:
    """``(name, expression)`` of every ``<keyword> name = expression`` in ``lines``."""
    i = 0
    while i < len(lines):
        match = pattern.match(lines[i])
        i += 1
        if match:
            expr, i = read_expression(
                lines, i, match.group(3), indent_width(match.group(1))
            )
            yield unquote_name(match.group(2)), expr.strip()


def _calculated_partition_source(lines: List[str]) -> Optional[str]:
    """The ``source`` expression of the table's ``partition ... = calculated``."""
    for i, line in enumerate(lines):
        part = _PARTITION.match(line)
        if not part:
            continue
        depth = indent_width(part.group(1))
        for j in range(i + 1, len(lines)):
            if lines[j].strip() and indent_width(lines[j]) <= depth:
                break
            source = _SOURCE.match(lines[j])
            if source:
                expr, _ = read_expression(
                    lines, j + 1, source.group(2), indent_width(source.group(1))
                )
                return expr
    return None


def parse_field_parameters(tmdl_parts: TmdlParts) -> List[TmdlObject]:
    """Field parameter tables: a calculated partition of NAMEOF tuples."""
    found: List[TmdlObject] = []
    for table, content, lines in _tables(tmdl_parts):
        if "NAMEOF(" not in content.upper():
            continue
        source = _calculated_partition_source(lines)
        if not source:
            continue
        items = [
            {
                "label": m.group(1).replace('""', '"'),
                "source_table": (m.group(2) or m.group(3)).replace("''", "'"),
                "source_measure": m.group(4),
                "ordinal": int(m.group(5)),
            }
            for m in _FIELD_ITEM.finditer(source)
        ]
        if not items:
            continue
        measure = next(_declarations(lines, _MEASURE), None)
        found.append(
            {
                "type": "Field Parameter",
                "name": table,
                "items": sorted(items, key=lambda x: int(str(x["ordinal"]))),
                "associated_measure": measure[0] if measure else None,
                "measure_expression": measure[1] if measure else None,
                "raw_tmdl": content,
            }
        )
        logger.info("Found field parameter: %s with %d items", table, len(items))
    return found


def parse_calculation_groups(tmdl_parts: TmdlParts) -> List[TmdlObject]:
    """Calculation group tables and their items, in declaration order."""
    found: List[TmdlObject] = []
    for table, content, lines in _tables(tmdl_parts):
        if "calculationGroup" not in content:
            continue
        items = [
            {"name": name, "expression": expr, "ordinal": i}
            for i, (name, expr) in enumerate(_declarations(lines, _CALC_ITEM))
        ]
        if not items:
            continue
        precedence = _PRECEDENCE.search(content)
        found.append(
            {
                "type": "Calculation Group",
                "name": table,
                "precedence": int(precedence.group(1)) if precedence else 0,
                "items": items,
                "raw_tmdl": content,
            }
        )
        logger.info("Found calculation group: %s with %d items", table, len(items))
    return found


def parse_all_measures(tmdl_parts: TmdlParts) -> Dict[str, TmdlObject]:
    """``{measure name: {name, table, expression}}`` over every table."""
    measures: Dict[str, TmdlObject] = {}
    for table, _content, lines in _tables(tmdl_parts):
        for name, expr in _declarations(lines, _MEASURE):
            measures[name] = {"name": name, "table": table, "expression": expr}
    return measures
