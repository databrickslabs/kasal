"""How a KPI's filter conditions become the WHERE terms of a generated query.

A condition may name variables (``$var_region`` or ``$region``) and filter
groups from the definition, and ``$query_filter`` stands for every filter in the
definition's ``query_filter`` group. Values are written as literals of the
target dialect.
"""

from __future__ import annotations

import logging
from typing import Dict, List, Mapping, Optional

from ..models import SQLDefinition, SQLDialect
from .sql_literals import string_literal, substitute

logger = logging.getLogger(__name__)

QUERY_FILTER = "$query_filter"


def expand_filter_groups(
    groups: Optional[Mapping[str, object]],
) -> Dict[str, object]:
    """The definition's filters as one name -> condition map.

    A group that is a mapping contributes each of its filters; any other value
    is a single filter named after its group.
    """
    expanded: Dict[str, object] = {}
    for group_name, group in (groups or {}).items():
        if isinstance(group, dict):
            expanded.update(group)
        else:
            expanded[group_name] = str(group)
    return expanded


def _replacement(value: object, dialect: SQLDialect) -> str:
    """``value`` as SQL text: a list is an IN tuple, a number is bare."""
    if isinstance(value, list):
        return "(" + ", ".join(string_literal(v, dialect) for v in value) + ")"
    if isinstance(value, (int, float)):
        return str(value)
    return string_literal(value, dialect)


def substitute_filter_variables(
    condition: str,
    variables: Optional[Mapping[str, object]],
    expanded_filters: Optional[Mapping[str, object]],
    dialect: SQLDialect,
) -> str:
    """``condition`` with each ``$var_<name>`` and ``$<name>`` replaced.

    A filter group of the same name as a variable wins over the variable.
    """
    substitutions: Dict[str, object] = {
        **(variables or {}),
        **(expanded_filters or {}),
    }
    result = condition
    for name, value in substitutions.items():
        replacement = _replacement(value, dialect)
        for pattern in (f"\\$var_{name}", f"\\${name}"):
            result = substitute(pattern, replacement, result)
    logger.debug("Filter %r became %r", condition, result)
    return result


def _query_filters(groups: Mapping[str, object]) -> List[str]:
    """The conditions ``$query_filter`` stands for: the group's text filters,
    or the group itself when it is one condition (as ``expand_filter_groups``
    reads a scalar group)."""
    group = groups.get("query_filter")
    if isinstance(group, Mapping):
        return [v for v in group.values() if isinstance(v, str)]
    return [group] if isinstance(group, str) else []


def _conditions(filters: List[str], groups: Mapping[str, object]) -> List[str]:
    """The conditions to substitute, with ``$query_filter`` expanded."""
    out: List[str] = []
    for condition in filters:
        if condition == QUERY_FILTER:
            out.extend(_query_filters(groups))
        elif condition:
            out.append(condition)
    return out


def process_filters(
    filters: List[str], sql_definition: SQLDefinition, dialect: SQLDialect
) -> List[str]:
    """The definition's WHERE terms: substituted, empties dropped, each once in order."""
    groups = getattr(sql_definition, "filters", None) or {}
    variables = sql_definition.default_variables or {}
    expanded = expand_filter_groups(groups)
    unique: Dict[str, None] = {}
    for condition in _conditions(filters, groups):
        term = substitute_filter_variables(condition, variables, expanded, dialect)
        if term:
            unique.setdefault(term, None)
    return list(unique)
