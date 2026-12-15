"""The join configuration derived from a Power BI model's relationships.

``join_key_map``, ``enrichment_joins`` and ``dim_alias_map`` of the pipeline config, and the
snake_case naming they (and the rest of ``pipeline_config``) use. Split out of
``pipeline_config.py``, which re-exports every name, so call sites are unchanged.

Self-contained (no sibling import): ``pipeline_config`` is also loaded standalone, by file
path, and loads this module the same way.
"""

from __future__ import annotations

import re
from collections import defaultdict


def to_snake_case(name: str) -> str:
    """Convert PascalCase/camelCase/mixed to snake_case.

    A literal ``%`` becomes ``_pct`` (matching ``metric_view_utils/utils.py``'s
    own ``to_snake_case``, which every REGULARLY-translated measure name
    already goes through) — otherwise it survives verbatim into a YAML
    ``name:`` field, where an unquoted ``%`` is a directive indicator and
    breaks the parser. Previously invisible here because every switch/custom-
    function-resolved measure name reaching YAML emission was still a TODO
    skeleton; confirmed live once `custom_function_resolution.py` started
    emitting real ``%``-suffixed KPI names (e.g. "Order Accuracy %").
    """
    s = re.sub(r"%", "_pct", name)
    s = re.sub(r"([A-Z]+)([A-Z][a-z])", r"\1_\2", s)
    s = re.sub(r"([a-z\d])([A-Z])", r"\1_\2", s)
    s = re.sub(r"[\s\-]+", "_", s)
    return s.lower().strip("_")


def derive_join_key_map(
    relationships: list[dict],
    admin_tables: dict[str, dict],
) -> dict[str, dict]:
    """Relationships → join_key_map config.

    Each dim table gets: alias, join_key, dim_columns (from admin scan).
    One-to-many: "many" side is fact, "one" side is dim.
    """
    join_key_map: dict[str, dict] = {}

    for rel in relationships:
        if not rel.get("is_active"):
            continue

        # Determine which side is dim (One) and which is fact (Many)
        from_card = str(rel.get("from_cardinality", "")).lower()
        to_card = str(rel.get("to_cardinality", "")).lower()

        if "one" in from_card and "many" in to_card:
            dim_table = rel["from_table"]
            dim_col = rel["from_column"]
            fact_col = rel["to_column"]
        elif "many" in from_card and "one" in to_card:
            dim_table = rel["to_table"]
            dim_col = rel["to_column"]
            fact_col = rel["from_column"]
        else:
            # many-to-many or one-to-one — skip for join_key_map
            continue

        if dim_table in join_key_map:
            continue  # first relationship wins

        alias = to_snake_case(dim_table)
        # Strip common prefixes for alias
        for prefix in ("c_dim_", "dim_", "c_"):
            if alias.startswith(prefix):
                alias = "dim_" + alias[len(prefix) :]
                break
        else:
            if not alias.startswith("dim_"):
                alias = "dim_" + alias

        entry: dict[str, object] = {
            "alias": alias,
            "join_key": to_snake_case(fact_col),
        }

        snake_dim_col = to_snake_case(dim_col)
        if snake_dim_col != entry["join_key"]:
            entry["dim_key"] = snake_dim_col

        # Enrich with dim_columns from admin scan
        dim_cols = _get_dim_columns(dim_table, admin_tables)
        entry["dim_columns"] = dim_cols

        join_key_map[dim_table] = entry

    return join_key_map


def _get_dim_columns(table_name: str, admin_tables: dict[str, dict]) -> list[str]:
    """Get non-hidden column names from admin scan for a dim table.

    A leading underscore is part of the column's name (Auto Loader's ``_rescued_data``) and is
    kept: ``rescued_data`` is a column no table has."""
    tbl = admin_tables.get(table_name, {})
    columns = tbl.get("columns", [])
    result = []
    for col in columns:
        if col.get("isHidden", False):
            continue
        raw = str(col.get("name", "") or "")
        name = to_snake_case(raw)
        lead = len(raw) - len(raw.lstrip("_"))
        if name and lead:
            name = "_" * lead + name
        if name:
            result.append(name)
    return result


def derive_enrichment_joins(
    relationships: list[dict],
    admin_tables: dict[str, dict],
) -> dict[str, list[dict]]:
    """Relationships → enrichment_joins config.

    Groups one-to-many joins by fact table.
    """
    joins: dict[str, list[dict]] = defaultdict(list)

    for rel in relationships:
        if not rel.get("is_active"):
            continue

        from_card = str(rel.get("from_cardinality", "")).lower()
        to_card = str(rel.get("to_cardinality", "")).lower()

        if "one" in from_card and "many" in to_card:
            dim_table = rel["from_table"]
            fact_table = rel["to_table"]
            dim_col = rel["from_column"]
            fact_col = rel["to_column"]
        elif "many" in from_card and "one" in to_card:
            dim_table = rel["to_table"]
            fact_table = rel["from_table"]
            dim_col = rel["to_column"]
            fact_col = rel["from_column"]
        else:
            continue

        alias = to_snake_case(dim_table)
        for prefix in ("c_dim_", "dim_", "c_"):
            if alias.startswith(prefix):
                alias = "dim_" + alias[len(prefix) :]
                break
        else:
            if not alias.startswith("dim_"):
                alias = "dim_" + alias

        dim_cols = _get_dim_columns(dim_table, admin_tables)

        join_entry = {
            "name": alias,
            "source": f"{{catalog}}.{{schema}}.{to_snake_case(dim_table)}",
            "join_on": (
                f"source.{to_snake_case(fact_col)} = "
                f"{alias}.{to_snake_case(dim_col)}"
            ),
            "dim_columns": dim_cols,
        }
        joins[fact_table].append(join_entry)

    return dict(joins)


def derive_dim_alias_map(relationships: list[dict]) -> dict[str, str]:
    """Dim table name → lowercase alias convention."""
    alias_map: dict[str, str] = {}
    for rel in relationships:
        if not rel.get("is_active"):
            continue

        from_card = str(rel.get("from_cardinality", "")).lower()
        to_card = str(rel.get("to_cardinality", "")).lower()

        if "one" in from_card:
            dim_table = rel["from_table"]
        elif "one" in to_card:
            dim_table = rel["to_table"]
        else:
            continue

        if dim_table not in alias_map:
            alias = to_snake_case(dim_table)
            for prefix in ("c_dim_", "dim_", "c_"):
                if alias.startswith(prefix):
                    alias = "dim_" + alias[len(prefix) :]
                    break
            else:
                if not alias.startswith("dim_"):
                    alias = "dim_" + alias
            alias_map[dim_table] = alias

    return alias_map
