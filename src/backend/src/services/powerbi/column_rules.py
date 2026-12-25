"""Column-level derivations for the pipeline config.

Split out of ``pipeline_config.py``: DAX-to-schema column overrides, column display names and
synonyms, M-Query rename aliases, parameter defaults, name prefixes, dimension exclusions and
period/date dimensions. Loaded standalone too (see ``pipeline_config``), so the sibling imports
mirror its two branches.
"""

from __future__ import annotations

import re
from collections import defaultdict

if __package__:
    from .pbi_shared import _humanize
    from .relationship_config import to_snake_case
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

    _pbi_shared_mod = _load_sibling("kasal_pbi_shared_cli", "pbi_shared.py")
    _humanize = _pbi_shared_mod._humanize
    _relationship_mod = _load_sibling(
        "kasal_relationship_config_cli", "relationship_config.py"
    )
    to_snake_case = _relationship_mod.to_snake_case

_DAX_COLUMN_REF = re.compile(r"'?(\w[\w\s]*?)'?\[(\w+)\]")

# Column-name fragments → synonyms. The first rule with a fragment found in the snake name wins.
_COLUMN_SYNONYM_RULES: tuple[tuple[tuple[str, ...], tuple[str, ...]], ...] = (
    (("comp_code",), ("company", "entity code")),
    (("fiscper", "fiscal_period"), ("period", "fiscal year period")),
    (("plant",), ("production site", "factory")),
    (("region",), ("geographic region", "area", "territory")),
    (("country",), ("nation", "geography")),
    (("version",), ("plan version", "data version", "scenario")),
)

_PERIOD_KEYWORDS = frozenset(
    {
        "date",
        "period",
        "fiscper",
        "fiscal",
        "month",
        "year",
        "quarter",
        "day",
        "time",
        "week",
    }
)
_DATE_TYPES = frozenset({"datetime", "date", "dateTime", "DateTime"})
_INT_TYPES = frozenset({"int64", "int32", "integer", "Int64", "int", "long", "whole"})

# Pure ETL / plumbing columns that are never business dimensions. Demoted from
# the emitted dimension list (conservative curation). Matched on the snake name
# with underscores stripped (so "obj_vers"/"ObjVers"/"objvers" all collapse to
# "objvers"), so real business columns are never caught. Extend deliberately.
_ETL_PLUMBING_COLUMNS = frozenset(
    {
        "objvers",
        "logsys",
        "processrunid",
        "yearcard",
        "pastflag",
        "recordmode",
        "aedat",
        "aezet",
        "erdat",
        "erzet",
        "loadtime",
        "etlloaddate",
        "etltimestamp",
        "dwloaddate",
        "sourcesystem",
        "batchid",
        "runid",
        "loadedat",
    }
)


def _table_column_index(admin_tables: dict[str, dict]) -> dict[str, set[str]]:
    """``{table_name: {snake_col, original_col, ...}}`` over the admin scan's tables."""
    table_columns: dict[str, set[str]] = {}
    for tbl_name, tbl_info in admin_tables.items():
        cols: set[str] = set()
        for col in tbl_info.get("columns", []):
            cols.add(to_snake_case(col["name"]))
            cols.add(col["name"])
        table_columns[tbl_name] = cols
    return table_columns


def _match_admin_table(tbl_ref: str, admin_tables: dict[str, dict]) -> str:
    """The admin table a DAX table reference names (exact, or spaces read as underscores), or ''."""
    for tbl_name in admin_tables:
        if tbl_name == tbl_ref or tbl_name.replace(" ", "_") == tbl_ref.replace(
            " ", "_"
        ):
            return tbl_name
    return ""


def derive_column_overrides(
    measures: list[dict],
    admin_tables: dict[str, dict],
) -> dict[str, str]:
    """Detect mismatches between DAX Table[Column] references and admin schema."""
    overrides: dict[str, str] = {}
    table_columns = _table_column_index(admin_tables)

    for m in measures:
        dax = m.get("expression", "") or ""
        if not dax:
            continue
        for ref_match in _DAX_COLUMN_REF.finditer(dax):
            target_table = _match_admin_table(ref_match.group(1).strip(), admin_tables)
            if not target_table:
                continue

            sql_cols = table_columns.get(target_table, set())
            if not sql_cols:
                continue

            dax_col = ref_match.group(2)
            dax_col_snake = to_snake_case(dax_col)
            if dax_col_snake not in sql_cols and dax_col not in sql_cols:
                # Sorted so the choice does not depend on the hash seed when several
                # admin columns differ only by case.
                for sql_col in sorted(sql_cols):
                    if sql_col.lower() == dax_col_snake.lower():
                        overrides[f"{target_table}.{dax_col}"] = sql_col
                        break

    return overrides


def _column_synonyms(snake: str) -> list[str]:
    """Synonyms for a column from its name fragments (first matching rule wins)."""
    for fragments, synonyms in _COLUMN_SYNONYM_RULES:
        if any(fragment in snake for fragment in fragments):
            return list(synonyms)
    return []


def derive_column_metadata(admin_tables: dict[str, dict]) -> dict[str, dict]:
    """Column names → display_name + synonyms heuristics."""
    metadata: dict[str, dict] = {}

    # Collect all column names across tables
    all_columns: set[str] = set()
    for tbl in admin_tables.values():
        for col in tbl.get("columns", []):
            all_columns.add(col["name"])

    for col_name in sorted(all_columns):
        snake = to_snake_case(col_name)
        if snake not in metadata:
            metadata[snake] = {
                "display_name": _humanize(snake),
                "synonyms": _column_synonyms(snake),
            }

    return metadata


def derive_column_alias_map(admin_tables: dict[str, dict]) -> dict[str, str]:
    """Parse M-Query Table.RenameColumns steps for column renames."""
    alias_map: dict[str, str] = {}

    rename_re = re.compile(
        r"Table\.RenameColumns\s*\([^,]+,\s*\{([^}]+)\}",
        re.IGNORECASE | re.DOTALL,
    )
    pair_re = re.compile(r'\{"([^"]+)"\s*,\s*"([^"]+)"\}')

    for tbl in admin_tables.values():
        mquery = tbl.get("mquery_expression", "") or ""
        for rm in rename_re.finditer(mquery):
            pairs_str = rm.group(1)
            for pm in pair_re.finditer(pairs_str):
                old_name = pm.group(1)
                new_name = pm.group(2)
                if old_name != new_name:
                    alias_map[to_snake_case(new_name)] = to_snake_case(old_name)

    return alias_map


def derive_parameter_defaults(admin_tables: dict[str, dict]) -> dict[str, str]:
    """Extract ${Param} and #"Param" from M-Query expressions."""
    params: dict[str, str] = {}

    param_patterns = [
        re.compile(r"\$\{(\w+)\}"),
        re.compile(r'#"(\w+)"'),
        re.compile(r":(\w+(?:Filter|Version|Range))\b"),
    ]

    for tbl in admin_tables.values():
        mquery = tbl.get("mquery_expression", "") or ""
        for pat in param_patterns:
            for pm in pat.finditer(mquery):
                param_name = pm.group(1)
                if param_name not in params:
                    params[param_name] = "TODO: set default value"

    return params


def derive_name_prefixes(admin_tables: dict[str, dict]) -> list[str]:
    """Detect common column prefixes across tables → prefixes_to_strip."""
    prefix_counts: dict[str, int] = defaultdict(int)

    for tbl in admin_tables.values():
        for col in tbl.get("columns", []):
            name = to_snake_case(col["name"])
            # Check common prefixes
            for prefix in (
                "bic_",
                "khr",
                "kco",
                "kpe",
                "kfx",
                "kbi",
                "zz_",
                "xx_",
                "bw_",
            ):
                if name.startswith(prefix):
                    prefix_counts[prefix] += 1
                    break

    # Only keep prefixes that appear in >=3 columns
    return sorted(p for p, c in prefix_counts.items() if c >= 3)


def _is_etl_plumbing(snake_name: str) -> bool:
    """True when a snake-cased column name is pure ETL plumbing (underscore-
    insensitive match against _ETL_PLUMBING_COLUMNS)."""
    return snake_name.replace("_", "") in _ETL_PLUMBING_COLUMNS


def derive_dimension_exclusions(admin_tables: dict[str, dict]) -> dict[str, list[str]]:
    """Hidden + pure-ETL columns per table → dimension_exclusions.

    Two sources: (1) columns PBI marks isHidden, (2) a conservative allow-list of
    ETL plumbing columns (objvers, logsys, process_run_id, …) that are never
    business dimensions. Matched by snake-cased name so real business columns are
    never demoted.
    """
    exclusions: dict[str, list[str]] = {}

    for tbl_name, tbl in admin_tables.items():
        excluded = []
        for col in tbl.get("columns", []):
            snake = to_snake_case(col["name"])
            if col.get("isHidden", False) or _is_etl_plumbing(snake):
                excluded.append(snake)
        if excluded:
            # de-dup while preserving order
            exclusions[tbl_name] = list(dict.fromkeys(excluded))

    return exclusions


def _is_period_column(snake: str, dtype: str) -> bool:
    """A column is a period/date dimension by its name keywords or its date-like type."""
    name_hit = any(kw in snake.lower() for kw in _PERIOD_KEYWORDS)
    return name_hit or dtype in _DATE_TYPES


def _period_priority(col: str) -> int:
    """Sort key for period columns: fiscper first, then fiscal period, then date, then others."""
    if "fiscper" in col:
        return 0
    if "fiscal" in col and "period" in col:
        return 1
    if "date" in col:
        return 2
    return 3


def derive_period_dims(
    admin_tables: dict[str, dict],
) -> tuple[list[str], list[str]]:
    """Date/period columns → (period_dim_priority, int_period_dims)."""
    period_cols: list[str] = []
    int_period_cols: list[str] = []

    seen: set[str] = set()
    for tbl in admin_tables.values():
        for col in tbl.get("columns", []):
            snake = to_snake_case(col["name"])
            if snake in seen:
                continue

            dtype = col.get("dataType", "")
            if _is_period_column(snake, dtype):
                period_cols.append(snake)
                seen.add(snake)
                if dtype in _INT_TYPES:
                    int_period_cols.append(snake)

    # Sort by priority heuristic: fiscper first, then date, then others
    period_cols.sort(key=_period_priority)
    int_period_cols.sort(key=_period_priority)

    return period_cols, int_period_cols
