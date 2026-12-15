"""A warning for each join whose two key columns differ in type: a number and a text.

A fact can store a code as a number (``572``) where its dimension stores the same code as text,
zero-padded (``0572``). Joined as they are, the two match nothing and every dimension of that
join is NULL, with no error. Normalising the keys is not done here (a key the view may
rewrite is a decision of its own); this only reports the join, so the answer says so:

* with the real column types of the source views (``source_columns_json`` with ``type``), a
  join whose key is numeric on one side and text on the other;
* without them, a join key that the table's Power Query converts to text or to a whole number
  (``type_changes``): the view reads the physical column, so the conversion that made the two
  keys match in Power BI is not applied.

A key the ON clause already converts (``LPAD``, ``CAST``) is not reported. Pure functions over
the emitted YAML: no I/O.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterable, Mapping

import yaml

from .reconciliation_gate import reconciliation_note

_EQUALITY = re.compile(
    r"^\s*`?source`?\.`?(\w+)`?\s*=\s*`?(\w+)`?\.`?(\w+)`?\s*$", re.IGNORECASE
)
_NUMERIC = re.compile(
    r"^(?:tinyint|smallint|int|integer|bigint|long|short|byte|decimal|numeric|double|float"
    r"|real)\b",
    re.IGNORECASE,
)
_TEXT = re.compile(r"^(?:string|varchar|char)\b", re.IGNORECASE)
_PQ_KEY_TYPE = re.compile(
    r"\b(?:Text\.Type|type\s+text|Int(?:8|16|32|64)\.Type)\b", re.IGNORECASE
)


def _kind(data_type: str) -> str:
    if _NUMERIC.match(data_type or ""):
        return "number"
    if _TEXT.match(data_type or ""):
        return "text"
    return ""


def column_types(raw: object) -> dict[str, dict[str, str]]:
    """``{table key: {column (lower case): type}}`` from ``source_columns_json``; only the
    columns that carry a type."""
    if isinstance(raw, str):
        try:
            raw = json.loads(raw) if raw.strip() else {}
        except json.JSONDecodeError:
            return {}
    out: dict[str, dict[str, str]] = {}
    for key, columns in (raw if isinstance(raw, Mapping) else {}).items():
        for column in columns if isinstance(columns, list) else []:
            if (
                isinstance(column, Mapping)
                and column.get("name")
                and column.get("type")
            ):
                out.setdefault(str(key), {})[str(column["name"]).lower()] = str(
                    column["type"]
                )
    return out


def _converted_keys(type_changes: Iterable[str]) -> dict[str, str]:
    """``{column (lower case): its Power Query type}`` for the conversions a key can lose."""
    out: dict[str, str] = {}
    for note in type_changes or ():
        column, _, rest = str(note).partition(" -> ")
        found = _PQ_KEY_TYPE.search(rest)
        if column and found:
            out[column.strip().lower()] = found.group(0)
    return out


def _joins(yaml_text: str) -> list[Mapping[str, object]]:
    try:
        doc = yaml.safe_load(yaml_text or "")
    except yaml.YAMLError:
        return []
    joins = doc.get("joins") if isinstance(doc, Mapping) else None
    return (
        [j for j in joins if isinstance(j, Mapping)] if isinstance(joins, list) else []
    )


def join_key_type_warnings(
    yaml_output: Mapping[str, str],
    join_key_map: Mapping[str, object],
    types: Mapping[str, Mapping[str, str]],
    type_changes: Mapping[str, Iterable[str]],
) -> list[dict[str, str]]:
    """One entry per join whose keys may not match by type: ``{view, join, keys, reason}``.

    ``yaml_output``: the emitted YAML by PBI table key; ``join_key_map``: the config's, to name
    the joined PBI table of each alias; ``types``: :func:`column_types`; ``type_changes``: the
    Power Query conversions per PBI table."""
    dims = {
        str(v.get("alias")): str(k)
        for k, v in join_key_map.items()
        if isinstance(v, Mapping) and v.get("alias")
    }
    found: list[dict[str, str]] = []
    for fact, text in yaml_output.items():
        for join in _joins(text):
            alias = str(join.get("name") or "")
            match = _EQUALITY.match(str(join.get("on") or ""))
            if match is None or match.group(2) != alias:
                continue
            fk, pk = match.group(1).lower(), match.group(3).lower()
            dim = dims.get(alias, "")
            keys = f"source.{fk} = {alias}.{pk}"
            fact_type = (types.get(fact) or {}).get(fk, "")
            dim_type = (types.get(dim) or {}).get(pk, "")
            kinds = {_kind(fact_type), _kind(dim_type)}
            if kinds == {"number", "text"}:
                reason = (
                    f"source.{fk} is {fact_type} and {alias}.{pk} is {dim_type}: a number "
                    "and a text code do not match (572 and 0572), so the join can find no "
                    "row and its dimensions are NULL"
                )
            else:
                converted = {
                    **{
                        f"source.{c}": t
                        for c, t in _converted_keys(
                            type_changes.get(fact) or ()
                        ).items()
                        if c == fk
                    },
                    **{
                        f"{alias}.{c}": t
                        for c, t in _converted_keys(type_changes.get(dim) or ()).items()
                        if c == pk
                    },
                }
                if fact_type and dim_type or not converted:
                    continue
                named = ", ".join(f"{c} to {t}" for c, t in sorted(converted.items()))
                reason = (
                    f"Power Query converts {named} and the view reads the physical column, "
                    "so the two keys may differ in type (a number and a zero-padded text "
                    "match nothing); check the key types"
                )
            found.append({"view": fact, "join": alias, "keys": keys, "reason": reason})
    return found


def answer_notes(
    recon_skipped: str | None, pipeline: object, source_columns_raw: object
) -> dict[str, object]:
    """The generator answer's ``reconciliation_skipped`` and ``warnings`` keys.

    ``reconciliation_note`` gives the first, and a warning when the loop did not run; the joins
    of :func:`join_key_type_warnings` over the pipeline's emitted YAML add a warning and are
    recorded under the pipeline's ``limitations`` as ``join_key_type_mismatches``."""
    note = reconciliation_note(recon_skipped)
    config = getattr(pipeline, "config", None) or {}
    jkm = config.get("join_key_map") if isinstance(config, Mapping) else None
    tables = getattr(pipeline, "mquery_tables", None) or {}
    found = join_key_type_warnings(
        getattr(pipeline, "emitted_yaml", None) or {},
        jkm if isinstance(jkm, Mapping) else {},
        column_types(source_columns_raw),
        {
            str(k): list(getattr(v, "type_changes", None) or [])
            for k, v in tables.items()
        },
    )
    if not found:
        return note
    limitations = getattr(pipeline, "_limitations", None)
    if isinstance(limitations, dict):
        limitations["join_key_type_mismatches"] = found
    warnings = note.get("warnings")
    note["warnings"] = [
        *(warnings if isinstance(warnings, list) else []),
        warning_text(found),
    ]
    return note


def warning_text(found: list[dict[str, str]]) -> str:
    """One line for the answer's ``warnings``; "" when nothing was found."""
    if not found:
        return ""
    shown = "; ".join(f"{f['view']}/{f['join']} ({f['keys']})" for f in found[:5])
    more = f" and {len(found) - 5} more" if len(found) > 5 else ""
    return (
        f"join keys of different types: {len(found)} join(s) may match no row ({shown}"
        f"{more}); the keys are joined as they are — see limitations.join_key_type_mismatches"
    )
