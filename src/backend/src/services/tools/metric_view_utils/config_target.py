"""The target a pipeline config was generated for, and a run that writes to another one.

Config generation fills its ``{catalog}.{schema}`` placeholders with the target it was given
(``pipeline_config.build_config``): an enrichment join's ``source`` becomes
``<catalog>.<schema>.<dimension>``, the placeholder that the source layer binds to the
dimension's view in the same catalog and schema (``source_layer_binding.placeholder_join_target``).
Reusing that config for a run that writes elsewhere left every such name under the old schema:
no dimension view matched, the joins pointed at objects of the other schema, and deploy healing
dropped them, with no word that the config was the cause.

The config now records its target (``config_target``, written by config generation). When a run
writes to another catalog or schema, every name under the config's target is rewritten to the
run's (``retarget``). That is exact, not a guess: the config's target is the schema Kasal writes
its own objects to (the source-layer views and the placeholders for them), so a name there is a
Kasal-generated name; the model's warehouse tables come from the Power Query, not from this
prefix. ``known_tables`` is left alone: it lists tables a person loaded, wherever they are.

A config without the record (written before it existed) is not rewritten: its target cannot be
told from a warehouse schema of the model. When its placeholder-shaped join sources (the leaf is
the dimension's own name) all sit under one other namespace and an emitted view still joins a
name there, the run says so in its warnings, naming both targets and the joins, so they are not
lost at deploy without a reason (``unmarked_mismatch``).

Pure functions over the config; no I/O.
"""

from __future__ import annotations

import re
from collections.abc import Mapping

import yaml

from .utils import to_snake_case

TARGET_KEY = "config_target"
#: Lists a person keeps; never rewritten.
_KEEP = frozenset({TARGET_KEY, "known_tables"})


def stamp(config: dict[str, object], catalog: str, schema: str) -> dict[str, object]:
    """Record the target ``config`` was generated for (mutates and returns it)."""
    config[TARGET_KEY] = {"catalog": str(catalog), "schema": str(schema)}
    return config


def _target(config: Mapping[str, object]) -> tuple[str, str] | None:
    raw = config.get(TARGET_KEY)
    if not isinstance(raw, Mapping):
        return None
    catalog, schema = str(raw.get("catalog") or ""), str(raw.get("schema") or "")
    return (catalog, schema) if catalog and schema else None


def _prefix(catalog: str, schema: str) -> re.Pattern[str]:
    """``catalog.schema.`` in plain or back-quoted form, before a name, any case."""
    return re.compile(
        rf"(?<![\w.`]){_part(catalog)}\.{_part(schema)}\.(?=[`\w])", re.IGNORECASE
    )


def _part(name: str) -> str:
    return rf"(?:`{re.escape(name)}`|{re.escape(name)})"


def _rewrite(
    value: object, pattern: re.Pattern[str], to: str, count: list[int]
) -> object:
    if isinstance(value, str):
        new, n = pattern.subn(to, value)
        count[0] += n
        return new
    if isinstance(value, list):
        return [_rewrite(v, pattern, to, count) for v in value]
    if isinstance(value, dict):
        return {
            k: (v if k in _KEEP else _rewrite(v, pattern, to, count))
            for k, v in value.items()
        }
    return value


def _same(a: tuple[str, str], b: tuple[str, str]) -> bool:
    return a[0].lower() == b[0].lower() and a[1].lower() == b[1].lower()


def retarget(
    config: dict[str, object], catalog: str, schema: str
) -> dict[str, object] | None:
    """Rewrite the names under the config's recorded target to ``catalog.schema`` (mutates
    ``config``). Returns what was done, None when nothing was (no record, or the same target).
    """
    found = _target(config)
    if found is None or _same(found, (catalog, schema)):
        return None
    count = [0]
    pattern = _prefix(*found)
    for key in list(config):
        if key not in _KEEP:
            config[key] = _rewrite(config[key], pattern, f"{catalog}.{schema}.", count)
    config[TARGET_KEY] = {"catalog": catalog, "schema": schema}
    return {
        "from": f"{found[0]}.{found[1]}",
        "to": f"{catalog}.{schema}",
        "names_rewritten": count[0],
    }


def _namespace(name: str) -> str:
    return ".".join(p.strip().strip("`").lower() for p in name.split(".")[:2])


def _emitted_joins(yaml_by_view: Mapping[str, object]) -> list[tuple[str, str, str]]:
    """``(view, join, source)`` of every join of the emitted views."""
    out: list[tuple[str, str, str]] = []
    for view, text in (yaml_by_view or {}).items():
        try:
            spec = yaml.safe_load(str(text or "")) or {}
        except yaml.YAMLError:
            continue
        joins = spec.get("joins") if isinstance(spec, dict) else None
        out.extend(
            ((str(view), str(join.get("name")), str(join["source"])))
            for join in (joins if isinstance(joins, list) else [])
            if isinstance(join, dict) and str(join.get("source") or "").count(".") == 2
        )
    return out


def unmarked_mismatch(
    config: Mapping[str, object],
    catalog: str,
    schema: str,
    yaml_by_view: Mapping[str, object],
) -> str:
    """A warning for a config with no recorded target whose placeholder join sources (the leaf
    is the dimension's own name) sit under one namespace other than the run's, when an emitted
    view still joins a name there ("" when there is nothing to say)."""
    if _target(config) is not None:
        return ""
    jkm, enrichment = config.get("join_key_map"), config.get("enrichment_joins")
    dims = {
        to_snake_case(str(k)).lower() for k in (jkm if isinstance(jkm, Mapping) else {})
    }
    spaces: set[str] = set()
    for joins in (enrichment if isinstance(enrichment, Mapping) else {}).values():
        for join in joins if isinstance(joins, list) else []:
            source = str(join.get("source") or "") if isinstance(join, Mapping) else ""
            parts = [p.strip("`").lower() for p in source.split(".")]
            if len(parts) == 3 and parts[2] in dims:
                spaces.add(f"{parts[0]}.{parts[1]}")
    if len(spaces) != 1 or spaces == {f"{catalog}.{schema}".lower()}:
        return ""
    other = next(iter(spaces))
    stale = [
        f"{view}.{join} ({source})"
        for view, join, source in _emitted_joins(yaml_by_view)
        if _namespace(source) == other
    ]
    if not stale:
        return ""
    other_catalog, other_schema = other.split(".")
    return (
        f"config_json names its dimension join sources under {other}, but this run writes to "
        f"{catalog}.{schema}: the config was generated for another target and records none "
        f"({TARGET_KEY}). These joins read the other target and will not deploy here: "
        f"{', '.join(stale[:10])}. Regenerate the config for this target, or add "
        f'"{TARGET_KEY}": {{"catalog": "{other_catalog}", "schema": "{other_schema}"}} to it '
        "so its names are rewritten."
    )


def add_notes(
    output: dict[str, object],
    retargeted: Mapping[str, object] | None,
    config: Mapping[str, object],
    catalog: str,
    schema: str,
) -> None:
    """The generator answer's record of both cases: ``limitations.config_target`` when the
    config was rewritten, a ``warnings`` entry for an unmarked config (``unmarked_mismatch``).
    """
    if retargeted:
        limitations = output.get("limitations")
        output["limitations"] = {
            **(limitations if isinstance(limitations, Mapping) else {}),
            TARGET_KEY: dict(retargeted),
        }
    built = output.get("yaml")
    warning = unmarked_mismatch(
        config, catalog, schema, built if isinstance(built, Mapping) else {}
    )
    if warning:  # a headless run lists it under tool_warnings
        found = output.get("warnings")
        output["warnings"] = [*(found if isinstance(found, list) else []), warning]


_TARGET_LINE = re.compile(r"(?m)^Target catalog/schema: .*$")


def with_target_line(comment: str, catalog: str, schema: str) -> str:
    """``comment`` with its ``Target catalog/schema:`` line naming ``catalog.schema``.

    The line was written from the fact's source table when the view was planned, so a view
    written to another schema named the schema of a table it reads. The emit knows the target.
    """
    return _TARGET_LINE.sub(
        lambda _m: f"Target catalog/schema: {catalog}.{schema}", comment or ""
    )
