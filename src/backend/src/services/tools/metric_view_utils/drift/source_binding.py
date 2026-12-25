"""Which source the deployed views read, so a re-translation targets the same columns.

A view generated in read mode (``read_from_source_layer``) reads source-layer views
(``src_<table>``) whose columns are the cleaned names (``kbi_value``), not the raw Power
Query columns (``fltp``). The drift monitor re-translates a changed or new measure with
the generator; called with only the extraction it runs in raw mode, and the SQL it writes
references columns the deployed view does not have.

``baseline_binding`` reads the mode off the deployed views themselves: a view whose
``source`` (or a join's) is the source-layer view of a Power BI table is in read mode, with
that naming. ``source_columns`` then reads those views' real columns, which the generator
takes as ``source_columns_json`` — the same input the reconciliation loop gives it.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field

from src.services.tools.metric_view_deployer_utils.sql_helpers import result_rows
from src.services.tools.metric_view_utils.drift.baseline import BaselineView
from src.services.tools.metric_view_utils.source_layer_binding import (
    SOURCE_LAYER_NAMING_MODES,
    source_layer_leaf_name,
)

SqlFn = Callable[[str], dict]


@dataclass(frozen=True)
class BaselineBinding:
    naming: str
    catalog: str
    schema: str
    # PBI table key -> lower-case leaf name of its source-layer view
    leaves: dict[str, str] = field(default_factory=dict)


def _sources(view: BaselineView) -> list[str]:
    out = [str(view.spec.get("source") or "")]
    out.extend(
        str(join.get("source") or "")
        for join in view.spec.get("joins") or []
        if isinstance(join, dict)
    )
    return [s.replace("`", "").strip() for s in out if s.strip()]


def baseline_binding(
    views: list[BaselineView], table_keys: Iterable[str]
) -> BaselineBinding | None:
    """The read-mode binding the views were generated with, or None (raw mode).

    Only a view's FACT source decides the mode and namespace; joins add the
    dimension views it also reads. Views in different namespaces or namings are
    not merged: the first read-mode view decides and the others must agree.
    """
    keys = sorted({str(k) for k in table_keys if str(k).strip()})
    found: BaselineBinding | None = None
    for view in views:
        if not view.ok:
            continue
        sources = _sources(view)
        parts = sources[0].split(".") if sources else []
        if len(parts) != 3:
            continue
        catalog, schema, leaf = parts
        for naming in SOURCE_LAYER_NAMING_MODES:
            leaf_of = {k: source_layer_leaf_name(k, naming).lower() for k in keys}
            if leaf.lower() not in leaf_of.values():
                continue
            if found is None:
                found = BaselineBinding(naming, catalog, schema, {})
            if (found.naming, found.catalog.lower(), found.schema.lower()) != (
                naming,
                catalog.lower(),
                schema.lower(),
            ):
                break
            namespace = f"{catalog}.{schema}".lower()
            read = {
                s.split(".")[-1].lower()
                for s in sources
                if s.lower().startswith(namespace + ".")
            }
            found.leaves.update({k: v for k, v in leaf_of.items() if v in read})
            break
    return found


def source_columns(
    binding: BaselineBinding, sql_fn: SqlFn
) -> dict[str, list[dict[str, str]]]:
    """``{table key: [{name, type}]}`` for the bound views; ``{}`` when unreadable."""
    from src.services.tools.ucmv_source_columns import columns_query

    if not binding.leaves:
        return {}
    outcome = sql_fn(
        columns_query(binding.catalog, binding.schema, sorted(binding.leaves.values()))
    )
    if not outcome.get("success"):
        return {}
    by_leaf: dict[str, list[dict[str, str]]] = {}
    for row in result_rows(outcome.get("data")):
        if len(row) < 2 or row[0] is None or row[1] is None:
            continue
        dtype = "" if len(row) < 3 or row[2] is None else str(row[2])
        by_leaf.setdefault(str(row[0]), []).append({"name": str(row[1]), "type": dtype})
    return {
        key: by_leaf[leaf] for key, leaf in binding.leaves.items() if leaf in by_leaf
    }


def _table_keys(
    extraction: Mapping[str, object], allocations: Iterable[str]
) -> set[str]:
    keys = {str(a) for a in allocations}
    mquery = extraction.get("mquery_json")
    if isinstance(mquery, str):
        try:
            mquery = json.loads(mquery)
        except json.JSONDecodeError:
            mquery = []
    for entry in mquery if isinstance(mquery, list) else []:
        if isinstance(entry, dict) and entry.get("table_name"):
            keys.add(str(entry["table_name"]))
    return keys


def generator_overrides(
    views: list[BaselineView],
    extraction: Mapping[str, object],
    allocations: Iterable[str],
    sql_fn: SqlFn,
) -> dict[str, object]:
    """What a re-translation must add to the generator call to read like the views.

    ``{}`` for views in raw mode. In read mode: the config switches
    (``read_from_source_layer``, ``source_layer_naming``), the namespace the layer
    lives in, and ``source_columns_json`` when the columns could be read.
    """
    binding = baseline_binding(views, _table_keys(extraction, allocations))
    if binding is None:
        return {}
    out: dict[str, object] = {
        "config": {
            "read_from_source_layer": True,
            "source_layer_naming": binding.naming,
        },
        "catalog": binding.catalog,
        "schema_name": binding.schema,
    }
    columns = source_columns(binding, sql_fn)
    if columns:
        out["source_columns_json"] = json.dumps(columns)
    return out
