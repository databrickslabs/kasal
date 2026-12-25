"""Visual display-name synonyms: how measures and columns are labelled in a report's visuals.

Split out of ``pipeline_config.py``. Parses a PBIR report definition into a
``{queryName: displayName}`` map, then folds it into ``measure_metadata`` and
``dimension_metadata``. Loaded standalone too (see ``pipeline_config``), so the sibling imports
mirror its two branches.
"""

from __future__ import annotations

import json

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

# Visual roles that carry measures, not dimensions.
_MEASURE_ROLES = ("Values", "Y", "Y2")

# Visual roles that carry dimension (column) bindings.
_DIM_ROLES = {
    "Category",
    "Series",
    "Rows",
    "Columns",
    "Row",
    "Column",
    "X",
    "Legend",
    "Tooltips",
    "Details",
}


def _extract_visual_synonym_map(report_def: dict | None) -> dict[str, dict]:
    """Parse PBIR report definition → {queryName: displayName} synonym map.

    Extracts displayName↔queryName pairs from visual configurations using the
    same extraction patterns as Tool 78 (PowerBIReportReferencesTool):
    - dataTransforms.selects[].displayName / queryName
    - singleVisual.projections[role][].queryRef
    - singleVisual.prototypeQuery.Select[].displayName / Name
    - objects.title[].properties.text.expr.Literal.Value

    Returns: {
        "Table.Field": {
            "display_name": "User-Facing Label",
            "table": "Table",
            "field": "Field",
            "role": "Values|Category|...",
            "visual_type": "barChart|...",
        }
    }
    """
    if not report_def:
        return {}

    synonym_map: dict[str, dict] = {}

    # PBIR getDefinition returns {definition: {parts: [...]}} or flat parts
    definition = report_def.get("definition", report_def)
    parts = definition.get("parts", [])

    if not parts:
        # Try flat PBIR structure: pages[] → visuals[]
        _synonyms_from_flat_pages(definition, synonym_map)
        return synonym_map

    # Parse PBIR parts structure (from getDefinition API)
    for part in parts:
        _synonyms_from_part(part, synonym_map)

    return synonym_map


def _synonyms_from_flat_pages(definition: dict, synonym_map: dict[str, dict]) -> None:
    """Visual synonyms of a flat ``pages[] → visuals[]`` report structure."""
    for page in definition.get("pages", []):
        for visual in page.get("visuals", []):
            _extract_synonyms_from_visual(visual, synonym_map)


def _synonyms_from_part(part: dict, synonym_map: dict[str, dict]) -> None:
    """Visual synonyms of one PBIR part: a ``visual.json`` or a report/definition JSON."""
    path = part.get("path", "")
    payload = part.get("payload", "")

    if not payload:
        return

    # visual.json files contain the visual config. An unreadable payload must not
    # skip the report branch below, which reads the same path's report shape.
    if "visual" in path.lower() and path.endswith(".json"):
        _synonyms_from_visual_part(payload, synonym_map)

    # report.json may contain embedded visuals
    if path.endswith("report.json") or path.endswith("definition.json"):
        _synonyms_from_report_part(payload, synonym_map)


def _synonyms_from_visual_part(
    payload: str | dict, synonym_map: dict[str, dict]
) -> None:
    """Visual synonyms of a ``visual.json`` payload. An unreadable payload adds nothing."""
    try:
        visual_data = json.loads(payload) if isinstance(payload, str) else payload
        _extract_synonyms_from_visual(visual_data, synonym_map)
    except (json.JSONDecodeError, TypeError):
        return


def _synonyms_from_report_part(
    payload: str | dict, synonym_map: dict[str, dict]
) -> None:
    """Visual synonyms of the visuals embedded in a report/definition JSON payload."""
    try:
        report_data = json.loads(payload) if isinstance(payload, str) else payload
        for section in report_data.get("sections", report_data.get("pages", [])):
            for vc in section.get("visualContainers", section.get("visuals", [])):
                config = vc.get("config", {})
                if isinstance(config, str):
                    try:
                        config = json.loads(config)
                    except json.JSONDecodeError:
                        continue
                _extract_synonyms_from_visual(config, synonym_map)
    except (json.JSONDecodeError, TypeError):
        return


def _extract_synonyms_from_visual(
    visual: dict,
    synonym_map: dict[str, dict],
) -> None:
    """Extract displayName→queryName pairs from a single visual config."""
    config = visual.get("config", visual)
    if isinstance(config, str):
        try:
            config = json.loads(config)
        except (json.JSONDecodeError, TypeError):
            return

    sv = config.get("singleVisual", config)
    visual_type = sv.get("visualType", config.get("visualType", ""))

    # Method order matters: the first source to name a key wins.
    _synonyms_from_select_transforms(sv, visual_type, synonym_map)
    _synonyms_from_projections(sv, visual_type, synonym_map)
    _synonyms_from_prototype_query(sv, visual_type, synonym_map)


def _synonyms_from_select_transforms(
    sv: dict, visual_type: str, synonym_map: dict[str, dict]
) -> None:
    """Method 1: dataTransforms.selects[] (richest source)."""
    data_transforms = sv.get("dataTransforms", {})
    selects = data_transforms.get("selects", [])
    for select in selects:
        if not isinstance(select, dict):
            continue
        display_name = select.get("displayName", "")
        query_name = select.get("queryName", "")
        if query_name and "." in query_name:
            table, field = query_name.split(".", 1)
            key = query_name
            if key not in synonym_map and display_name and display_name != field:
                synonym_map[key] = {
                    "display_name": display_name,
                    "table": table,
                    "field": field,
                    "visual_type": visual_type,
                }


def _synonyms_from_projections(
    sv: dict, visual_type: str, synonym_map: dict[str, dict]
) -> None:
    """Method 2: projections[role][].queryRef."""
    projections = sv.get("projections", {})
    for role, bindings in projections.items():
        if not isinstance(bindings, list):
            continue
        for binding in bindings:
            if not isinstance(binding, dict):
                continue
            query_ref = binding.get("queryRef", "")
            if query_ref and "." in query_ref:
                table, field = query_ref.split(".", 1)
                key = query_ref
                if key not in synonym_map:
                    synonym_map[key] = {
                        "display_name": _humanize(field),
                        "table": table,
                        "field": field,
                        "role": role,
                        "visual_type": visual_type,
                    }


def _prototype_source_map(pq: dict) -> dict[str, str]:
    """``{alias: entity}`` of a prototype query's From clause."""
    source_map: dict[str, str] = {}
    for from_item in pq.get("From", []):
        if isinstance(from_item, dict):
            entity = from_item.get("Entity", "")
            alias = from_item.get("Name", "")
            if entity and alias:
                source_map[alias] = entity
    return source_map


def _synonyms_from_prototype_query(
    sv: dict, visual_type: str, synonym_map: dict[str, dict]
) -> None:
    """Method 3: prototypeQuery.Select[].Name / displayName."""
    pq = sv.get("prototypeQuery", {})
    source_map = _prototype_source_map(pq)

    for item in pq.get("Select", []):
        if not isinstance(item, dict):
            continue
        sel_name = item.get("Name", "")
        sel_display = item.get("displayName", "")

        # Extract table.field from Measure or Column refs
        for ref_type in ("Measure", "Column"):
            ref = item.get(ref_type, {})
            if not ref:
                continue
            prop = ref.get("Property", "")
            expr = ref.get("Expression", {})
            source_ref = expr.get("SourceRef", {})
            entity = source_ref.get("Entity", "")
            source = source_ref.get("Source", "")
            table = entity or source_map.get(source, "")

            if table and prop:
                key = f"{table}.{prop}"
                display = sel_display or sel_name or _humanize(prop)
                if key not in synonym_map and display != prop:
                    synonym_map[key] = {
                        "display_name": display,
                        "table": table,
                        "field": prop,
                        "visual_type": visual_type,
                    }


def _add_synonyms(entry: dict, display: str, field: str, snake: str) -> None:
    """Add the display name (when it differs) and the original PBI field name as synonyms."""
    if (
        display
        and display != entry["display_name"]
        and display not in entry["synonyms"]
    ):
        entry["synonyms"].append(display)
    # Also add the original PBI field name as synonym
    if field != snake and field not in entry["synonyms"]:
        entry["synonyms"].append(field)


def derive_measure_metadata(report_def: dict | None) -> dict[str, dict]:
    """Visual display names → measure_metadata per table.

    Uses PBIR visual synonym extraction (same patterns as Tool 78)
    to build display_name + synonyms from how measures appear in reports.
    """
    synonym_map = _extract_visual_synonym_map(report_def)
    if not synonym_map:
        return {}

    # Group by table, collect measure synonyms
    metadata: dict[str, dict] = {}
    for info in synonym_map.values():
        table = info["table"]
        field = info["field"]
        display = info.get("display_name", "")
        snake = to_snake_case(field)

        if table not in metadata:
            metadata[table] = {}

        if snake not in metadata[table]:
            metadata[table][snake] = {
                "display_name": display or _humanize(snake),
                "synonyms": [],
            }

        _add_synonyms(metadata[table][snake], display, field, snake)

    return metadata


def derive_dimension_metadata(report_def: dict | None) -> dict[str, dict]:
    """Visual column labels → dimension_metadata per table.

    Extracts dimension display names from report visual Axis/Category/Row
    bindings using the PBIR synonym map.
    """
    synonym_map = _extract_visual_synonym_map(report_def)
    if not synonym_map:
        return {}

    metadata: dict[str, dict] = {}
    for info in synonym_map.values():
        role = info.get("role", "")
        # If role is known, use it to classify. If not, include all.
        if role and role not in _DIM_ROLES and role in _MEASURE_ROLES:
            continue  # This is a measure, not a dimension

        table = info["table"]
        field = info["field"]
        display = info.get("display_name", "")
        snake = to_snake_case(field)

        if table not in metadata:
            metadata[table] = {}

        if snake not in metadata[table]:
            metadata[table][snake] = {
                "display_name": display or _humanize(snake),
                "comment": "",
                "synonyms": [],
            }

        _add_synonyms(metadata[table][snake], display, field, snake)

    return metadata
