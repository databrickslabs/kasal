"""The measures, tables and columns a visual references, walked out of its query and config JSON."""

import json
import logging
from collections.abc import Mapping, Sequence
from typing import Dict, List, Optional, Set

from src.services.powerbi.visual_references import visual_reference

from .json_fields import as_list, as_object, as_text

logger = logging.getLogger(__name__)

# The projection roles whose fields are values (measures), not categories.
_VALUE_ROLES = ("values", "y", "y2")
_DEEP_SEARCH_MAX_DEPTH = 15


def _add(target: Set[str], value: object) -> None:
    """Add ``value`` when it is a non-empty string."""
    if isinstance(value, str) and value:
        target.add(value)


def _source_ref(ref: Mapping[str, object]) -> Mapping[str, object]:
    """``ref["Expression"]["SourceRef"]``: the table a field reference reads."""
    return as_object(as_object(ref.get("Expression")).get("SourceRef"))


def _add_field_ref(
    ref: Mapping[str, object],
    names: Set[str],
    tables: Set[str],
    source_map: Optional[Mapping[str, str]] = None,
) -> None:
    """A ``{"Property": name, "Expression": {"SourceRef": {...}}}`` reference.

    The table is the ``Entity``; a query whose ``From`` names its tables gives
    aliases instead (``Source``), resolved through ``source_map``.
    """
    _add(names, ref.get("Property"))
    source_ref = _source_ref(ref)
    entity = source_ref.get("Entity")
    alias = source_ref.get("Source")
    if isinstance(entity, str) and entity:
        tables.add(entity)
    elif source_map and isinstance(alias, str) and alias in source_map:
        tables.add(source_map[alias])


def _visual_config(visual: Mapping[str, object]) -> Mapping[str, object]:
    """The visual's config; the embedded format stores it as a JSON string."""
    config = visual.get("config", {})
    if isinstance(config, str):
        try:
            config = json.loads(config)
            logger.debug(
                "[_extract_visual_references] Parsed config string for visual %s",
                visual.get("id"),
            )
        except json.JSONDecodeError:
            logger.warning(
                "[_extract_visual_references] Failed to parse config string for visual %s",
                visual.get("id"),
            )
            config = {}
    return as_object(config)


def _clean_value(val: str) -> str:
    """Remove trailing parentheses from field names."""
    if val.endswith(")") and "(" not in val:
        return val.rstrip(")")
    return val


def _collect_fields(
    config: Mapping[str, object],
    measures: Set[str],
    tables: Set[str],
    columns: Set[str],
) -> None:
    """Every place a visual config names its fields."""
    visual_config = as_object(config.get("visual"))
    if not visual_config and "singleVisual" in config:
        visual_config = as_object(config.get("singleVisual"))

    # Method 1: queryDefinition (newer PBIR); 2: visualContainerObjects (filters,
    # slicers); 3: prototypeQuery (legacy); 4: dataTransforms (data bindings)
    query_def = as_object(visual_config.get("queryDefinition"))
    extract_from_query_definition(query_def, measures, tables, columns)
    container_objects = as_object(visual_config.get("visualContainerObjects"))
    extract_from_container_objects(container_objects, measures, tables, columns)
    prototype_query = as_object(visual_config.get("prototypeQuery"))
    extract_from_prototype_query(prototype_query, measures, tables, columns)
    data_transforms = as_object(visual_config.get("dataTransforms"))
    extract_from_data_transforms(data_transforms, measures, tables, columns)

    # Method 5: any field reference in the config, and the outer config (embedded format)
    deep_search_references(visual_config, measures, tables, columns)
    if config != visual_config:
        deep_search_references(config, measures, tables, columns)

    # Method 7: singleVisual structure (common in embedded format)
    single_visual = as_object(config.get("singleVisual"))
    if single_visual:
        projections = as_object(single_visual.get("projections"))
        extract_from_projections(projections, measures, tables, columns)
        prototype_query = as_object(single_visual.get("prototypeQuery"))
        extract_from_prototype_query(prototype_query, measures, tables, columns)


def extract_visual_references(
    visuals: Sequence[Mapping[str, object]],
) -> List[Dict[str, object]]:
    """Extract measure/table references from visual configurations."""
    references = []

    for visual in visuals:
        config = _visual_config(visual)
        measures: Set[str] = set()
        tables: Set[str] = set()
        columns: Set[str] = set()
        _collect_fields(config, measures, tables, columns)

        cleaned_measures = sorted({_clean_value(m) for m in measures})
        cleaned_tables = sorted({_clean_value(t) for t in tables})
        # A measure's name is also found as a plain field (its Property, its
        # queryRef); it is a measure, not a column.
        cleaned_columns = sorted(
            {_clean_value(c) for c in columns} - set(cleaned_measures)
        )

        references.append(
            visual_reference(
                visual_id=visual.get("id"),
                page_id=visual.get("page_id"),
                visual_type=visual.get("type"),
                visual_name=visual.get("name"),
                measures=cleaned_measures,
                tables=cleaned_tables,
                columns=cleaned_columns,
                config=config,
            )
        )

    return references


def extract_from_query_definition(
    query_def: Mapping[str, object],
    measures: Set[str],
    tables: Set[str],
    columns: Set[str],
) -> None:
    """Extract references from queryDefinition structure."""
    # The From clause names the tables
    for item in as_list(query_def.get("from")):
        _add(tables, as_object(item).get("entity"))

    # The Select clause names the measures and columns
    for item in as_list(query_def.get("select")):
        entry = as_object(item)
        measure = as_object(entry.get("measure"))
        _add(measures, measure.get("property") or measure.get("name"))
        column = as_object(entry.get("column"))
        _add(columns, column.get("property") or column.get("name"))
        _add(tables, column.get("entity"))


def extract_from_container_objects(
    container_objects: Mapping[str, object],
    measures: Set[str],
    tables: Set[str],
    columns: Set[str],
) -> None:
    """Extract references from visualContainerObjects (filters, slicers)."""
    for value in container_objects.values():
        for item in as_list(value):
            properties = as_object(as_object(item).get("properties"))
            for prop_value in properties.values():
                expr = as_object(prop_value).get("expr")
                extract_from_expression(expr, measures, tables, columns)


def extract_from_projections(
    projections: Mapping[str, object],
    measures: Set[str],
    tables: Set[str],
    columns: Set[str],
) -> None:
    """Extract references from projections structure (embedded format)."""
    # Projections can contain various roles like Values, Category, Series, etc.
    for role_name, role_items in projections.items():
        is_value_role = role_name.lower() in _VALUE_ROLES
        for item in as_list(role_items):
            if not isinstance(item, dict):
                continue
            entry = as_object(item)

            # queryRef format: "Table.Field" or "Table.Measure"; the role says which
            query_ref = as_text(entry.get("queryRef"))
            if "." in query_ref:
                parts = query_ref.split(".")
                tables.add(parts[0])
                (measures if is_value_role else columns).add(parts[-1])

            field = as_object(entry.get("field"))
            _add_field_ref(as_object(field.get("Measure")), measures, tables)
            _add_field_ref(as_object(field.get("Column")), columns, tables)


def extract_from_prototype_query(
    prototype_query: Mapping[str, object],
    measures: Set[str],
    tables: Set[str],
    columns: Set[str],
) -> None:
    """Extract references from prototypeQuery (Power BI format)."""
    # The From clause names the tables, under aliases the Select clause uses
    from_clause = as_list(prototype_query.get("From")) or as_list(
        prototype_query.get("from")
    )
    source_map: Dict[str, str] = {}
    for from_item in from_clause:
        entry = as_object(from_item)
        entity = entry.get("Entity") or entry.get("entity")
        alias = entry.get("Name") or entry.get("name")
        if isinstance(entity, str) and entity:
            tables.add(entity)
            if isinstance(alias, str) and alias:
                source_map[alias] = entity

    select = as_list(prototype_query.get("Select")) or as_list(
        prototype_query.get("select")
    )
    for item in select:
        entry = as_object(item)
        measure_ref = as_object(entry.get("Measure"))
        _add_field_ref(measure_ref, measures, tables, source_map)
        _add_field_ref(as_object(entry.get("Column")), columns, tables, source_map)

        # "Name" is often "Table.Field": the field is a measure when the entry has one
        name = entry.get("Name") or entry.get("name")
        if isinstance(name, str) and "." in name:
            parts = name.split(".")
            tables.add(parts[0])
            (measures if measure_ref else columns).add(parts[-1])


def extract_from_data_transforms(
    data_transforms: Mapping[str, object],
    measures: Set[str],
    tables: Set[str],
    columns: Set[str],
) -> None:
    """Extract references from dataTransforms."""
    # Each select names its field as Table.Field (displayName or queryName)
    selects = as_list(data_transforms.get("selects"))
    for select in selects:
        entry = as_object(select)
        for name in (entry.get("displayName"), entry.get("queryName")):
            if isinstance(name, str) and "." in name:
                parts = name.split(".")
                tables.add(parts[0])
                columns.add(parts[-1])

    # queryMetadata groupings point at selects by index
    query_metadata = as_object(data_transforms.get("queryMetadata"))
    primary = as_object(as_object(query_metadata.get("Binding")).get("Primary"))
    for group in as_list(primary.get("Groupings")):
        for proj in as_list(as_object(group).get("Projections")):
            if isinstance(proj, int) and 0 <= proj < len(selects):
                query_name = as_text(as_object(selects[proj]).get("queryName"))
                if "." in query_name:
                    tables.add(query_name.split(".")[0])


def extract_from_expression(
    expr: object,
    measures: Set[str],
    tables: Set[str],
    columns: Set[str],
) -> None:
    """Recursively extract references from expression trees."""
    if not isinstance(expr, dict):
        return
    node = as_object(expr)
    _add(measures, as_object(node.get("Measure")).get("Property"))
    _add_field_ref(as_object(node.get("Column")), columns, tables)

    # Recurse into nested structures
    for value in node.values():
        if isinstance(value, list):
            for item in value:
                extract_from_expression(item, measures, tables, columns)
        else:
            extract_from_expression(value, measures, tables, columns)


# The keys a deep search reads, by the kind of field their value names.
_TABLE_KEYS = frozenset({"entity", "table", "source", "tablename"})
_COLUMN_KEYS = frozenset({"column", "property", "field", "columnname"})
_MEASURE_KEYS = frozenset({"measure", "measurename"})


def _search_dotted(
    key_lower: str, text: str, tables: Set[str], columns: Set[str]
) -> None:
    """A ``Table.Field`` value: a ``queryRef``, or a ``displayName`` that is not an
    aggregate's label ("Sum of ...", "Count of ...")."""
    first, *_, last = text.split(".")
    if key_lower == "queryref":
        tables.add(first)
        columns.add(last)
    elif key_lower == "displayname":
        if not first.startswith("Sum") and not first.startswith("Count"):
            tables.add(first)


def _search_key(
    key_lower: str,
    value: object,
    measures: Set[str],
    tables: Set[str],
    columns: Set[str],
) -> None:
    """The field one ``key: value`` pair names, by the key."""
    text = as_text(value)
    if key_lower in _TABLE_KEYS or key_lower in _COLUMN_KEYS:
        if text and not text.startswith("_"):
            (tables if key_lower in _TABLE_KEYS else columns).add(text)
    elif key_lower in _MEASURE_KEYS:
        # a name, or PBIR's {"Measure": {"Expression": ..., "Property": name}}
        prop = as_object(value).get("Property")
        if text:
            measures.add(text)
        elif isinstance(prop, str):
            measures.add(prop)
    elif "." in text:
        _search_dotted(key_lower, text, tables, columns)


def deep_search_references(
    obj: object,
    measures: Set[str],
    tables: Set[str],
    columns: Set[str],
    depth: int = 0,
) -> None:
    """Deep search for field references in any structure."""
    if depth > _DEEP_SEARCH_MAX_DEPTH:  # Prevent infinite recursion
        return

    if isinstance(obj, dict):
        for key, value in as_object(obj).items():
            _search_key(key.lower(), value, measures, tables, columns)
            deep_search_references(value, measures, tables, columns, depth + 1)
    elif isinstance(obj, list):
        for item in obj:
            deep_search_references(item, measures, tables, columns, depth + 1)
