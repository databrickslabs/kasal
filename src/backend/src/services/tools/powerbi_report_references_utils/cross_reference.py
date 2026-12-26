"""Which pages use each measure and table, built from the per-visual references."""

from collections.abc import Mapping, Sequence
from typing import Dict, Set

from .json_fields import as_text, text_list
from .records import CrossReference, PageRecord


def _sorted_lists(mapping: Mapping[str, Set[str]]) -> Dict[str, list[str]]:
    return {key: sorted(values) for key, values in mapping.items()}


def build_cross_reference(
    pages: Sequence[PageRecord], visual_references: Sequence[Mapping[str, object]]
) -> CrossReference:
    """Build cross-reference matrix showing usage across pages."""
    page_names = {p["id"]: p["displayName"] for p in pages}

    # Page names per measure, table and column
    measure_pages: Dict[str, Set[str]] = {}
    table_pages: Dict[str, Set[str]] = {}
    column_pages: Dict[str, Set[str]] = {}

    # Measures and tables per page id
    page_measures: Dict[str, Set[str]] = {}
    page_tables: Dict[str, Set[str]] = {}

    for ref in visual_references:
        page_id = as_text(ref.get("page_id")) or "unknown"
        page_name = page_names.get(page_id, page_id)
        on_page = {page_name} if page_name else set()
        page_measures.setdefault(page_id, set())
        page_tables.setdefault(page_id, set())

        for measure in text_list(ref.get("measures")):
            measure_pages.setdefault(measure, set()).update(on_page)
            page_measures[page_id].add(measure)

        for table in text_list(ref.get("tables")):
            table_pages.setdefault(table, set()).update(on_page)
            page_tables[page_id].add(table)

        for column in text_list(ref.get("columns")):
            column_pages.setdefault(column, set()).update(on_page)

    return {
        "measure_pages": _sorted_lists(measure_pages),
        "table_pages": _sorted_lists(table_pages),
        "column_pages": _sorted_lists(column_pages),
        "page_measures": _sorted_lists(page_measures),
        "page_tables": _sorted_lists(page_tables),
    }
