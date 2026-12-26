"""The records the parsers build and the formatters read.

A visual's references are the ``dict[str, object]`` that
``src.services.powerbi.visual_references.visual_reference`` returns; the
formatters read their lists through ``json_fields.text_list``.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import NotRequired, TypedDict


class PageRecord(TypedDict):
    """One report page. ``url`` is added by the tool once the report id is known."""

    id: str
    name: str
    displayName: str
    ordinal: int
    config: Mapping[str, object]
    url: NotRequired[str]


class VisualRecord(TypedDict):
    """One visual; ``page_id`` is ``None`` when the definition does not say."""

    id: str
    page_id: str | None
    type: str
    name: str
    config: Mapping[str, object]


class CrossReference(TypedDict):
    """Page names per measure, table and column, and the fields per page id."""

    measure_pages: dict[str, list[str]]
    table_pages: dict[str, list[str]]
    column_pages: dict[str, list[str]]
    page_measures: dict[str, list[str]]
    page_tables: dict[str, list[str]]


class ReportResult(TypedDict):
    """What one analysed report contributes to the output."""

    report_id: str
    report_name: str
    report_url: str
    report_info: Mapping[str, object]
    pages: list[PageRecord]
    visual_references: list[dict[str, object]]
    cross_ref: CrossReference
    debug_info: NotRequired[dict[str, object]]


class FailedReport(TypedDict):
    """A report that could not be read, and why."""

    id: str
    name: str
    error: str
