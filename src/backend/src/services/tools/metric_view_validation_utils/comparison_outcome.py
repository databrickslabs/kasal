"""The result shape shared by the component comparisons of an expression.

Aggregations, filters and references each compare one part of a Databricks
expression against the DAX it replaces; each returns this shape so the
validator can record every part the same way.
"""

from typing import List, TypedDict


class ComparisonOutcome(TypedDict, total=False):
    """Outcome of one component comparison (``match`` and ``details`` always set)."""

    match: bool
    details: str
    recommendation: str
    matches: List[str]
    mismatches: List[str]
