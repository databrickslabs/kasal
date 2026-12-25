"""Order-independent comparison of aggregations between a Databricks and a DAX expression.

An aggregation matches when both its type (after the DAX-to-SQL type map) and
its ``table.column`` attributes (after the DAX table/column mappings) agree.
When no exact match exists, a same-type aggregation is accepted as a
type-equivalent match, since the column mapping may differ.
"""

from dataclasses import dataclass, field
from typing import Dict, FrozenSet, List, Optional, Set

from .comparison_outcome import ComparisonOutcome
from .constants import DAX_TO_DB_AGG_MAP
from .reference_comparison import extract_attributes, map_reference


@dataclass(frozen=True)
class _AggSignature:
    """Type and attributes of one aggregation; ``dax_type`` is the DAX-side name."""

    kind: str
    attributes: FrozenSet[str]
    dax_type: str = ""


def _attrs_text(attributes: FrozenSet[str]) -> str:
    return ", ".join(sorted(attributes)) if attributes else "no attributes"


def _db_signature(agg: Dict) -> _AggSignature:
    attributes = extract_attributes(agg.get("content", ""))
    return _AggSignature(agg["type"], frozenset(attributes))


def _dax_signature(
    agg: Dict, table_mappings: Dict[str, str], column_mappings: Dict[str, str]
) -> _AggSignature:
    dax_type = agg["type"]
    raw_attributes = extract_attributes(agg.get("content", ""))
    mapped = frozenset(
        map_reference(attr, table_mappings, column_mappings) for attr in raw_attributes
    )
    return _AggSignature(DAX_TO_DB_AGG_MAP.get(dax_type, dax_type), mapped, dax_type)


def _find_exact(
    dax_sig: _AggSignature, db_sigs: List[_AggSignature], used: Set[int]
) -> Optional[int]:
    for idx, db_sig in enumerate(db_sigs):
        if (
            idx not in used
            and db_sig.kind == dax_sig.kind
            and db_sig.attributes == dax_sig.attributes
        ):
            return idx
    return None


def _find_same_type(
    dax_sig: _AggSignature, db_sigs: List[_AggSignature], used: Set[int]
) -> Optional[int]:
    for idx, db_sig in enumerate(db_sigs):
        if idx not in used and db_sig.kind == dax_sig.kind:
            return idx
    return None


@dataclass
class _MatchLedger:
    """Running state of the aggregation matching: which UCMV aggregations are paired, and the findings."""

    used: Set[int] = field(default_factory=set)
    matches: List[str] = field(default_factory=list)
    mismatches: List[str] = field(default_factory=list)
    recommendations: List[str] = field(default_factory=list)


def _match_dax_aggregation(
    dax_sig: _AggSignature, db_sigs: List[_AggSignature], ledger: _MatchLedger
) -> None:
    """Pair one DAX aggregation with a UCMV aggregation, or record why it has none."""
    exact = _find_exact(dax_sig, db_sigs, ledger.used)
    if exact is not None:
        ledger.used.add(exact)
        db_attrs = _attrs_text(db_sigs[exact].attributes)
        ledger.matches.append(
            f"{db_sigs[exact].kind}({db_attrs}) matches {dax_sig.dax_type}({db_attrs})"
        )
        return

    same_type = _find_same_type(dax_sig, db_sigs, ledger.used)
    if same_type is not None:
        ledger.used.add(same_type)
        ledger.matches.append(
            f"Aggregation type equivalent: DAX {dax_sig.dax_type}"
            f"({_attrs_text(dax_sig.attributes)}) -> UCMV {db_sigs[same_type].kind}"
            f"({_attrs_text(db_sigs[same_type].attributes)}) "
            "(column mapping may differ)"
        )
        return

    attrs_str = _attrs_text(dax_sig.attributes)
    ledger.mismatches.append(
        f"DAX aggregation {dax_sig.dax_type}({attrs_str}) has no matching UCMV aggregation"
    )
    ledger.recommendations.append(
        f"Check, if DAX expression is missing in UCMV: {dax_sig.kind}({attrs_str})"
    )


def _summarise(matches: List[str], mismatches: List[str]) -> str:
    summary_parts = []
    if matches:
        summary_parts.append(f"{len(matches)} match(es)")
    if mismatches:
        summary_parts.append(f"{len(mismatches)} mismatch(es)")

    details = (
        "; ".join(summary_parts) if summary_parts else "No aggregations to compare"
    )
    if matches:
        details += f". Matches: {', '.join(matches)}"
    if mismatches:
        details += f". Mismatches: {', '.join(mismatches)}"
    return details


def compare_aggregations(
    db_aggs: List[Dict],
    dax_aggs: List[Dict],
    table_mappings: Dict[str, str],
    column_mappings: Dict[str, str],
) -> ComparisonOutcome:
    """Compare aggregation functions between expressions (order-independent).

    For example:
    - SUMX(table1.column1) in DAX matches SUM(table1.column1) in DB
    - SUMX(table1.column2) in DAX does NOT match SUM(table1.column1) in DB
    """
    db_sigs = [_db_signature(agg) for agg in db_aggs]
    dax_sigs = [
        _dax_signature(agg, table_mappings, column_mappings) for agg in dax_aggs
    ]

    ledger = _MatchLedger()
    for dax_sig in dax_sigs:
        _match_dax_aggregation(dax_sig, db_sigs, ledger)

    # Check for unmatched DB aggregations
    for db_idx, db_sig in enumerate(db_sigs):
        if db_idx not in ledger.used:
            ledger.mismatches.append(
                f"UCMV aggregation {db_sig.kind}({_attrs_text(db_sig.attributes)}) "
                "has no matching DAX aggregation"
            )

    result: ComparisonOutcome = {
        "match": len(ledger.mismatches) == 0,
        "details": _summarise(ledger.matches, ledger.mismatches),
        "matches": ledger.matches,
        "mismatches": ledger.mismatches,
    }
    if ledger.recommendations:
        result["recommendation"] = "; ".join(ledger.recommendations)
    return result
