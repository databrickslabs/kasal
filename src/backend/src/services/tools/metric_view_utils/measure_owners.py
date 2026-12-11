"""Who owns each table-qualified reference a measure makes (the seam of measure_allocator).

A measure's own ``Table[col]`` reads a fact when the table is a candidate fact with known columns,
and a dimension when the table is a known non-fact model table. A referenced measure's qualifier
counts only when it is a fact. ``sole_qualified_fact`` names the one fact every reference reads.

Pure functions and one dataclass: no I/O.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass


# Who owns a table-qualified reference. FACT: a candidate fact with known columns. DIM: a model
# table with known columns that is not a fact. UNKNOWN: anything else, judged by its column name as
# before. IGNORED: a referenced measure's qualifier on a non-fact table (see _Owners.helper).
_FACT, _DIM, _UNKNOWN, _IGNORED = "fact", "dim", "unknown", "ignored"


@dataclass(frozen=True)
class _Owners:
    # normalized table -> fact key, for candidate facts with known columns
    facts: Mapping[str, str]
    # normalized tables the model flags as facts
    fact_tables: frozenset[str]
    # normalized tables whose columns are known (a source view or the parsed columns)
    structured: frozenset[str]

    def own(self, table: str) -> tuple[str, str | None]:
        """A measure's own `Table[col]`: a reference to a candidate fact is a fact reference, a
        reference to a known non-fact table is a dimension one, anything else is judged by name.
        """
        if table in self.facts:
            return _FACT, self.facts[table]
        if table in self.structured and table not in self.fact_tables:
            return _DIM, None
        return _UNKNOWN, None

    def helper(self, table: str) -> tuple[str, str | None]:
        """A referenced measure's `Table[col]`: only a fact contributes. A date helper on a
        non-fact table is not a second fact, so it is ignored."""
        if table in self.facts and table in self.fact_tables:
            return _FACT, self.facts[table]
        if table in self.structured and table not in self.fact_tables:
            return _IGNORED, None
        return _UNKNOWN, None


def _referenced(
    own: set[tuple[str, str]],
    helper: set[tuple[str, str]],
    owners: _Owners,
) -> tuple[set[str], set[str], set[str], set[str], set[str]]:
    """Column names a measure reads, split by who owns them.

    Returns (eff, fact_refs, dim_only, own_fact_keys, helper_fact_keys): ``eff`` is every name the
    measure is judged by; ``fact_refs`` the names read through a fact's qualifier (they must be
    owned by one fact); ``dim_only`` the names read only through a dimension's qualifier, or only
    by a referenced measure on a non-fact table (they are not fact columns); the two key sets are
    the facts the own and the helper references name.
    """
    fact_refs: set[str] = set()
    other: set[str] = set()
    dim: set[str] = set()
    own_fact_keys: set[str] = set()
    helper_fact_keys: set[str] = set()
    for table, col in own:
        kind, key = owners.own(table)
        if kind == _FACT and key is not None:
            fact_refs.add(col)
            own_fact_keys.add(key)
        elif kind == _DIM:
            dim.add(col)
        else:
            other.add(col)
    for table, col in helper:
        kind, key = owners.helper(table)
        if kind == _FACT and key is not None:
            fact_refs.add(col)
            helper_fact_keys.add(key)
        elif kind == _UNKNOWN:
            other.add(col)
        elif kind == _IGNORED:
            # Not a fact column, but still a known column: the measure is not "broken" on it.
            dim.add(col)
    eff = fact_refs | other | dim
    dim_only = dim - fact_refs - other
    return eff, fact_refs, dim_only, own_fact_keys, helper_fact_keys


def sole_qualified_fact(
    own: set[tuple[str, str]], helper: set[tuple[str, str]], owners: _Owners
) -> str | None:
    """The one fact every table-qualified reference reads, or None.

    For a measure on a table with no view of its own (a measure container): its own
    ``Table[col]`` references name that fact or a dimension, and the measures it reads name that
    fact or a non-fact table. Any reference the model cannot place (a table with no known
    columns) or a second fact leaves the verdict to the column names, as before.
    """
    facts: set[str] = set()
    for refs, judge, other in (
        (own, owners.own, _DIM),
        (helper, owners.helper, _IGNORED),
    ):
        for table, _ in refs:
            kind, key = judge(table)
            if kind == _FACT and key is not None:
                facts.add(key)
            elif kind != other:
                return None
    return next(iter(facts)) if len(facts) == 1 else None
