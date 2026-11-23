"""Cross-fact measures: a combined source at the shared grain (reconciliation-gated).

A measure whose DAX reads columns of two fact tables cannot be expressed on a
single-source metric view. For each pair of facts that such measures need, this
module builds ONE combined source: a ``UNION ALL`` of the two facts' source-layer
views, each projected to the shared grain (the group-by columns both facts have),
with every fact column the measures read exposed once. The measures are then
translated on that source through the pipeline's own translator, and the view is
a normal entry in the generator output (yaml, resolved measures, source-layer DDL).

Which measures go on a pair's view:
  * the measure and every measure it references (transitively) are the view's
    members; a member that reads one fact and is referenced by a two-fact
    measure is also on the view, so the translator resolves the reference;
  * the members read, in total, exactly two facts, through TABLE-QUALIFIED
    references (``FactA[x]``): a bare ``[Measure]`` is followed, not counted as a
    column, and an unqualified or unknown column is never guessed;
  * every column a member reads resolves on its fact's source view (checked against
    the real columns when known, else the parsed ones); a dimension column, or a
    column no fact view exposes, refuses the measure with the reason;
  * no column is read from BOTH facts (a shared column that is not on the shared
    grain would be summed over both arms), across the whole bucket.

Why the union is exact for the measures it accepts:
  * It ADDS rows, it never joins, so no fact row is multiplied.
  * A fact column is populated only by the arm of its own fact; the other arm
    carries ``NULL`` (the NULL alignment is the discriminator: a measure can only
    read its own fact's columns). Every SQL aggregate ignores NULL (SUM, AVG, MIN,
    MAX, COUNT(col), COUNT(DISTINCT col)), so over the union each aggregate of a
    fact column equals the same aggregate over that fact alone. A ratio of such
    aggregates is then exact too.
  * Each arm reads the fact's SOURCE VIEW (read mode), so the Power Query filters
    and transformations of that fact are already applied.

Measures are NOT accepted when the union would change their row or filter
context: row counts (COUNTROWS, COUNT(*)), row iterators over a table (SUMX ...),
filter context (CALCULATE with filters, FILTER, ALL, time intelligence, selector
logic such as SELECTEDVALUE / ISFILTERED), related lookups. A ``CALCULATE([m])``
wrapper with no filter argument is the value of ``m`` and is accepted.

Gates, all required (in ``pipeline._plan_cross_table_specs``):
  * the reconciliation loop is active (PBI validates the numbers cell by cell);
  * ``cross_table_union_sources`` is on (default off);
  * read mode is on (each fact's source view carries its filters/transforms).
Shared grain, for a pair (A, B): the group-by columns both facts have, non-empty,
holding a period column and at least one other column, so the view can be
compared with Power BI (reconciliation/mapping_assembly). Conformed dimension
joins are NOT carried: a member that reads a dimension column is refused.

Documented assumption: wildcard tables (no parsed columns) are not judged; a
member reading one is refused. The combined view is validated by reconciliation
like every other view.
"""

from __future__ import annotations

import logging
import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from .data_classes import MetricViewSpec, TableInfo
from .source_layer_binding import read_from_source_layer
from .measure_allocator import (
    _DIM,
    _FACT,
    _Owners,
    _norm,
    _real_or_parsed,
    build_fact_column_index,
    build_fact_grain_index,
    extract_measure_refs,
    extract_qualified_refs,
)

if TYPE_CHECKING:
    from .pipeline import MetricViewPipeline

logger = logging.getLogger(__name__)

COMBINED_PREFIX = "combined_"
# Period columns whose values are period keys (mirrors reconciliation/mapping_assembly).
_PERIOD_NAMES = frozenset(
    {"fiscper", "calmonth", "fiscal_period", "period", "yearmonth", "month_id"}
)
# Functions that change the row or filter context a measure is evaluated in.
_CONTEXT_FN = re.compile(
    r"\b(CALCULATE|CALCULATETABLE|FILTER|ALL|ALLEXCEPT|ALLSELECTED|REMOVEFILTERS"
    r"|KEEPFILTERS|USERELATIONSHIP|RELATED|RELATEDTABLE|LOOKUPVALUE|EARLIER"
    r"|EARLIEST|COUNTROWS|SAMEPERIODLASTYEAR|DATEADD|PARALLELPERIOD|PREVIOUSMONTH"
    r"|PREVIOUSYEAR|PREVIOUSQUARTER|DATESYTD|DATESMTD|DATESQTD|TOTALYTD|TOTALMTD"
    r"|TOTALQTD|SELECTEDVALUE|ISFILTERED|HASONEVALUE|VALUES|CALENDAR)\s*\(",
    re.IGNORECASE,
)
# CALCULATE([m]) with no filter argument is the value of m: not a context change.
_CALC_WRAPPER = re.compile(r"\bCALCULATE\s*\(\s*\[[^\[\]]+\]\s*\)", re.IGNORECASE)
# Row iterators (SUMX, AVERAGEX, ...) and COUNT(*) iterate the union's rows.
_ROW_ITERATOR = re.compile(
    r"\b(SUMX|AVERAGEX|COUNTX|MINX|MAXX|PRODUCTX|RANKX|GEOMEANX|COUNT\s*\(\s*\*)",
    re.IGNORECASE,
)


@dataclass
class CombinedSource:
    """One combined source: two fact source views unioned at the shared grain."""

    facts: tuple[str, str]
    grain: list[str]  # shared grain, output names
    grain_by_fact: dict[str, list[str]]  # fact -> its own column name per grain column
    out_names: list[str]  # measure columns of the union, in order
    columns_by_fact: dict[str, dict[str, str]]  # fact -> {out name: own column}


def union_sql(cs: CombinedSource, view_of: Callable[[str], str]) -> str:
    """UNION ALL of the facts' source views, NULL-aligned on the measure columns."""
    arms: list[str] = []
    for fact in cs.facts:
        select = [
            f"{own} AS {out}" for own, out in zip(cs.grain_by_fact[fact], cs.grain)
        ]
        owned = cs.columns_by_fact[fact]
        for out in cs.out_names:
            select.append(
                f"{owned[out]} AS {out}" if out in owned else f"NULL AS {out}"
            )
        arms.append("SELECT\n  " + ",\n  ".join(select) + f"\nFROM {view_of(fact)}")
    return "\nUNION ALL\n".join(arms)


@dataclass
class _Index:
    mquery: Mapping[str, TableInfo]
    owners: _Owners  # table-qualifier -> fact / dimension / unknown
    known_facts: dict[str, set[str]]  # true facts whose columns are known (normalized)
    grain: dict[str, list[str]]  # fact -> group-by names (original case)
    entry_by_name: dict[
        str, Mapping[str, object]
    ]  # normalized measure name -> mapping entry


@dataclass
class _Candidate:
    name: str
    entry: Mapping[str, object]
    pair: tuple[str, str]
    owned: dict[str, list[str]]  # fact -> normalized columns the members read from it
    shared: list[str]  # shared grain, normalized, in the pair's first-fact order
    members: list[Mapping[str, object]]  # the measure and every measure it references


@dataclass
class _Bucket:
    pair: tuple[str, str]
    shared: list[str]
    candidates: list[_Candidate] = field(default_factory=list)


def _entry_name(entry: Mapping[str, object]) -> str:
    return str(entry.get("measure_name") or entry.get("original_name") or "")


def _dax_of(entry: Mapping[str, object]) -> str:
    return str(entry.get("dax_expression") or entry.get("expression") or "")


def _strip_comments(dax: str) -> str:
    """The DAX with its ``//`` and ``--`` line comments and ``/* */`` block comments removed.
    Commented-out branches name columns and measures the measure does not read; a reference
    scan must not count them. String literals are kept intact."""
    out: list[str] = []
    i, n = 0, len(dax)
    while i < n:
        ch = dax[i]
        if ch == '"':
            j = i + 1
            while j < n:
                if dax[j] == '"':
                    if j + 1 < n and dax[j + 1] == '"':
                        j += 2
                        continue
                    break
                j += 1
            out.append(dax[i : j + 1])
            i = j + 1
        elif dax.startswith("//", i) or dax.startswith("--", i):
            end = dax.find("\n", i)
            i = n if end < 0 else end
        elif dax.startswith("/*", i):
            end = dax.find("*/", i + 2)
            i = n if end < 0 else end + 2
            out.append(" ")
        else:
            out.append(ch)
            i += 1
    return "".join(out)


def _code_of(entry: Mapping[str, object]) -> str:
    """The DAX a reference scan reads: the measure's code, without comments."""
    return _strip_comments(_dax_of(entry))


def _build_index(pipeline: MetricViewPipeline) -> _Index:
    mquery = pipeline.mquery_tables
    source_columns = pipeline.source_columns
    # Only real fact tables are union arms: an allocation target that is a dimension
    # is never a fact (the allocator's candidate set includes such targets).
    true_facts = {
        k
        for k, t in mquery.items()
        if getattr(t, "is_fact", False) and getattr(t, "source_table", None)
    }
    known = {
        k: v
        for k, v in build_fact_column_index(mquery, true_facts, source_columns).items()
        if v
    }
    owners = _Owners(
        facts={_norm(k): k for k in known},
        fact_tables=frozenset(_norm(k) for k in true_facts),
        structured=frozenset(
            _norm(k) for k, t in mquery.items() if _real_or_parsed(k, t, source_columns)
        ),
    )
    entry_by_name: dict[str, Mapping[str, object]] = {}
    for entry in pipeline.mapping:
        for name in (
            entry.get("measure_name"),
            entry.get("original_name"),
            entry.get("name"),
        ):
            if name:
                entry_by_name.setdefault(_norm(str(name)), entry)
    return _Index(
        mquery=mquery,
        owners=owners,
        known_facts=known,
        grain=build_fact_grain_index(mquery, true_facts),
        entry_by_name=entry_by_name,
    )


def _shared_grain(index: _Index, a: str, b: str) -> list[str]:
    """Normalized shared grain of two facts, in the first fact's group-by order."""
    gb = {_norm(c) for c in index.grain.get(b, [])}
    out: list[str] = []
    for c in index.grain.get(a, []):
        k = _norm(c)
        if k in gb and k not in out:
            out.append(k)
    return out


def _grain_is_comparable(shared: list[str]) -> bool:
    """A period column plus at least one other column, so reconciliation can compare."""
    return len(shared) >= 2 and any(k in _PERIOD_NAMES for k in shared)


def _unsafe_reason(dax: str) -> str | None:
    """Why the union would change the measure's meaning, or None."""
    dax = _CALC_WRAPPER.sub("[measure]", dax)
    fn = _CONTEXT_FN.search(dax)
    if fn:
        return (
            f"uses {fn.group(1).upper()} — the union changes its row or filter "
            "context, so it is not additive over the combined source"
        )
    it = _ROW_ITERATOR.search(dax)
    if it:
        name = re.sub(r"\s", "", it.group(1)).upper()
        return (
            f"uses {name} — a row iterator or "
            "row count over the union would include the other fact's rows"
        )
    return None


def _closure(index: _Index, top: Mapping[str, object]) -> tuple[list, list[str]]:
    """The top measure and every measure it references, transitively; and the names the
    model does not define (which refuse the top measure)."""
    members: list[Mapping[str, object]] = [top]
    missing: list[str] = []
    seen = {_norm(_entry_name(top))}
    queue = sorted(extract_measure_refs(_code_of(top)))
    while queue:
        ref = queue.pop(0)
        if ref in seen:
            continue
        seen.add(ref)
        entry = index.entry_by_name.get(ref)
        if entry is None:
            missing.append(ref)
            continue
        members.append(entry)
        queue.extend(sorted(extract_measure_refs(_code_of(entry))))
    return members, missing


def _read_columns(
    index: _Index, members: list[Mapping[str, object]]
) -> tuple[dict[str, set[str]], list[str]]:
    """Per fact, the normalized columns the members read through its qualifier, and the
    reasons the members cannot be placed on a union (a dimension, an unknown table, a column
    the fact's view does not have). The facts named are returned whatever the blockers.
    """
    read: dict[str, set[str]] = {}
    blockers: list[str] = []
    for member in members:
        for table, col in sorted(extract_qualified_refs(_code_of(member))):
            kind, key = index.owners.own(table)
            if kind == _FACT and key is not None:
                read.setdefault(key, set()).add(col)
                if col not in index.known_facts[key]:
                    blockers.append(
                        f"{_entry_name(member)} reads {key}[{col}], which is not a column "
                        f"of {key}'s source view"
                    )
            elif kind == _DIM:
                blockers.append(
                    f"{_entry_name(member)} reads dimension column {table}[{col}] — "
                    "its join is not on the union"
                )
            else:
                blockers.append(
                    f"{_entry_name(member)} reads {table}[{col}], which no fact view "
                    "or dimension table exposes"
                )
    return read, blockers


def _judge(
    index: _Index, name: str, entry: Mapping[str, object]
) -> tuple[_Candidate | None, dict[str, object] | None]:
    """A candidate for one measure, or a deferral ``{facts, measures, reason}``; None when the
    measure does not read two facts."""
    members, missing = _closure(index, entry)
    read, blockers = _read_columns(index, members)
    facts = sorted(read)
    if len(facts) < 2:
        # Not a two-fact measure (whatever dimension or unknown names it also reads).
        return None, None

    def defer(reason: str, facts: list[str] | None = None):
        return None, {"facts": facts or [], "measures": [name], "reason": reason}

    if len(facts) > 2:
        return defer(
            f"columns span {len(facts)} facts — no two-fact cover (needs a 3+ fact union)",
            facts,
        )
    if missing:
        return defer(
            f"references measure(s) the model does not define: {sorted(missing)}", facts
        )
    if blockers:
        return defer(blockers[0], facts)
    a, b = facts
    shared = _shared_grain(index, a, b)
    if not shared:
        return defer("the two facts share no grain column", facts)
    if not _grain_is_comparable(shared):
        return defer(
            "shared grain has no period column and a second column — the view cannot be "
            "compared with Power BI",
            facts,
        )
    # A column that exists on both facts is a shared grain column or it is refused, even
    # when only one fact's measure reads it (the rule the module documents).
    both = sorted(
        c
        for c in (index.known_facts[a] & index.known_facts[b])
        if c not in shared and (c in read.get(a, ()) or c in read.get(b, ()))
    )
    if both:
        return defer(
            f"column {both[0]} exists on both facts but is not a shared grain column",
            facts,
        )
    for member in members:
        why = _unsafe_reason(_code_of(member))
        if why:
            return defer(f"{_entry_name(member)} {why}", facts)
    owned = {f: sorted(read[f] - set(shared)) for f in (a, b)}
    cand = _Candidate(name, entry, (a, b), owned, shared, members)
    return cand, None


def _own_name(index: _Index, fact: str, col: str) -> str:
    """The fact's own spelling of a normalized column (group-by, then aggregate names)."""
    info = index.mquery[fact]
    for c in info.group_by_columns or []:
        if _norm(c) == col:
            return c
    for agg in info.aggregate_columns or []:
        for field_name in ("source_col", "name"):
            value = str((agg or {}).get(field_name) or "")
            if value and _norm(value) == col:
                return value
    for calc in info.calculated_columns or []:
        if isinstance(calc, dict) and _norm(str(calc.get("name") or "")) == col:
            return str(calc["name"])
    return col


def _drop_bucket_clashes(bucket: _Bucket, limitations: list[dict]) -> None:
    """Across the bucket, a column read from BOTH facts (by different measures) would be one
    output column populated by both arms. Every measure touching such a column is refused.
    """
    a, b = bucket.pair
    read_a = {c for cand in bucket.candidates for c in cand.owned.get(a, [])}
    read_b = {c for cand in bucket.candidates for c in cand.owned.get(b, [])}
    clash = read_a & read_b
    if not clash:
        return
    kept: list[_Candidate] = []
    for cand in bucket.candidates:
        touched = set(cand.owned.get(a, [])) | set(cand.owned.get(b, []))
        if touched & clash:
            limitations.append(
                {
                    "facts": [a, b],
                    "measures": [cand.name],
                    "reason": (
                        f"column {sorted(touched & clash)[0]} is read from both facts by "
                        "different measures — one output column cannot hold both"
                    ),
                }
            )
        else:
            kept.append(cand)
    bucket.candidates = kept


def _combined_source(index: _Index, bucket: _Bucket) -> CombinedSource:
    a, b = bucket.pair
    grain = [_own_name(index, a, k) for k in bucket.shared]
    grain_b = [_own_name(index, b, k) for k in bucket.shared]
    out_names: list[str] = []
    columns: dict[str, dict[str, str]] = {a: {}, b: {}}
    for cand in bucket.candidates:
        for fact, cols in cand.owned.items():
            for col in cols:
                out = _own_name(index, fact, col)
                if out in columns[fact]:
                    continue
                # Output name = the fact's own spelling; the source column is the same.
                columns[fact][out] = out
                if out not in out_names:
                    out_names.append(out)
    return CombinedSource(
        facts=(a, b),
        grain=grain,
        grain_by_fact={a: grain, b: grain_b},
        out_names=out_names,
        columns_by_fact=columns,
    )


def _plan_bucket(
    pipeline: MetricViewPipeline, index: _Index, bucket: _Bucket, combined_key: str
) -> MetricViewSpec:
    cs = _combined_source(index, bucket)
    info = TableInfo(
        table_name=combined_key,
        source_table=combined_key,
        aggregate_columns=[{"name": n, "source_col": n} for n in cs.out_names],
        group_by_columns=list(cs.grain),
        calculated_columns=[],
        is_fact=True,
        full_sql="",
    )
    members: dict[int, Mapping[str, object]] = {}
    for cand in bucket.candidates:
        for member in cand.members:
            members[id(member)] = member
    dicts = list(members.values())
    spec = pipeline._process_table(combined_key, info, dicts)
    # The shared grain is the view's dimensions: a period and a second dimension, which
    # reconciliation (mapping_assembly) needs to compare the view with Power BI.
    taken = {str(d.get("name") or "").lower() for d in spec.dimensions}
    for col in cs.grain:
        if col.lower() not in taken:
            spec.dimensions.append(
                {
                    "name": col,
                    "expr": f"source.{col}",
                    "comment": f"{col} (shared grain of {', '.join(cs.facts)})",
                }
            )
            taken.add(col.lower())
    # The union's select list is the complete column set of the combined source.
    # Both spellings: dimensions are written in lower case, the union keeps the model's
    # case (Spark identifiers are case-insensitive, so both name the same column).
    select_names = list(cs.grain) + list(cs.out_names)
    spec.fact_columns = sorted(set(select_names) | {n.lower() for n in select_names})
    spec.source_table = combined_key
    spec.view_name = combined_key
    spec.source_sql = ""
    spec.comment = (
        f"Combined source at the shared grain of {', '.join(cs.facts)} (UNION ALL of "
        "their source views, each fact's filters applied). Validated by PBI reconciliation."
    )
    pipeline.combined_sources[combined_key] = cs
    logger.info(
        "[CrossTable] combined source %s from %s (%d member measure(s))",
        combined_key,
        list(cs.facts),
        len(dicts),
    )
    return spec


def plan_cross_table_sources(
    pipeline: MetricViewPipeline,
) -> tuple[dict[str, MetricViewSpec], list[dict[str, object]]]:
    """Build combined-source specs for cross-fact measures.

    Returns ``(new_specs, limitations)``. Each combined spec is keyed by its synthetic
    combined key; its source is recorded in ``pipeline.combined_sources`` and read by
    the source-layer builder. Fail-open: a bucket that raises is deferred, not emitted.
    """
    pipeline.combined_sources = getattr(pipeline, "combined_sources", {})
    if not read_from_source_layer(pipeline.config):
        # Without the source views the union would miss each fact's M filters.
        return {}, []
    index = _build_index(pipeline)
    buckets: dict[tuple[str, str], _Bucket] = {}
    limitations: list[dict[str, object]] = []
    for entry in pipeline.mapping:
        name = _entry_name(entry)
        if not name:
            continue
        cand, deferral = _judge(index, name, entry)
        if deferral is not None:
            limitations.append(deferral)
        if cand is None:
            continue
        bucket = buckets.setdefault(
            cand.pair, _Bucket(pair=cand.pair, shared=cand.shared)
        )
        bucket.candidates.append(cand)

    new_specs: dict[str, MetricViewSpec] = {}
    for pair, bucket in buckets.items():
        _drop_bucket_clashes(bucket, limitations)
        if not bucket.candidates:
            continue
        combined_key = COMBINED_PREFIX + "_".join(
            _norm(f).replace(".", "_") for f in pair
        )
        try:
            spec = _plan_bucket(pipeline, index, bucket, combined_key)
        except Exception as e:  # noqa: BLE001 — never break generation
            logger.warning("[CrossTable] pair %s deferred (error: %s)", pair, e)
            limitations.append(
                {
                    "facts": list(pair),
                    "measures": [c.name for c in bucket.candidates],
                    "reason": f"error: {e}",
                }
            )
            continue
        new_specs[combined_key] = spec
    return new_specs, limitations
