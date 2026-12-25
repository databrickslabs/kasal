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
    members; a member is copied with its references to the two facts rewritten
    to the union's column names, and translated by the normal translator;
  * the members read, in total, exactly two facts, through TABLE-QUALIFIED
    references (``FactA[x]``): a bare ``[Measure]`` is followed, not counted as a
    column, and an unqualified or unknown column is never guessed;
  * every column a member reads resolves on its fact's source view (checked against
    the real columns when known, else the parsed ones);
  * a column both facts have that is not shared grain is exposed per fact under
    its own name (``<col>__<fact>``), so an arm never reads the other fact's values;
  * a dimension both facts join under the same dimension column is CONFORMED: each
    arm exposes its own key under one union name, and the combined view declares
    the join once on that name. A dimension only one fact joins refuses the
    measures that read it;
  * a CALCULATE whose filters are literal predicates on a conformed dimension is
    accepted; filters on other tables, FILTER, ALL, time intelligence, selector
    logic and row iterators are refused.

Why the union is exact for the measures it accepts:
  * It ADDS rows, it never joins, so no fact row is multiplied. A conformed
    dimension join is a lookup of each arm's own key, so it does not multiply rows.
  * A fact column is populated only by the arm of its own fact; the other arm
    carries ``NULL``. Every SQL aggregate ignores NULL (SUM, AVG, MIN, MAX,
    COUNT(col), COUNT(DISTINCT col)), so over the union each aggregate of a
    fact column equals the same aggregate over that fact alone. A ratio of such
    aggregates is then exact too.
  * Each arm reads the fact's SOURCE VIEW (read mode), so the Power Query filters
    and transformations of that fact are already applied.

Gates, all required (in ``pipeline._plan_cross_table_specs``):
  * the reconciliation loop is active (PBI validates the numbers cell by cell);
  * ``cross_table_union_sources`` is on (default off);
  * read mode is on (each fact's source view carries its filters/transforms).
Shared grain, for a pair (A, B): the group-by columns both facts have, non-empty,
holding a period column and at least one other column, so the view can be
compared with Power BI (reconciliation/mapping_assembly).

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
from .measure_allocator import (
    _norm,
    _Owners,
    _real_or_parsed,
    build_fact_column_index,
    build_fact_grain_index,
    extract_measure_refs,
    extract_qualified_refs,
)
from .measure_owners import _DIM, _FACT
from .source_layer_binding import read_from_source_layer

if TYPE_CHECKING:
    from .pipeline_port import PipelinePort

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
_CALC_CALL = re.compile(r"\bCALCULATE\s*\(", re.IGNORECASE)
# One CALCULATE filter argument: a literal predicate on a column of a named table.
_LITERAL_FILTER = re.compile(
    r"^\s*(?:'([^']+)'|([A-Za-z_]\w*))\s*\[[^\]]+\]\s*(?:=|<>|<=|>=|<|>)\s*"
    r"(?:\"[^\"]*\"|-?[\d.]+|TRUE\(\)|FALSE\(\))\s*$",
    re.IGNORECASE,
)
# A table-qualified column reference: 'Table'[col] or Table[col].
_QUAL_REF = re.compile(r"(?:'([^']+)'|\b([A-Za-z_][\w\.]*))\s*\[([^\]]+)\]")
# A join's ON clause between the view's source and one dimension: source.k = alias.d.
_JOIN_ON = re.compile(r"^\s*source\.(\w+)\s*=\s*(\w+)\.(\w+)\s*$", re.IGNORECASE)
_JOIN_ON_REV = re.compile(r"^\s*(\w+)\.(\w+)\s*=\s*source\.(\w+)\s*$", re.IGNORECASE)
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
            f"{own} AS {out}"
            for own, out in zip(cs.grain_by_fact[fact], cs.grain, strict=False)
        ]
        owned = cs.columns_by_fact[fact]
        select.extend(
            f"{owned[out]} AS {out}" if out in owned else f"NULL AS {out}"
            for out in cs.out_names
        )
        arms.append("SELECT\n  " + ",\n  ".join(select) + f"\nFROM {view_of(fact)}")
    return "\nUNION ALL\n".join(arms)


@dataclass
class _Index:
    mquery: Mapping[str, TableInfo]
    owners: _Owners  # table-qualifier -> fact / dimension / unknown
    known_facts: dict[str, set[str]]  # true facts whose columns are known (normalized)
    grain: dict[str, list[str]]  # fact -> group-by names (original case)
    joins: dict[str, list[dict]]  # fact -> the joins its spec declares
    entry_by_name: dict[str, Mapping[str, object]]  # normalized measure name -> entry


@dataclass
class _Conformed:
    """A dimension both facts join under the same dimension column."""

    alias: str  # the dimension's name in the view (its normalized table name)
    source: str  # the dimension view
    dim_col: str  # the dimension's key column
    key: dict[str, str]  # fact -> its own column that joins the dimension
    out: str  # the union column that carries the key in both arms


@dataclass
class _Pair:
    """What two facts share: the shared grain, the renamed columns, the conformed dimensions."""

    facts: tuple[str, str]
    shared: list[str]  # normalized shared grain, in the first fact's order
    conformed: dict[str, _Conformed]  # normalized dimension name -> conformed dimension
    rename: dict[tuple[str, str], str]  # (fact, normalized col) -> union name


@dataclass
class _Candidate:
    name: str
    entry: Mapping[str, object]
    pair: tuple[str, str]
    owned: dict[str, list[str]]  # fact -> normalized columns the members read from it
    dims: set[str]  # conformed dimensions the members read
    members: list[Mapping[str, object]]  # the measure and every measure it references


@dataclass
class _Bucket:
    pair: _Pair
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


def _build_index(pipeline: PipelinePort) -> _Index:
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
    specs = getattr(pipeline, "all_specs", None) or {}
    joins = {
        k: list(getattr(specs[k], "joins", None) or [])
        for k in true_facts
        if k in specs
    }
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
        joins=joins,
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


def _parse_join(join: Mapping[str, object]) -> tuple[str, str, str] | None:
    """(fact key column, dimension alias, dimension column) of a single-column join, or None."""
    on = str(join.get("join_on") or join.get("on") or "")
    m = _JOIN_ON.match(on)
    if m:
        return m.group(1), m.group(2), m.group(3)
    m = _JOIN_ON_REV.match(on)
    if m:
        return m.group(3), m.group(1), m.group(2)
    return None


def _conformed_dims(index: _Index, a: str, b: str) -> dict[str, _Conformed]:
    """Dimensions both facts join: the same view, the same dimension column."""
    out: dict[str, _Conformed] = {}
    for ja in index.joins.get(a, []):
        parsed_a = _parse_join(ja)
        if parsed_a is None:
            continue
        key_a, alias, dim_col = parsed_a
        norm_alias = _norm(alias)
        if norm_alias in out:
            continue
        for jb in index.joins.get(b, []):
            if str(jb.get("source")) != str(ja.get("source")):
                continue
            parsed_b = _parse_join(jb)
            if parsed_b is None or parsed_b[1].lower() != alias.lower():
                continue
            if parsed_b[2].lower() != dim_col.lower():
                continue
            out[norm_alias] = _Conformed(
                alias=norm_alias,
                source=str(ja.get("source")),
                dim_col=dim_col,
                key={a: key_a, b: parsed_b[0]},
                out=re.sub(r"\W+", "_", f"{norm_alias}_{dim_col}").lower(),
            )
            break
    return out


def _pair_plan(index: _Index, a: str, b: str) -> _Pair:
    shared = _shared_grain(index, a, b)
    both = sorted(
        c for c in index.known_facts[a] & index.known_facts[b] if c not in shared
    )
    rename = {
        (fact, col): f"{_own_name(index, fact, col)}__{_norm(fact)}"
        for col in both
        for fact in (a, b)
    }
    return _Pair(
        facts=(a, b),
        shared=shared,
        conformed=_conformed_dims(index, a, b),
        rename=rename,
    )


def _allowed_filter_predicate(arg: str, allowed: set[str]) -> bool:
    m = _LITERAL_FILTER.match(arg)
    if not m:
        return False
    return _norm(m.group(1) or m.group(2)) in allowed


def _split_call(dax: str, open_idx: int) -> tuple[list[str], int] | None:
    """The top-level arguments of the call whose ``(`` is at ``open_idx``, and the index of
    its closing ``)``; None when the call does not close."""
    args: list[str] = []
    depth = 0
    quote = ""
    start = open_idx + 1
    for i in range(open_idx, len(dax)):
        ch = dax[i]
        if quote:
            if ch == quote:
                quote = ""
        elif ch in "\"'":
            quote = ch
        elif ch in "([{":
            depth += 1
        elif ch in ")]}":
            depth -= 1
            if depth == 0:
                args.append(dax[start:i])
                return args, i
        elif ch == "," and depth == 1:
            args.append(dax[start:i])
            start = i + 1
    return None


def _accept_dim_calculates(dax: str, allowed: set[str]) -> str:
    """The DAX with each CALCULATE whose filters are all literal predicates on an allowed
    (conformed) dimension replaced by the measure placeholder ``[measure]``."""
    out: list[str] = []
    pos = 0
    for m in _CALC_CALL.finditer(dax):
        if m.start() < pos:
            continue
        parsed = _split_call(dax, m.end() - 1)
        if parsed is None:
            continue
        args, end = parsed
        if len(args) >= 2 and all(
            _allowed_filter_predicate(a, allowed) for a in args[1:]
        ):
            out.append(dax[pos : m.start()])
            out.append("[measure]")
            pos = end + 1
    out.append(dax[pos:])
    return "".join(out)


def _unsafe_reason(dax: str, allowed: set[str] | None = None) -> str | None:
    """Why the union would change the measure's meaning, or None."""
    dax = _CALC_WRAPPER.sub("[measure]", dax)
    dax = _accept_dim_calculates(dax, allowed or set())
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
) -> tuple[dict[str, set[str]], set[str], list[str]]:
    """Per fact, the normalized columns the members read through its qualifier; the
    dimension tables they read (normalized); and the reasons the members cannot be placed
    (a column the fact's view does not have, a table nothing exposes). The facts named are
    returned whatever the blockers."""
    read: dict[str, set[str]] = {}
    dims: set[str] = set()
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
                dims.add(table)
            else:
                blockers.append(
                    f"{_entry_name(member)} reads {table}[{col}], which no fact view "
                    "or dimension table exposes"
                )
    return read, dims, blockers


def _judge(
    index: _Index,
    name: str,
    entry: Mapping[str, object],
    pair_of: Callable[[str, str], _Pair],
) -> tuple[_Candidate | None, dict[str, object] | None]:
    """A candidate for one measure, or a deferral ``{facts, measures, reason}``; None when the
    measure does not read two facts."""
    members, missing = _closure(index, entry)
    read, dims, blockers = _read_columns(index, members)
    facts = sorted(read)
    if len(facts) < 2:
        # Not a two-fact measure (whatever dimension or unknown names it also reads).
        return None, None

    def defer(
        reason: str, facts: list[str] | None = None
    ) -> tuple[None, dict[str, object]]:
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
    pair = pair_of(a, b)
    if not pair.shared:
        return defer("the two facts share no grain column", facts)
    if not _grain_is_comparable(pair.shared):
        return defer(
            "shared grain has no period column and a second column — the view cannot be "
            "compared with Power BI",
            facts,
        )
    unjoined = sorted(d for d in dims if d not in pair.conformed)
    if unjoined:
        return defer(
            f"reads dimension {unjoined[0]}, which the two facts do not both join under "
            "the same key",
            facts,
        )
    for member in members:
        why = _unsafe_reason(_code_of(member), set(pair.conformed))
        if why:
            return defer(f"{_entry_name(member)} {why}", facts)
    owned = {f: sorted(read[f] - set(pair.shared)) for f in (a, b)}
    cand = _Candidate(name, entry, (a, b), owned, set(dims), members)
    return cand, None


def _rewrite_renamed(index: _Index, pair: _Pair, dax: str) -> str:
    """The DAX with each reference to a renamed fact column pointing at the union's name."""

    def sub(m: re.Match[str]) -> str:
        table = m.group(1) or m.group(2)
        kind, key = index.owners.own(_norm(table))
        if kind != _FACT or key is None:
            return m.group(0)
        col = _norm(m.group(3))
        new = pair.rename.get((key, col))
        if new is None:
            return m.group(0)
        whole = m.group(0)
        return whole[: whole.rfind("[")] + f"[{new}]"

    return _QUAL_REF.sub(sub, dax)


def _combined_source(index: _Index, bucket: _Bucket) -> CombinedSource:
    pair = bucket.pair
    a, b = pair.facts
    grain = [_own_name(index, a, k) for k in pair.shared]
    grain_b = [_own_name(index, b, k) for k in pair.shared]
    out_names: list[str] = []
    columns: dict[str, dict[str, str]] = {a: {}, b: {}}

    def add(fact: str, out: str, own: str) -> None:
        columns[fact][out] = own
        if out not in out_names:
            out_names.append(out)

    for cand in bucket.candidates:
        for fact, cols in cand.owned.items():
            for col in cols:
                own = _own_name(index, fact, col)
                add(fact, pair.rename.get((fact, col), own), own)
        for alias in sorted(cand.dims):
            conformed = pair.conformed[alias]
            for fact in (a, b):
                add(fact, conformed.out, conformed.key[fact])
    return CombinedSource(
        facts=(a, b),
        grain=grain,
        grain_by_fact={a: grain, b: grain_b},
        out_names=out_names,
        columns_by_fact=columns,
    )


def _joins_for(bucket: _Bucket, combined_key: str) -> list[dict]:
    """The conformed dimension joins the bucket's members read, declared once on the union."""
    used: set[str] = set()
    for cand in bucket.candidates:
        used |= cand.dims
    return [
        {
            "name": c.alias,
            "source": c.source,
            "join_on": f"source.{c.out} = {c.alias}.{c.dim_col}",
            "dim_columns": [],
        }
        for alias, c in sorted(bucket.pair.conformed.items())
        if alias in used
    ]


def _plan_bucket(
    pipeline: PipelinePort, index: _Index, bucket: _Bucket, combined_key: str
) -> MetricViewSpec:
    cs = _combined_source(index, bucket)
    # A conformed key is a join column, not a measure column: it is not summed.
    key_outs = {c.out for c in bucket.pair.conformed.values()}
    info = TableInfo(
        table_name=combined_key,
        source_table=combined_key,
        aggregate_columns=[
            {"name": n, "source_col": n} for n in cs.out_names if n not in key_outs
        ],
        group_by_columns=list(cs.grain),
        calculated_columns=[],
        is_fact=True,
        full_sql="",
    )
    members: dict[int, dict[str, object]] = {}
    for cand in bucket.candidates:
        for member in cand.members:
            if id(member) not in members:
                copy = dict(member)
                copy["dax_expression"] = _rewrite_renamed(
                    index, bucket.pair, _dax_of(member)
                )
                members[id(member)] = copy
    dicts = list(members.values())
    joins = _joins_for(bucket, combined_key)
    pipeline._enrichment_joins[combined_key] = joins
    try:
        spec = pipeline._process_table(combined_key, info, dicts)
    finally:
        pipeline._enrichment_joins.pop(combined_key, None)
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
        "[CrossTable] combined source %s from %s (%d member measure(s), %d dimension(s))",
        combined_key,
        list(cs.facts),
        len(dicts),
        len(joins),
    )
    return spec


def plan_cross_table_sources(
    pipeline: PipelinePort,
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
    plans: dict[tuple[str, str], _Pair] = {}

    def pair_of(a: str, b: str) -> _Pair:
        if (a, b) not in plans:
            plans[(a, b)] = _pair_plan(index, a, b)
        return plans[(a, b)]

    buckets: dict[tuple[str, str], _Bucket] = {}
    limitations: list[dict[str, object]] = []
    for entry in pipeline.mapping:
        name = _entry_name(entry)
        if not name:
            continue
        cand, deferral = _judge(index, name, entry, pair_of)
        if deferral is not None:
            limitations.append(deferral)
        if cand is None:
            continue
        bucket = buckets.setdefault(cand.pair, _Bucket(pair=pair_of(*cand.pair)))
        bucket.candidates.append(cand)

    new_specs: dict[str, MetricViewSpec] = {}
    for pair, bucket in buckets.items():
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
