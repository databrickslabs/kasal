"""Resolve PBI SWITCH-based measures into real per-fact-table SQL.

Split out of ``pipeline_config.py`` (which is over the file-size ceiling) as its
own seam: everything here is about turning one PBI measure whose DAX is a
``SELECTEDVALUE(...) + SWITCH(...)`` dispatcher — used to show several KPI
variants through one visual/matrix via a selector table — into a real,
deployable UCMV measure attributed to the correct fact table, instead of the
non-fact selector table (``Measures_Table``, ``OTC_MeasuresSlicer``, ...) the
raw extraction always allocates the dispatcher measure to.

``to_snake_case`` is duplicated locally (see ``_to_snake_case`` below, same
logic as ``pipeline_config.to_snake_case``) rather than imported from there,
so this module has NO dependency on ``pipeline_config`` at all —
``pipeline_config.build_config`` is what calls INTO this module's
``derive_switch_decompositions``/``derive_geo_switch_decompositions``, and
``pipeline_config.py`` is also loaded standalone, by file path, via
``generate_config.py``'s CLI fallback (see that module's docstring), where it
has no real parent package — an import back from here to there would raise
``ModuleNotFoundError`` in that context. Keeping this module a self-contained
leaf avoids the cycle entirely instead of working around it.
"""

from __future__ import annotations

import re
from collections import defaultdict


def _to_snake_case(name: str) -> str:
    """Convert PascalCase/camelCase/mixed to snake_case.

    Kept identical to (and independently of) ``pipeline_config.to_snake_case``
    — see this module's own docstring for why it isn't imported from there.
    """
    s = re.sub(r"%", "_pct", name)
    s = re.sub(r"([A-Z]+)([A-Z][a-z])", r"\1_\2", s)
    s = re.sub(r"([a-z\d])([A-Z])", r"\1_\2", s)
    s = re.sub(r"[\s\-]+", "_", s)
    return s.lower().strip("_")


# Kept identical to (and independently of, per this module's own docstring)
# ``pipeline_config_generator_tool._DAX_TABLE_REF`` — a `Table[` or `'Table
# Name'[` reference.
_DAX_TABLE_REF = re.compile(r"(?:'([^']+)'|(\w+))\s*\[")


def _real_fact_table(dax: str, home_table: str, fact_tables: "set[str] | None") -> str:
    """The real fact table a measure's DAX draws from, falling back to its
    PBI home table.

    Both SWITCH branches and geo-selectors were, before this, allocated to
    whatever ``table_name`` the REFERENCED (or geo-selector) measure happens
    to be *defined* on — which, in a holder-pattern model where most business
    measures live on one shared ``Measures_Table``/``OTC_MeasuresSlicer``,
    is almost never a fact table. ``table_processor.py``'s Step 6 only reads
    ``switch_decompositions[table_key]`` for the table it is CURRENTLY
    processing, and a holder table is never itself processed (no warehouse
    source) — so every decomposition parked there was silently orphaned,
    never reaching any emitted view. This mirrors
    ``PipelineConfigGeneratorTool._resolve_measure_allocations``'s re-homing
    for ordinary (non-SWITCH) measures: scan the DAX for real
    ``Table[Column]`` references against the known fact-table set, and prefer
    the first match over the raw home table.
    """
    if fact_tables:
        if home_table in fact_tables:
            return home_table
        for m in _DAX_TABLE_REF.finditer(dax or ""):
            raw = (m.group(1) or m.group(2) or "").strip()
            if raw in fact_tables:
                return raw
    return home_table


def _extract_switch_branches(dax: str) -> list[dict]:
    """Parse named ``SWITCH(TRUE(), var="value", expr, ...)`` branches from DAX.

    Only matches the shape where each branch's condition is a clean
    ``variable = "literal"`` equality — used by ``derive_filter_sets`` (in
    ``pipeline_config.py``) to recover a selector's value list. Most of this
    report's own SWITCH measures branch on an arbitrary boolean condition
    instead (see ``_switch_result_candidates``), so this often returns empty —
    that's expected, not a bug.
    """
    branches: list[dict] = []
    switch_match = re.search(
        r"SWITCH\s*\(\s*TRUE\s*\(\s*\)\s*,\s*(.+)",
        dax,
        re.IGNORECASE | re.DOTALL,
    )
    if not switch_match:
        return branches

    body = switch_match.group(1)
    branch_re = re.compile(
        r'(\w+)\s*=\s*"([^"]+)"\s*,\s*([^,]+?)(?=,\s*\w+\s*=\s*"|$)',
        re.DOTALL,
    )
    for bm in branch_re.finditer(body):
        branches.append(
            {
                "variable": bm.group(1),
                "case_value": bm.group(2),
                "dax_snippet": bm.group(3).strip().rstrip(",").strip()[:200],
            }
        )
    return branches


def _calculate_branch_bodies(text: str) -> list[str]:
    """Return the balanced inner text of every top-level ``CALCULATE( ... )``."""
    bodies: list[str] = []
    for m in re.finditer(r"CALCULATE\s*\(", text, re.IGNORECASE):
        start = m.end()
        depth = 1
        pos = start
        while pos < len(text) and depth > 0:
            if text[pos] == "(":
                depth += 1
            elif text[pos] == ")":
                depth -= 1
                if depth == 0:
                    bodies.append(text[start:pos])
                    break
            pos += 1
    return bodies


def derive_geo_switch_decompositions(
    measures: list[dict], fact_tables: "set[str] | None" = None
) -> dict[str, list[dict]]:
    """Detect plant/company geo-selector SWITCH measures and emit BOTH branches.

    Shape (no SELECTEDVALUE — that's the parameterized case handled by
    ``derive_switch_decompositions``):
        SWITCH(TRUE(),
               Or(ISFILTERED(dim[plant_desc]), HASONEVALUE(dim[plant])),
               CALCULATE(<agg>, … creg_type="Plant"),      -- branch A (plant)
               CALCULATE(<agg>, … creg_type="Company Code"))-- branch B (company)

    A UC metric view has no slicer context, so the single PBI SWITCH measure must
    become TWO static measures — ``plant_<base>`` and ``company_<base>`` — matching
    the ground truth. Each branch is resolved to real SQL via the same
    ``_resolve_referenced_measure_dax`` used for measure-refs, so downstream
    dependents (which reference the parent by name) still resolve, and the second
    (company) variant — previously dropped entirely — is now emitted.

    Returns ``{table: [ {name, raw_expr, comment}, ... ]}`` list-format entries
    (real SQL, not skeletons), mergeable into ``switch_decompositions``.
    """
    out: dict[str, list[dict]] = defaultdict(list)

    for m in measures:
        dax = m.get("expression", "") or ""
        name = m.get("original_name") or m.get("measure_name", "")
        home_table = m.get("table_name", "") or m.get("proposed_allocation", "")
        table = _real_fact_table(dax, home_table, fact_tables)
        if not dax or not name:
            continue
        du = dax.upper()
        # geo-selector: SWITCH(TRUE(), …) whose condition tests plant filter state
        if not re.search(r"SWITCH\s*\(\s*TRUE\s*\(\s*\)", du):
            continue
        if not re.search(r"ISFILTERED|HASONEVALUE", du):
            continue
        # Strip var…return scaffolding so the branch CALCULATEs are the ones found.
        body = dax
        _ret = re.search(r"\breturn\b\s*(.+)$", body, re.IGNORECASE | re.DOTALL)
        if _ret and re.match(r"(?is)^\s*var\s+", body):
            body = _ret.group(1)
        branches = _calculate_branch_bodies(body)
        if len(branches) < 2:
            continue  # need at least a plant + company branch

        # Base measure name → strip a leading Plant_Comp / Plant_Company token and
        # the geo word, so `Plant_Comp KBI_Value_Actual` → `kbi_value_actual`.
        base = re.sub(r"(?i)^\s*plant[_ ]?comp(?:any)?[_ ]*", "", name).strip()
        base_snake = _to_snake_case(base) or _to_snake_case(name)

        emitted = []
        for label, branch in (("plant", branches[0]), ("company", branches[1])):
            resolved = _resolve_referenced_measure_dax(f"CALCULATE({branch})")
            if not resolved:
                continue
            base_expr = resolved["base_expr"]
            filters = resolved["base_filters"]
            sql = base_expr
            if filters:
                sql = f"{base_expr} FILTER (WHERE {' AND '.join(filters)})"  # joins predicates built with escaped literals — nosemgrep: tmp.databricks.sql-injection.fstring-where
            emitted.append(
                {
                    "name": f"{label}_{base_snake}",
                    # Both plant/company variants inherit the PARENT PBI
                    # measure's true name for visual-usage matching — neither
                    # is itself a distinct PBI field, but if the parent is
                    # drawn/filtered somewhere, both derived variants are a
                    # reasonable approximation of "used there too."
                    "original_name": name,
                    "raw_expr": sql,
                    "comment": f"{label.capitalize()} branch of geo-selector SWITCH [{name}]",
                    # dimension_conditional: resolved by whether `plant` is
                    # present in the query's own grouping, not by a selector
                    # VALUE — matches dqa/kpi_reconciliation's own pbi_kind
                    # for exactly this ft_qse-style plant/company shape.
                    "pbi_kind": "dimension_conditional",
                    "pbi_sources": [name],
                    "pbi_operator": "passthrough",
                }
            )
        # Only emit when BOTH branches resolved — a half-decomposition would be
        # worse than leaving the parent measure to the normal path.
        if len(emitted) == 2:
            out[table].extend(emitted)

    return dict(out)


def _resolve_referenced_measure_dax(dax: str) -> dict | None:
    """PROP-1: transpile a REFERENCED measure's DAX into a UCMV ``base_expr``
    (+ ``base_filters``) so ``[MeasureRef]`` resolutions carry real SQL instead of
    a ``TODO`` placeholder.

    Handles the concrete shapes seen in the reference model (and common elsewhere):
      * numeric constant                     → base_expr = the number
      * ``SUM(T[col])`` / ``SUMX(T, T[col])`` → base_expr = ``SUM(source.col)``
      * ``CALCULATE(SUM(T[col]), T[a]="x", …)`` → base_expr + base_filters
      * ``SWITCH(TRUE(), <cond>, CALCULATE(...), CALCULATE(...))`` (plant-vs-company
        selector) → the FIRST CALCULATE branch (the default the GT also picks)

    Returns ``{'base_expr': str, 'base_filters': [str]}`` or ``None`` when the DAX
    is not one of these self-contained aggregate shapes (caller then keeps a TODO).
    """
    if not dax or _EXTERNAL_MEASURE.search(dax):
        return None  # a measure of another model has no SQL here
    if is_presence_switch(dax):
        # A dimension-conditional SWITCH: branch B, the unfiltered branch (see
        # geo_selector_split). A presence SWITCH that does not split resolves to nothing.
        split = geo_selector_split(dax)
        return split["absent"] if split else None
    d = dax.strip()

    # Strip leading slicer-scalar scaffolding vars before locating the aggregate.
    # Measures on the _BP/_PY side carry `var std = CALCULATE([F_Start_date]) var
    # etd = CALCULATE([F_End_date]) return <real expr>` — those date-window vars
    # are display scaffolding (ignored elsewhere in the pipeline). If we don't
    # drop them, the FIRST CALCULATE( found is `CALCULATE([F_Start_date])` (the
    # scaffolding), not the real aggregate branch, and resolution fails — which is
    # exactly why the _BP twins dropped while the scaffolding-free _Actual twins
    # resolved. Cut to the RETURN body so the aggregate is the first CALCULATE.
    _ret = re.search(r"\breturn\b\s*(.+)$", d, re.IGNORECASE | re.DOTALL)
    if _ret and re.match(r"(?is)^\s*var\s+", d):
        d = _ret.group(1).strip()

    # Constant (e.g. AVG_KBI_Div_Factor's effective value is 1 in the GT).
    if re.fullmatch(r"-?\d+(?:\.\d+)?", d):
        return {"base_expr": d, "base_filters": []}

    def _first_calculate_body(text: str) -> str | None:
        """Return the balanced inner text of the FIRST ``CALCULATE( ... )``."""
        cm = re.search(r"CALCULATE\s*\(", text, re.IGNORECASE)
        if not cm:
            return None
        start = cm.end()
        depth = 1
        pos = start
        while pos < len(text) and depth > 0:
            if text[pos] == "(":
                depth += 1
            elif text[pos] == ")":
                depth -= 1
                if depth == 0:
                    return text[start:pos]
            pos += 1
        return text[start:pos]

    # If it's a SWITCH selector (or any wrapper containing CALCULATE), resolve to
    # the FIRST CALCULATE(...) branch — the plant/default branch the ground truth
    # picks. Bound the parse to that single balanced CALCULATE so a second branch's
    # filters (e.g. "Company Code") don't leak into this resolution.
    if re.match(r"(?is)^\s*(?:var\s+.*?return\s+)?switch\s*\(", d) or (
        "CALCULATE" in d.upper() and not re.match(r"(?is)^\s*CALCULATE\s*\(", d)
    ):
        body = _first_calculate_body(d)
        if body is not None:
            inner = body
        else:
            inner = d
    else:
        # CALCULATE(SUM(T[col]), <filter>, ...)  — take its balanced body
        body = _first_calculate_body(d)
        inner = body if body is not None else d

    # Aggregate over Table[Column]  →  SUM(source.col)
    agg = re.search(
        r"\b(SUM|SUMX|AVERAGE|MIN|MAX|COUNT|DISTINCTCOUNT)\s*\("
        r"(?:\s*\w+\s*,\s*)?"  # SUMX(Table, ...) optional table arg
        r"(?:'[^']+'|\w+)\[(\w+)\]",  # Table[col] / 'Table Name'[col]
        inner,
        re.IGNORECASE,
    )
    if not agg:
        # Also handle the SUMX(FILTER(fact, <pred>), fact[col]) shape, where the
        # first arg is a FILTER(...) table rather than a bare table — the column
        # is the FINAL Table[col] argument. (Plant/Company KBI selectors on the
        # _BP side use this shape, unlike the _Actual side's CALCULATE(SUM,…).)
        agg = re.search(
            r"\b(SUMX|COUNTX|AVERAGEX)\s*\(\s*FILTER\s*\(.*\)\s*,\s*"
            r"(?:'[^']+'|\w+)\[(\w+)\]\s*\)",
            inner,
            re.IGNORECASE | re.DOTALL,
        )
        if not agg:
            return None
    func = agg.group(1).upper()
    spark_func = {
        "SUMX": "SUM",
        "COUNTX": "COUNT",
        "AVERAGEX": "AVG",
        "DISTINCTCOUNT": "COUNT_DISTINCT",
    }.get(func, func)
    col = _to_snake_case(agg.group(2))
    base_expr = f"{spark_func}(source.{col})"

    # Equality filters T[a] = "x" → a = 'x', escaped as Databricks reads it (\' and \\)
    filters: list[str] = []
    for fm in re.finditer(
        r"""(?:'[^']+'|\w+)\[(\w+)\]\s*=\s*("[^"]*"|'[^']*'|-?\d+(?:\.\d+)?)""",
        inner,
    ):
        fcol = _to_snake_case(fm.group(1))
        val = fm.group(2)
        if val[0] in "\"'":
            val = "'" + val[1:-1].replace("\\", "\\\\").replace("'", "\\'") + "'"
        filters.append(f"{fcol} = {val}")

    return {"base_expr": base_expr, "base_filters": filters}


def _parse_dax_vars(dax: str) -> dict[str, str]:
    """Extract ``VAR name = expr`` assignments from a DAX block (before RETURN)."""
    vars_map: dict[str, str] = {}
    for vm in re.finditer(
        r"VAR\s+(\w+)\s*=\s*(.+?)(?=\s+VAR\s+\w+\s*=|\s+RETURN\b|$)",
        dax,
        re.IGNORECASE | re.DOTALL,
    ):
        vars_map[vm.group(1)] = vm.group(2).strip()
    return vars_map


def _substitute_vars(expr: str, vars_map: dict[str, str], _depth: int = 0) -> str:
    """Inline ``_var`` tokens with their VAR definitions (bounded to avoid cycles)."""
    if _depth > 3 or not vars_map:
        return expr
    changed = False
    for name, val in vars_map.items():
        pattern = r"(?<![\w\[])" + re.escape(name) + r"(?![\w\]])"
        if re.search(pattern, expr):
            expr = re.sub(pattern, f"({val})", expr)
            changed = True
    return _substitute_vars(expr, vars_map, _depth + 1) if changed else expr


def _split_balanced_args(text: str) -> list[str]:
    """Split a comma-separated argument list on TOP-LEVEL commas only.

    Respects ``()``/``[]``/``{}`` nesting and quoted strings, so a comma inside
    ``{"OTC NPS","Cycle Time"}`` or a nested ``CALCULATE(...)`` doesn't split the
    argument in two.
    """
    args: list[str] = []
    depth = 0
    quote: str | None = None
    start = 0
    for i, ch in enumerate(text):
        if quote:
            if ch == quote:
                quote = None
            continue
        if ch in "\"'":
            quote = ch
        elif ch in "([{":
            depth += 1
        elif ch in ")]}":
            depth -= 1
        elif ch == "," and depth == 0:
            args.append(text[start:i].strip())
            start = i + 1
    args.append(text[start:].strip())
    return [a for a in args if a]


def _switch_result_candidates(dax: str) -> list[str]:
    """Result-expression candidates from a ``SWITCH(TRUE(), cond, result, ...)``.

    A ``SWITCH(TRUE(), ...)`` argument list alternates ``condition, result`` pairs
    with an optional trailing default (odd arg count). This model's own SWITCH
    measures often branch on a display/formatting condition (e.g. percentage
    scaling for certain KPIs) rather than on picking between different measures —
    confirmed live on ``ACT vs Target``: both branches reduce to the same
    ``_KPI - _Target`` formula, one of them ``*100``-scaled. So every RESULT
    candidate (not just the default) is a legitimate resolution attempt, tried in
    order — the first one that resolves via ``_resolve_switch_branch`` wins,
    mirroring ``_resolve_referenced_measure_dax``'s existing "first branch is the
    ground truth" convention for a plant/company SWITCH.
    """
    switch_match = re.search(
        r"SWITCH\s*\(\s*TRUE\s*\(\s*\)\s*,\s*(.+)\)\s*$",
        dax.strip(),
        re.IGNORECASE | re.DOTALL,
    )
    if not switch_match:
        return []
    args = _split_balanced_args(switch_match.group(1))
    # cond, result, cond, result, ..., [default] — results are odd indices
    # (0-based: 1, 3, 5, ...); a trailing unpaired arg is the default result.
    results = [args[i] for i in range(1, len(args), 2)]
    if len(args) % 2 == 1:
        results.append(args[-1])
    return results


_EQUALS_LITERAL = re.compile(r'^\s*(.+?)\s*=\s*"([^"]*)"\s*$', re.DOTALL)
_SELECTEDVALUE_REF = re.compile(
    r"^\s*SELECTEDVALUE\s*\(\s*'?([A-Za-z_][\w ]*)'?\[(\w+)\]\s*\)\s*$", re.IGNORECASE
)


def _selector_of(condition: str, variables: dict[str, str]) -> dict | None:
    """``{"table", "column", "value"}`` when a branch condition is exactly one comparison of
    a ``SELECTEDVALUE(T[c])`` (directly, or through a VAR bound to it) with one string
    literal; None for anything else (two selectors, a numeric or a compound test)."""
    match = _EQUALS_LITERAL.match(condition)
    if not match:
        return None
    left = match.group(1).strip()
    # DAX names are case-insensitive: ``X = "..."`` reads the variable declared as ``x``.
    bound = next((v for k, v in variables.items() if k.lower() == left.lower()), left)
    ref = _SELECTEDVALUE_REF.match(bound)
    if not ref:
        return None
    return {"table": ref.group(1), "column": ref.group(2), "value": match.group(2)}


def _switch_branch_selectors(dax: str) -> list[dict | None]:
    """One selector per entry of ``_switch_result_candidates`` (same order): the selector a
    ``SWITCH(TRUE(), cond, result, ...)`` branch is chosen by, or None when it cannot be read.
    """
    switch_match = re.search(
        r"SWITCH\s*\(\s*TRUE\s*\(\s*\)\s*,\s*(.+)\)\s*$",
        dax.strip(),
        re.IGNORECASE | re.DOTALL,
    )
    if not switch_match:
        return []
    args = _split_balanced_args(switch_match.group(1))
    variables = _parse_dax_vars(dax)
    selectors = [_selector_of(args[i], variables) for i in range(0, len(args) - 1, 2)]
    if len(args) % 2 == 1:
        selectors.append(None)  # the default result is chosen by no condition
    return selectors


def _selector_provenance(parent: str, resolved: dict) -> dict:
    """The provenance a decomposed SWITCH option is compared by. An option chosen by one
    selector literal is ``switch`` against the parent (the PBI measure) with that selector;
    any other option is ``unresolved`` (not compared), never the parent without a selector.
    """
    selector = resolved.get("selector")
    if not selector:
        return {"pbi_kind": "unresolved", "pbi_sources": [], "pbi_operator": None}
    return {
        "pbi_kind": "switch",
        "pbi_sources": [
            {
                "pbi_measure": parent,
                "switch_selector_table": selector["table"],
                "switch_selector_column": selector["column"],
                "switch_selector_value": selector["value"],
            }
        ],
        "pbi_operator": resolved["operator"],
    }


def _resolve_switch_branch(
    expanded_expr: str,
    measure_by_name: dict[str, dict],
    fact_tables: "set[str] | None" = None,
) -> dict | None:
    """Resolve a VAR-expanded SWITCH branch to real SQL + its real target table.

    Handles the two shapes confirmed live in this report's own SWITCH measures
    (and the only two ``dqa/kpi_reconciliation``'s own mapping schema models for a
    SWITCH branch): a single ``[MeasureName]`` passthrough (the branch just picks
    one already-defined measure verbatim), and a two-operand ``[A] - [B]`` / ``[A]
    + [B]`` composite (its ``composite`` pbi_kind, ``subtract``/``add``). Each
    referenced measure is resolved via the SAME ``_resolve_referenced_measure_dax``
    helper ``derive_measure_resolutions``/``derive_geo_switch_decompositions``
    already use — so a branch that references a measure this transpiler can already
    turn into SQL never needs a fresh resolver written for it. Anything else
    (three+ operands, non-additive arithmetic, a non-measure literal) returns
    ``None`` — the caller keeps a TODO, now carrying the expanded expression
    instead of the raw unexpanded snippet, which is still strictly more useful.
    """

    def _resolve_one(mrow: dict) -> dict | None:
        return _resolve_referenced_measure_dax(mrow.get("expression", "") or "")

    def _sql_with_filters(resolved: dict) -> str:
        sql: str = resolved["base_expr"]
        if resolved["base_filters"]:
            sql = f"{sql} FILTER (WHERE {' AND '.join(resolved['base_filters'])})"  # joins predicates built with escaped literals — nosemgrep: tmp.databricks.sql-injection.fstring-where
        return sql

    stripped = expanded_expr.strip()
    single = re.fullmatch(r"\(*\[([^\]]+)\]\)*", stripped)
    if single:
        mrow = measure_by_name.get(single.group(1))
        if not mrow:
            return None
        resolved = _resolve_one(mrow)
        if not resolved:
            return None
        return {
            "sql": _sql_with_filters(resolved),
            "table": _real_fact_table(
                mrow.get("expression", ""), mrow.get("table_name", ""), fact_tables
            ),
            "sources": [single.group(1)],
            # For the reconciliation mapping generator (pbi_ucmv_mapping.py):
            # a single passthrough IS the referenced PBI measure, verbatim.
            "kind": "direct",
            "operator": "passthrough",
        }

    op_match = re.fullmatch(
        r"\(*\[([^\]]+)\]\)*\s*([+-])\s*\(*\[([^\]]+)\]\)*", stripped
    )
    if op_match:
        a_name, op, b_name = op_match.group(1), op_match.group(2), op_match.group(3)
        a_row, b_row = measure_by_name.get(a_name), measure_by_name.get(b_name)
        if not a_row or not b_row:
            return None
        a_res = _resolve_one(a_row)
        b_res = _resolve_one(b_row)
        if not a_res or not b_res:
            return None
        sql = f"({_sql_with_filters(a_res)}) {op} ({_sql_with_filters(b_res)})"
        table = _real_fact_table(
            a_row.get("expression", ""), a_row.get("table_name", ""), fact_tables
        ) or _real_fact_table(
            b_row.get("expression", ""), b_row.get("table_name", ""), fact_tables
        )
        return {
            "sql": sql,
            "table": table,
            "sources": [a_name, b_name],
            "kind": "composite",
            "operator": "add" if op == "+" else "subtract",
        }

    return None


_EXTERNAL_MEASURE = re.compile(r"\bEXTERNALMEASURE\s*\(", re.IGNORECASE)
_MEASURE_REF = re.compile(r"(?<![\w'\]])\[([^\]]+)\]")


def reaches_external_measure(
    dax: str, measure_by_name: dict[str, dict], _seen: "set[str] | None" = None
) -> bool:
    """Whether ``dax`` reads an ``EXTERNALMEASURE(...)`` (a measure of another model, in
    DirectQuery to Analysis Services), directly or through the measures of this model it
    references, at any depth. Such a measure is not translatable, in part or in whole.
    """
    if _EXTERNAL_MEASURE.search(dax or ""):
        return True
    seen = _seen if _seen is not None else set()
    for ref in _MEASURE_REF.findall(dax or ""):
        if ref in seen or ref not in measure_by_name:
            continue
        seen.add(ref)
        if reaches_external_measure(
            measure_by_name[ref].get("expression", "") or "", measure_by_name, seen
        ):
            return True
    return False


def derive_switch_decompositions(
    measures: list[dict], fact_tables: "set[str] | None" = None
) -> dict[str, list[dict]]:
    """Detect SELECTEDVALUE+SWITCH measures and resolve each branch to real SQL.

    A SWITCH branch usually just selects one of the model's OTHER already-defined
    measures (or a simple two-measure composite) via VAR aliases — e.g. "ACT vs
    Target" -> ``_KPI - _Target`` where ``_KPI = [ACT]`` and ``_Target = [BP]``.
    Each branch is VAR-expanded and resolved via ``_resolve_switch_branch``, then
    allocated to the REAL fact table the referenced measure(s) live on — NOT the
    selector/slicer table (``OTC_MeasuresSlicer``, ``Measures_Table``, ...) the
    parent SWITCH measure itself was attributed to. That selector table has no
    warehouse source and is always skipped, which is what silently dropped every
    one of these decompositions from the final UCMV output before this fix: the
    branches were detected (``_detected_branches``) but never resolved to SQL,
    and even the raw skeleton was parked under a table that never survives to a
    deployable view.

    A SWITCH can branch for two different reasons, and this function tells them
    apart by what actually comes out, not by guessing from the DAX shape up
    front: some (confirmed live on ``ACT vs Target``) branch on a cosmetic
    condition — every candidate resolves to the SAME underlying value, just
    scaled/formatted differently — and collapse to ONE UCMV measure, same as
    before this change. Others genuinely dispatch between DIFFERENT KPIs shown
    through one shared visual (the pattern ``dqa/kpi_reconciliation`` was built
    for — e.g. a total_sc report's SWITCH selecting between EPL/OPL/Speed
    Losses) — ALL distinct resolutions are collected and each becomes its own
    UCMV measure, `<name>__<branch-label>`, instead of only ever emitting
    whichever branch happened to resolve first and silently losing the rest.
    """
    decompositions: dict[str, list[dict]] = defaultdict(list)
    measure_by_name = {
        m.get("measure_name", ""): m for m in measures if m.get("measure_name")
    }

    for m in measures:
        dax = m.get("expression", "") or ""
        name = m.get("measure_name", "")
        selector_table = m.get("table_name", "")

        if not dax:
            continue
        dax_upper = dax.upper()
        if "SELECTEDVALUE" not in dax_upper or "SWITCH" not in dax_upper:
            continue

        if reaches_external_measure(dax, measure_by_name):
            # An option that is another model's measure would be dropped while the others
            # translate: the whole SWITCH is left out, never decomposed in part.
            continue
        vars_map = _parse_dax_vars(dax)
        # Collect every DISTINCT resolution (dedup by SQL) instead of stopping
        # at the first — see docstring for why one vs. many matters.
        distinct: list[dict] = []
        seen_sql: set[str] = set()
        selectors = _switch_branch_selectors(dax)
        for index, candidate in enumerate(_switch_result_candidates(dax)):
            expanded = _substitute_vars(candidate, vars_map)
            resolved = _resolve_switch_branch(expanded, measure_by_name, fact_tables)
            if resolved and resolved["sql"] not in seen_sql:
                seen_sql.add(resolved["sql"])
                resolved["selector"] = (
                    selectors[index] if index < len(selectors) else None
                )
                distinct.append(resolved)

        # `derive_filter_sets` (in `pipeline_config.py`) reads `_detected_branches`
        # (the OLDER named-branch shape: `variable="value", expr`) off ONE entry
        # per measure when present, to recover a selector's value list —
        # best-effort, only populated when the DAX happens to use that shape
        # (most of this report's own SWITCHes branch on an arbitrary boolean
        # condition instead, per `_switch_result_candidates`'s docstring, so
        # this is often empty and that's fine).
        named_branches = _extract_switch_branches(dax)

        if len(distinct) <= 1:
            resolved = distinct[0] if distinct else None
            # `original_name` carries the TRUE PBI display name (not
            # snake_cased) — `_build_switch_measure` (pipeline.py) falls back
            # to `name` when this is absent, but visual-usage matching
            # (`visual_usage_annotator`) and the reconciliation mapping
            # generator (`pbi_ucmv_mapping.py`) both join on the real PBI
            # name, so omitting this silently breaks both for every
            # switch-resolved measure.
            entry: dict[str, object] = {
                "name": _to_snake_case(name),
                "original_name": name,
            }
            if resolved:
                entry["raw_expr"] = resolved["sql"]
                entry["comment"] = (
                    f"SWITCH measure [{name}] — resolved from {resolved['sources']}"
                )
                entry.update(_selector_provenance(name, resolved))
                target_table = resolved["table"] or selector_table
            else:
                entry["raw_expr"] = (
                    f"TODO: SQL expression for SWITCH measure '{name}' "
                    f"(DAX: {dax[:120]}...)"
                )
                entry["comment"] = f"SWITCH measure from {name}"
                target_table = selector_table
            if named_branches:
                entry["_detected_branches"] = named_branches
            decompositions[target_table].append(entry)
            continue

        # Genuinely N different KPIs behind one SWITCH — one UCMV measure per
        # distinct resolution, labeled by what it actually resolves from
        # (e.g. `act_vs_target__epl_actual`) since the branch's DAX condition
        # text is a display string, not a stable identifier.
        for i, resolved in enumerate(distinct):
            label = _to_snake_case("_".join(resolved["sources"])) or f"branch{i}"
            branch_name = f"{_to_snake_case(name)}__{label}"
            entry = {
                "name": branch_name,
                "original_name": name,
                "raw_expr": resolved["sql"],
                "comment": (
                    f"SWITCH branch of [{name}] — resolved from {resolved['sources']}"
                ),
                **_selector_provenance(name, resolved),
            }
            if i == 0 and named_branches:
                entry["_detected_branches"] = named_branches
            decompositions[resolved["table"] or selector_table].append(entry)

    return dict(decompositions)


# ═══════════════════════════════════════════════════════════════════════════
# Dimension-conditional SWITCH measures (ISFILTERED / HASONEVALUE)
# ═══════════════════════════════════════════════════════════════════════════
#
# ``SWITCH(TRUE(), Or(ISFILTERED(T[a]), HASONEVALUE(T[b])), <branch A>, <branch B>)``
# returns branch A only when the query filters or groups by table T. A metric view has
# no query context to test, so a measure that REFERENCES such a measure cannot choose a
# branch from the DAX; see ``geo_selector_split`` for the choice made.

_SWITCH_TRUE_HEAD = re.compile(r"\s*switch\s*\(\s*true\s*\(\s*\)\s*,", re.IGNORECASE)
_PRESENCE_CALL = re.compile(
    r"\b(?:ISFILTERED|HASONEVALUE)\s*\(\s*'?([A-Za-z_]\w*)'?\[\w+\]\s*\)",
    re.IGNORECASE,
)


def _return_expression(dax: str) -> str:
    """The RETURN expression of a ``VAR ... RETURN`` block, else the DAX itself."""
    ret = re.search(r"\breturn\b\s*(.+)$", dax, re.IGNORECASE | re.DOTALL)
    if ret and re.match(r"(?is)^\s*var\s+", dax):
        return ret.group(1).strip()
    return dax.strip()


def _switch_true_args(text: str) -> list[str] | None:
    """The arguments of ``text`` when it is exactly one ``SWITCH(TRUE(), ...)`` call."""
    head = _SWITCH_TRUE_HEAD.match(text)
    if not head:
        return None
    depth, pos = 1, head.end()
    while pos < len(text) and depth:
        if text[pos] in "([{":
            depth += 1
        elif text[pos] in ")]}":
            depth -= 1
        pos += 1
    if depth or text[pos:].strip():
        return None
    return _split_balanced_args(text[head.end() : pos - 1])


def _presence_table(condition: str) -> str | None:
    """The one table a condition tests with ISFILTERED/HASONEVALUE, when nothing else is
    tested (no slicer, no measure, no comparison of another column); else None."""
    tables = {m.group(1) for m in _PRESENCE_CALL.finditer(condition)}
    if len(tables) != 1:
        return None
    rest = _PRESENCE_CALL.sub("", condition)
    rest = re.sub(r"\bOR\s*\(", "(", rest, flags=re.IGNORECASE)
    rest = re.sub(r"\bTRUE\s*\(\s*\)", "", rest, flags=re.IGNORECASE)
    if not re.fullmatch(r"[\s,()=|&]*", rest):
        return None
    return tables.pop()


def is_presence_switch(dax: str) -> bool:
    """A SWITCH(TRUE(), ...) that branches on ISFILTERED/HASONEVALUE."""
    return bool(
        re.search(r"SWITCH\s*\(\s*TRUE\s*\(\s*\)", dax, re.IGNORECASE)
        and re.search(r"\b(ISFILTERED|HASONEVALUE)\s*\(", dax, re.IGNORECASE)
    )


def geo_selector_split(dax: str) -> dict | None:
    """``{"dimension", "present", "absent"}`` for a two-branch presence SWITCH, where
    ``present`` is branch A (the dimension is filtered or grouped) and ``absent`` branch B.
    Each branch is a ``_resolve_referenced_measure_dax`` resolution. None when the DAX is
    not exactly this shape or a branch does not resolve to SQL."""
    args = _switch_true_args(_return_expression(dax))
    if not args or len(args) != 3:
        return None
    dimension = _presence_table(args[0])
    if dimension is None:
        return None
    present = _resolve_referenced_measure_dax(args[1])
    absent = _resolve_referenced_measure_dax(args[2])
    if not present or not absent:
        return None
    return {"dimension": dimension, "present": present, "absent": absent}
