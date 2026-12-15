"""SQL measure sanitizer — P5 transpiler correctness fixes.

A single post-translation cleanup applied to every translated/base measure's
``sql_expr``, so the fixes benefit measures regardless of whether they came from
the regex fast-path, the LLM translator, or a SWITCH decomposition. Each fix is
independent, idempotent, and conservative (a no-op when the pattern is absent).

Bugs addressed (from the reference iom35 output review):
  1. ``x / NULLIF(1, 0)``  — a no-op division by a literal 1 (the denominator
     never resolved). Strip it: the value is just ``x``.
  2. ``expr / NULLIF(expr, 0)`` — a self-division that always yields 1 (or NULL).
     Collapse to the literal ``1`` with a marker comment on the measure.
  3. Base measures not NULL-safe — wrap a bare ``SUM(source.col)`` as
     ``SUM(COALESCE(source.col, 0))`` so NULLs sum to 0 (matches the customer's
     ground-truth convention). Only applied to base measures.
  4. ``SUM(a) FILTER (...) - SUM(b) FILTER (...)`` — NULL when one side has no rows, where
     DAX counts the blank side as 0 (``sql_blank_arithmetic``). Not applied to base measures.
"""

from __future__ import annotations

import re

from .sql_blank_arithmetic import blank_as_zero_sums
from .sql_division import (
    dropped_divide_alternate,
    null_safe_divisions,
    unguarded_divisions,
)
from .sql_filter_clause import misplaced_filter, move_into_aggregate

# M8: a UC Metric View measure name must be a valid [a-z0-9_] identifier. PBI
# names carry dots, parens, `&`, commas, `%`, spaces (e.g.
# `cycle_time(order intake to settlement)`, `DSD ... & settled ...`,
# `Touchless settlement, billing ...`). Left unsanitized they produce invalid
# YAML / a rejected metric view.
_INVALID_NAME_CHARS = re.compile(r"[^a-z0-9_]")
_MULTI_UNDERSCORE = re.compile(r"_+")


def sanitize_measure_name(name: str) -> str:
    """Return a valid ``[a-z0-9_]`` measure identifier (M8).

    Lower-cases, maps ``&`` to ``and`` (a common, meaning-preserving name part),
    replaces every remaining invalid char with ``_``, collapses runs of ``_`` and
    trims leading/trailing ``_``. Idempotent and a no-op on names that are already
    valid, so it is safe to layer on top of ``to_snake_case``.
    """
    if not name:
        return name
    s = name.strip().lower()
    s = s.replace("&", " and ")
    s = _INVALID_NAME_CHARS.sub("_", s)
    s = _MULTI_UNDERSCORE.sub("_", s).strip("_")
    return s


# x / NULLIF(1, 0)  → x   (denominator is a literal 1; the divide is a no-op)
_NULLIF_ONE = re.compile(r"\s*/\s*NULLIF\(\s*1\s*,\s*0\s*\)")

# SUM(source.col)  (a single bare aggregate over a source column, no COALESCE)
_BARE_SUM_SOURCE = re.compile(r"\bSUM\(\s*(source\.\w+)\s*\)", re.IGNORECASE)


def strip_nullif_one(sql: str) -> str:
    """Remove no-op ``/ NULLIF(1, 0)`` divisions (bug 1)."""
    if not sql:
        return sql
    return _NULLIF_ONE.sub("", sql)


def _split_top_level_divide(sql: str) -> tuple[str, str] | None:
    """Split ``num / NULLIF(den, 0)`` at the top level. Returns (num, den) with
    surrounding parens stripped, or None when the shape isn't a single ratio."""
    m = re.search(r"^\s*(.*?)\s*/\s*NULLIF\(\s*(.*)\s*,\s*0\s*\)\s*$", sql, re.DOTALL)
    if not m:
        return None
    num, den = m.group(1).strip(), m.group(2).strip()

    def _unwrap(x: str) -> str:
        while x.startswith("(") and x.endswith(")"):
            # only unwrap if the parens are balanced as an outer pair
            depth = 0
            balanced = True
            for i, ch in enumerate(x):
                if ch == "(":
                    depth += 1
                elif ch == ")":
                    depth -= 1
                    if depth == 0 and i != len(x) - 1:
                        balanced = False
                        break
            if balanced:
                x = x[1:-1].strip()
            else:
                break
        return x

    return _unwrap(num), _unwrap(den)


def detect_self_division(sql: str) -> bool:
    """True when ``sql`` is ``expr / NULLIF(expr, 0)`` (numerator == denominator,
    ignoring whitespace) — a self-division that is always 1 or NULL (bug 2)."""
    if not sql or "/ NULLIF(" not in sql.replace("/NULLIF(", "/ NULLIF("):
        # normalise a little then bail early if there's no ratio at all
        if "NULLIF(" not in (sql or ""):
            return False
    parts = _split_top_level_divide(sql)
    if not parts:
        return False
    num, den = parts

    def _norm(s: str) -> str:
        return re.sub(r"\s+", "", s)

    return bool(num) and _norm(num) == _norm(den)


def coalesce_wrap_base(sql: str) -> str:
    """Wrap bare ``SUM(source.col)`` as ``SUM(COALESCE(source.col, 0))`` for
    NULL-safety (bug 3). Only touches aggregates that are not already wrapped."""
    if not sql or "SUM(" not in sql.upper():
        return sql

    def _repl(m: re.Match[str]) -> str:
        col = m.group(1)
        return f"SUM(COALESCE({col}, 0))"

    return _BARE_SUM_SOURCE.sub(_repl, sql)


# PROP-3a/4a: markers of a measure that would emit a SILENTLY-WRONG or invalid
# result. Such a measure must be demoted to untranslatable (an honest TODO) rather
# than shipped — a wrong number that runs is worse than a documented gap.
_SILENT_WRONG_CHECKS: list[tuple[str, "re.Pattern[str]"]] = [
    # empty numerator/denominator: "/ NULLIF(, 0)" or leading "/ ..."
    ("empty ratio operand", re.compile(r"NULLIF\(\s*,|^\s*/\s")),
    # 3+-arg NULLIF (malformed): NULLIF(x, 0, 0)
    ("malformed NULLIF (3 args)", re.compile(r"NULLIF\([^()]*,[^()]*,[^()]*\)")),
    # unresolved DAX measure ref or placeholder left in the SQL
    (
        "unresolved DAX measure ref",
        re.compile(r"\bTODO\b|/\*\s*UNRESOLVED|\b\w+\[[^\]]+\]"),
    ),
    # surviving prior-year time-intel (would silently emit the current-period value)
    (
        "prior-year time-intel not applied",
        re.compile(
            r"SAMEPERIODLASTYEAR|DATEADD|PARALLELPERIOD|SAMEPERIOD", re.IGNORECASE
        ),
    ),
    # A SQL window function (LAG(...) OVER (ORDER BY ...)). A metric view measure cannot
    # hold one: the whole view fails with MISSING_AGGREGATION, which names no measure. A
    # shift in time is a window measure (prior_year.py), not an OVER clause.
    ("SQL window function (OVER)", re.compile(r"\)\s*OVER\s*\(", re.IGNORECASE)),
    # a DAX VAR block emitted as it stood ("var ret = MEASURE(x) ret")
    (
        "untranslated DAX variable",
        re.compile(r"^\s*var\s+\w+\s*=", re.IGNORECASE),
    ),
    # raw DAX constructs that never got translated
    (
        "untranslated DAX (SUMX/FILTER/CALCULATE)",
        re.compile(r"\b(SUMX|CALCULATE)\s*\(|FILTER\s*\(\s*\w+\s*,", re.IGNORECASE),
    ),
    # DAX filter-context and time-intelligence functions: none is a SQL function, so a
    # measure that still calls one was not translated (``TOTALYTD(MEASURE(x), source.date)``)
    (
        "untranslated DAX function",
        re.compile(
            r"\b(TOTAL[YQM]TD|DATES[YQM]TD|DATESINPERIOD|DATESBETWEEN|"
            r"PREVIOUS(?:DAY|MONTH|QUARTER|YEAR)|NEXT(?:DAY|MONTH|QUARTER|YEAR)|"
            r"REMOVEFILTERS|ALLEXCEPT|ALLSELECTED|KEEPFILTERS|USERELATIONSHIP|"
            r"SELECTEDVALUE|HASONEVALUE|ISFILTERED|ISINSCOPE|SELECTEDMEASURE)\s*\(",
            re.IGNORECASE,
        ),
    ),
    # dangling bare single-letter var identifiers (a, b) left in arithmetic
    (
        "dangling DAX var identifier",
        re.compile(
            r"(?<![\w.])[a-z]\d?(?![\w.(])\s*[-+/*]|[-+/*]\s*(?<![\w.])[a-z]\d?(?![\w.(])"
        ),
    ),
    # dangling multi-letter DAX var names (res1, res2, std, etd, num, den) — a
    # var whose CALCULATE body never got inlined, left as a bare identifier
    # adjacent to arithmetic. Bounded to a small known set to avoid matching real
    # SQL identifiers/columns.
    (
        "dangling DAX var name",
        re.compile(
            r"(?<![\w.])(res\d+|std|etd|num|den|val\d+)(?![\w.(])\s*[-+/*]"
            r"|[-+(]\s*(?<![\w.])(res\d+|std|etd|num|den|val\d+)(?![\w.(])",
            re.IGNORECASE,
        ),
    ),
]


_PERIOD_FUNCTION = re.compile(
    r"\b(TOTAL[YQM]TD|DATES[YQM]TD|DATESINPERIOD|DATESBETWEEN|"
    r"PREVIOUS(?:DAY|MONTH|QUARTER)|NEXT(?:DAY|MONTH|QUARTER|YEAR))\s*\(",
    re.IGNORECASE,
)
_PERIOD_SQL = re.compile(
    r"\bLAG\s*\(|\bLEAD\s*\(|DATE_ADD|ADD_MONTHS|DATE_TRUNC|OVER\s*\(|WINDOW|"
    r"\b(?:YEAR|QUARTER|MONTH)\s*\(",
    re.IGNORECASE,
)
_CALCULATE_CALL = re.compile(r"\bCALCULATE\s*\(", re.IGNORECASE)
_CONTEXT_REMOVAL = re.compile(
    r"^\s*(ALL|ALLSELECTED|ALLEXCEPT|ALLNOBLANKROW|REMOVEFILTERS)\s*\(", re.IGNORECASE
)
_LOD_SIGNAL = re.compile(
    r"WINDOW|RANGE:\s*ALL|MEASURE\s*\(\s*\w*_ALL\w*\s*\)", re.IGNORECASE
)


def _call_arguments(text: str, open_at: int) -> list[str] | None:
    """The top-level arguments of the call whose ``(`` is at ``open_at``, None when it
    does not close (strings and brackets are skipped)."""
    depth = 0
    in_string = False
    start = open_at + 1
    arguments: list[str] = []
    for i in range(open_at, len(text)):
        char = text[i]
        if char == '"':
            in_string = not in_string
        elif in_string:
            continue
        elif char in "([{":
            depth += 1
        elif char in ")]}":
            depth -= 1
            if depth == 0:
                arguments.append(text[start:i])
                return arguments
        elif char == "," and depth == 1:
            arguments.append(text[start:i])
            start = i + 1
    return None


def _only_removes_context(dax: str) -> bool:
    """Whether a ``CALCULATE`` of the DAX has filter arguments and every one of them only
    removes filter context (``ALL``, ``REMOVEFILTERS``, ...)."""
    for call in _CALCULATE_CALL.finditer(dax):
        arguments = _call_arguments(dax, call.end() - 1)
        filters = [a for a in (arguments or [])[1:] if a.strip()]
        if filters and all(_CONTEXT_REMOVAL.match(a) for a in filters):
            return True
    return False


_ROW_FILTER_CALL = re.compile(r"\bFILTER\s*\(", re.IGNORECASE)
_SQL_CONDITIONAL = re.compile(
    r"\bFILTER\s*\(\s*WHERE\b|\bCASE\s+WHEN\b|\bIN\s*\(", re.IGNORECASE
)
_ROW_ITERATOR = re.compile(
    r"\b(SUMX|AVERAGEX|COUNTX|COUNTAX|MINX|MAXX)\s*\(", re.IGNORECASE
)
_BARE_BRACKET_REF = re.compile(r"(?<![\w'\]\)])\[[^\]]+\]")
_NOT_A_ROW_PREDICATE = re.compile(
    r"^\s*(ALL|ALLSELECTED|ALLEXCEPT|ALLNOBLANKROW|REMOVEFILTERS|USERELATIONSHIP|"
    r"CROSSFILTER|TREATAS|VALUES|SAMEPERIODLASTYEAR|DATEADD|PARALLELPERIOD|PREVIOUS\w+|"
    r"NEXT\w+|\w*YTD|\w*QTD|\w*MTD|DATESINPERIOD|DATESBETWEEN)\s*\(",
    re.IGNORECASE,
)


def _has_row_predicate(dax: str) -> bool:
    """Whether the DAX filters rows: a ``FILTER(...)``, or a ``CALCULATE`` argument that is a
    condition (not a context removal, a relationship modifier or a period function)."""
    if _ROW_FILTER_CALL.search(dax):
        return True
    for call in _CALCULATE_CALL.finditer(dax):
        for argument in (_call_arguments(dax, call.end() - 1) or [])[1:]:
            text = argument.strip()
            if text and not _NOT_A_ROW_PREDICATE.match(text):
                return True
    return False


def _iterator_over_bare_reference(dax: str) -> bool:
    """Whether an iterator (``SUMX(T, [X])``) evaluates a bare ``[X]`` per row: a measure, or
    a column of the row. The SQL aggregate of the rows is not that value, and a bare name
    cannot be told apart from a column without the model, so the measure is a gap."""
    for call in _ROW_ITERATOR.finditer(dax):
        arguments = _call_arguments(dax, call.end() - 1) or []
        if len(arguments) >= 2 and _BARE_BRACKET_REF.search(arguments[-1]):
            return True
    return False


def detect_lost_dax_component(
    dax: str,
    sql: str | None,
    *,
    windowed: bool = False,
    removal_windowed: bool = False,
    iterator_stated: bool = False,
) -> str | None:
    """Compare the ORIGINAL DAX against the GENERATED SQL and return a reason when
    the SQL silently DROPPED a component the DAX clearly had — producing valid
    SQL that returns a WRONG number.

    This catches the class ``detect_silent_wrong`` cannot: output that *looks*
    clean (a well-formed ``SUM(...) FILTER(...)``) but is missing a ratio
    denominator, a prior-year shift, or an exclusion filter that the DAX
    specified. Conservative by design — each check requires strong evidence the
    DAX had the feature AND the SQL lacks any trace of it, so faithful
    translations (the majority) are never flagged.
    """
    if not dax or not sql:
        return None
    du = dax.upper()
    su = sql.upper()

    # 1. Prior-year time-intelligence present in DAX but NOT reflected in SQL.
    #    (A faithful PY translation would carry a window spec, a calendar self-join
    #    on a *_py column, a LAG(), or a DATE_ADD — none present ⇒ silently emits
    #    the current-period value, identical to the non-PY sibling.)
    if re.search(r"SAMEPERIODLASTYEAR|PARALLELPERIOD|PREVIOUSYEAR|DATEADD", du):
        if not re.search(r"\bLAG\s*\(|\bLEAD\s*\(|DATE_ADD|_PY\b|OVER\s*\(|WINDOW", su):
            return (
                "prior-year shift dropped — SQL emits the current-period value "
                "(SAMEPERIODLASTYEAR/DATEADD in DAX not reflected in SQL)"
            )

    # 1b. A period function of the DAX (year to date, previous month, a rolling period)
    #     with nothing in the SQL that moves or bounds a period: the SQL is the measure
    #     over the periods of the query, not over the ones the DAX selects.
    if not windowed and _PERIOD_FUNCTION.search(dax) and not _PERIOD_SQL.search(sql):
        return (
            "time intelligence dropped — the DAX selects other periods "
            "(TOTALYTD / PREVIOUSMONTH / DATESINPERIOD ...) and the SQL does not"
        )

    # 1c. A CALCULATE whose only filter arguments remove filter context (ALL,
    #     REMOVEFILTERS, ...). An aggregate cannot ignore the query's filters: only a
    #     window measure can, so SQL without one is the measure with its filters kept.
    if (
        not (windowed or removal_windowed)
        and _only_removes_context(dax)
        and not _LOD_SIGNAL.search(sql)
    ):
        return (
            "filter-context removal dropped — the DAX ignores a filter (ALL / "
            "REMOVEFILTERS) and the SQL is the measure with that filter still applied"
        )

    # 1d. A row predicate (FILTER, or a CALCULATE condition) and no condition in the SQL: the
    #     rows the DAX selects are the rows of the query, the measure is the unfiltered one.
    if not windowed and _has_row_predicate(dax) and not _SQL_CONDITIONAL.search(sql):
        return (
            "filter dropped — the DAX filters rows (FILTER / a CALCULATE condition) and the "
            "SQL has no condition (the unfiltered measure would be emitted)"
        )

    # 1e. An iterator over a bare [X]: the measure (or a column) is evaluated per row, and no
    #     aggregate of the rows is that (an approximation states it: ``iterator_stated``).
    if not iterator_stated and _iterator_over_bare_reference(dax):
        return (
            "row iterator over a bare [name] — the value is evaluated per row (a measure "
            "or a column of the row), not an aggregate of the rows"
        )

    # 2. DAX is a DIVIDE/ratio but the SQL has no division at all → the whole
    #    denominator was dropped, leaving a bare numerator.
    if re.search(r"\bDIVIDE\s*\(", du):
        if "/" not in sql and "NULLIF" not in su:
            return (
                "ratio denominator dropped — DAX has DIVIDE(...) but SQL has no "
                "division (numerator emitted alone)"
            )

    # 3. DAX has an exclusion predicate (<> / != / NOT ... IN) but the SQL carries
    #    no exclusion of any form → the exclusion was dropped and totals will
    #    include rows the DAX excludes.
    dax_has_excl = (
        "<>" in dax
        or "!=" in dax
        or re.search(r"NOT\s+[\w\'.\[\]]+\s+IN", du) is not None
    )
    if dax_has_excl:
        if "<>" not in sql and "NOT IN" not in su and "!=" not in sql:
            return (
                "exclusion filter dropped — DAX excludes values (<> / NOT IN) "
                "but SQL has no exclusion (totals will include excluded rows)"
            )

    # 4. Multi-block arithmetic collapse: the DAX binds >=2 aggregate blocks to
    #    vars and the RETURN combines them with + / - (NOT inside a DIVIDE), but
    #    the SQL emitted a single aggregate term — i.e. only the first block (`a`)
    #    survived and the `- b` / `+ b` was dropped. Produces clean-looking SQL
    #    that is silently wrong (e.g. cost_to_supply = a - b emitted as just a).
    #    Only fires on the non-ratio case (the DIVIDE case is covered by check 2).
    if "/" not in sql and "DIVIDE" not in du:
        # Count aggregate blocks the DAX evaluates (CALCULATE/SUMX wrappers).
        agg_blocks = len(re.findall(r"\bCALCULATE\s*\(|\bSUMX\s*\(", du))
        # The RETURN (or whole expr) combines vars/terms with + or - at the top.
        ret_m = re.search(r"\bRETURN\b(.+)$", dax, re.I | re.S)
        ret_expr = ret_m.group(1) if ret_m else dax
        combines_terms = re.search(r"\b\w+\s*[-+]\s*\w+", ret_expr) is not None
        # The SQL has a single aggregate term: one FILTER (or none) and no top-level
        # + / - joining two aggregates.
        sql_agg_terms = len(re.findall(r"\bFILTER\b", su)) or su.count("SUM(")
        sql_combines = (
            re.search(r"\)\s*[-+]\s*(?:\(|SUM|COUNT|AVG|MIN|MAX)", su) is not None
        )
        if (
            agg_blocks >= 2
            and combines_terms
            and sql_agg_terms <= 1
            and not sql_combines
        ):
            return (
                "additive term dropped — DAX combines multiple aggregate blocks "
                "with + / - (e.g. a - b) but SQL emitted a single term "
                "(the other term was silently dropped)"
            )

    # 5. Share-of-total collapse: DAX is a ratio whose denominator removes filter
    #    context with ALL()/ALLSELECTED (CALCULATE([M], ALL(dim))), but the SQL
    #    has no coarser-LOD signal (no `window`/`range: all`/`MEASURE(*_all*)`)
    #    AND its two ratio sides are identical → the "total" side collapsed to the
    #    same value as the numerator, so the share is a constant 1.0. Only fires
    #    when the DAX genuinely divides (a share-of-total, not a bare ALL total).
    dax_has_all_total = re.search(r"\bALL\s*\(|\bALLSELECTED\s*\(", du) is not None
    if dax_has_all_total and re.search(r"\bDIVIDE\s*\(", du) and "/" in sql:
        has_lod_signal = (
            "WINDOW" in su
            or "RANGE: ALL" in su
            or "RANGE:ALL" in su
            or re.search(r"MEASURE\s*\(\s*\w*_ALL\w*\s*\)", su) is not None
        )
        if not has_lod_signal:
            # Compare the two sides of the top-level division.
            sides = re.split(r"/\s*NULLIF|/", sql, maxsplit=1)
            if len(sides) == 2:

                def norm(s: str) -> str:
                    return re.sub(
                        r"[^a-z0-9<>=]",
                        "",
                        s.lower().replace("nullif", "").rstrip(", 0)"),
                    )

                if norm(sides[0]) and norm(sides[0]) == norm(sides[1]):
                    return (
                        "share-of-total collapsed — DAX removes filter context with "
                        "ALL()/ALLSELECTED for the denominator but SQL has no coarser-LOD "
                        "window (range: all); numerator == denominator so the share is a "
                        "constant 1.0"
                    )

    return None


# Aggregates a metric view measure may hold. A column read inside one of these is aggregated;
# a column read outside all of them is not, and Databricks refuses the whole view with
# MISSING_AGGREGATION, which names no measure (the ``CASE ... THEN dim.month`` of a scalar
# Power BI measure). Wider than _AGGREGATE on purpose: a missing name here would refuse a
# valid measure.
_AGGREGATE_NAMES = (
    "SUM|AVG|MIN|MAX|COUNT|COUNT_IF|SUM_IF|MEASURE|ANY_VALUE|APPROX_COUNT_DISTINCT|"
    "APPROX_PERCENTILE|PERCENTILE|PERCENTILE_APPROX|PERCENTILE_CONT|PERCENTILE_DISC|MEDIAN|"
    "STDDEV|STDDEV_POP|STDDEV_SAMP|VARIANCE|VAR_POP|VAR_SAMP|COLLECT_LIST|COLLECT_SET|"
    "ARRAY_AGG|STRING_AGG|LISTAGG|FIRST|LAST|FIRST_VALUE|LAST_VALUE|BOOL_AND|BOOL_OR|EVERY|"
    "SOME|MAX_BY|MIN_BY|HISTOGRAM_NUMERIC|CORR|COVAR_POP|COVAR_SAMP|KURTOSIS|SKEWNESS"
)
_AGGREGATE_OR_FILTER = re.compile(
    rf"\b(?:{_AGGREGATE_NAMES})\s*\(|\bFILTER\s*\(", re.IGNORECASE
)
_QUOTED_TEXT = re.compile(r"'(?:[^']|'')*'|\"(?:[^\"]|\"\")*\"")
_QUALIFIED_COLUMN = re.compile(r"(?<![\w.])`?[A-Za-z_]\w*`?\s*\.\s*`?[A-Za-z_]")


def _matching_close(text: str, open_at: int) -> int:
    """Index of the parenthesis closing the one at ``open_at`` (quotes are already masked);
    -1 when it never closes."""
    depth = 0
    for i in range(open_at, len(text)):
        if text[i] == "(":
            depth += 1
        elif text[i] == ")":
            depth -= 1
            if depth == 0:
                return i
    return -1


def _outside_aggregates(sql: str) -> str:
    """``sql`` with every aggregate call (and its ``FILTER (...)`` clause) and every string
    literal blanked out: what is left is read at the row, not aggregated."""
    text = _QUOTED_TEXT.sub(lambda m: "_" * len(m.group(0)), sql)
    out = list(text)
    for call in _AGGREGATE_OR_FILTER.finditer(text):
        close = _matching_close(text, call.end() - 1)
        if close < 0:
            # An unbalanced expression is not read; the other checks report it.
            return text
        for i in range(call.start(), close + 1):
            out[i] = " "
    return "".join(out)


def _column_outside_aggregate(sql: str) -> bool:
    """Whether a qualified column (``dim.col`` or ``source.col``) is read outside every
    aggregate. A metric view measure must aggregate what it reads."""
    return _QUALIFIED_COLUMN.search(_outside_aggregates(sql)) is not None


def detect_silent_wrong(sql: str | None) -> str | None:
    """Return a short reason string when ``sql`` would silently produce a wrong or
    invalid result (see ``_SILENT_WRONG_CHECKS``), else None. Used to demote a
    measure to untranslatable-with-TODO instead of emitting bad SQL."""
    if not sql:
        return None
    for reason, pat in _SILENT_WRONG_CHECKS:
        if pat.search(sql):
            return reason
    if _column_outside_aggregate(sql):
        return "a column read outside an aggregate (a measure must aggregate what it reads)"
    if _has_nested_aggregate(sql):
        return "aggregate inside an aggregate"
    return misplaced_filter(sql)  # FILTER (WHERE ...) on NULLIF(...) and the like


_AGGREGATE = re.compile(r"\b(SUM|AVG|MIN|MAX|COUNT)\s*\(", re.IGNORECASE)
_AGGREGATED = re.compile(r"\b(SUM|AVG|MIN|MAX|COUNT|MEASURE)\s*\(", re.IGNORECASE)


def _has_nested_aggregate(sql: str) -> bool:
    """Whether an aggregate's argument holds another aggregate or a ``MEASURE()``
    (``SUM(MEASURE(x) * source.y)``). Databricks rejects the whole view for it
    (NESTED_AGGREGATE_FUNCTION) without naming the measure, and finding it by
    deploying halves removed measures that were fine."""
    for call in _AGGREGATE.finditer(sql):
        depth, i = 0, call.end() - 1
        while i < len(sql):
            if sql[i] == "(":
                depth += 1
            elif sql[i] == ")":
                depth -= 1
                if depth == 0:
                    break
            i += 1
        if _AGGREGATED.search(sql[call.end() : i]):
            return True
    return False


def sanitize_measure_sql(sql: str, *, is_base: bool) -> tuple[str | None, str | None]:
    """Apply all P5 sanitizers to a measure's SQL.

    Returns ``(new_sql, note)``. ``note`` is a short marker string when the
    sanitizer changed the semantics in a way worth surfacing (self-division), else
    None. ``new_sql`` is None only when the input was None.
    """
    if not sql:
        return sql, None

    note: str | None = None

    # Bug 2 first: a self-division is a translation error — flag before we mutate
    # the expression (stripping NULLIF(1,0) could mask it).
    if detect_self_division(sql):
        note = "self-division (numerator == denominator) — always 1; likely a translation error"

    # Bug 1: no-op division by NULLIF(1, 0).
    sql = strip_nullif_one(sql)
    # NULLIF(SUM(x), 0) FILTER (WHERE c), refused by Unity Catalog: the clause goes on the one
    # aggregate it can filter (sql_filter_clause); any other misplaced clause is refused.
    sql = move_into_aggregate(sql) or sql

    # A sum or difference of aggregates adds as DAX does: a blank operand counts as 0 and
    # the result is NULL only when every operand is (sql_blank_arithmetic.py). Whichever
    # path wrote the SQL: a rule, the measure arithmetic or an LLM answer.
    if not is_base:
        sql = blank_as_zero_sums(sql)

    # Every bare quotient divides by NULLIF(b, 0): a zero denominator is NULL (DAX BLANK)
    # instead of DIVIDE_BY_ZERO under ANSI (sql_division.py).
    sql = null_safe_divisions(sql)

    # Bug 3: NULL-safe base aggregates.
    if is_base:
        sql = coalesce_wrap_base(sql)

    return sql, note


NOT_EMITTED_PREFIX = "TODO — not emitted (would be silently wrong/invalid: "


def rejection_reason(
    dax: str | None,
    sql: str | None,
    *,
    windowed: bool = False,
    removal_windowed: bool = False,
    approximated: bool = False,
) -> str | None:
    """Why a translated (non-base) measure must not be emitted, None when it may be.

    The one verdict every translation path asks for: the rules and the measure arithmetic
    before the LLM step (so a rejected measure is still offered to the LLM), the LLM's own
    answer, and the pipeline once more on the finished view. The SQL is judged as it would
    be emitted (after ``sanitize_measure_sql``). ``windowed``: the measure carries a
    window, which the SQL text does not show. ``approximated``: the answer is a labelled
    approximation, whose statement says the iterator is read at the query's grain; only the
    row-iterator check is lifted for it, every other check applies."""
    if not sql:
        return None
    emitted, _note = sanitize_measure_sql(sql, is_base=False)
    unguarded = unguarded_divisions(emitted or "")
    if unguarded:
        # A division whose denominator is not one operand the guard can read is emitted as it
        # is: it would divide by zero (an ANSI error) where DAX gives BLANK.
        return (
            f"division not NULL-guarded (denominator {unguarded[0]!r} is not one operand "
            "the guard can read: it would divide by zero)"
        )
    # DIVIDE(a, b, 0) is 0 on a zero denominator; a / NULLIF(b, 0) is NULL there.
    # The callers rewrite the quotient first where that is safe (with_divide_alternate).
    return (
        dropped_divide_alternate(dax, emitted or "")
        or detect_silent_wrong(emitted)
        or detect_lost_dax_component(
            dax or "",
            emitted,
            windowed=windowed,
            removal_windowed=removal_windowed,
            iterator_stated=approximated,
        )
    )


def not_emitted_reason(bad: str) -> str:
    """The skip reason of a measure a guard rejected (``bad``: ``rejection_reason``)."""
    return f"{NOT_EMITTED_PREFIX}{bad}). Original DAX needs manual translation."


def rejected_because(skip_reason: str | None) -> str | None:
    """The guard's finding in a ``not_emitted_reason`` text, None for any other reason."""
    text = skip_reason or ""
    if not text.startswith(NOT_EMITTED_PREFIX):
        return None
    return text[len(NOT_EMITTED_PREFIX) :].split("). Original DAX", 1)[0]
