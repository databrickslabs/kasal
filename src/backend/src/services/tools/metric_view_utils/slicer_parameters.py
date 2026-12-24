"""Selector measures → metric view parameters (option ``selection_measures``, default ``parameter``).

A measure that reads a disconnected slicer selector (``SELECTEDVALUE(T[c])`` with no
relationship to the model) has no value of its own in a metric view: a view has no slicer.
With the switch on, the selector is treated as a constant of the view, and the measure is
translated like any other:

1. ``plan_view`` (before ``process_table``) rewrites each selector read to the placeholder
   literal of a string parameter (``slicer_parameter_text``), registers the parameter
   (default = the SELECTEDVALUE alternate, else ``''`` for "nothing selected") and
   hands the rewritten measure to ``process_table``: the rule translator and, when it is on,
   the DAX LLM. Those see the literal and the view's parameter lines in the table context.
2. ``finish_view`` (after ``process_table``) takes the result of each such measure:
   * a measure whose result is a choice on the parameter (``SWITCH``/``IF``) is rebuilt as
     ``CASE <param> WHEN 'A' THEN ... END`` over its branches, each translated by the
     translator (rule path). This replaces whatever ``process_table`` produced;
   * otherwise the translated SQL gets the bare parameter name in place of the literal;
   * a result that does not carry the parameter name where the selector was read is refused;
   * a measure that switches on the query's filters (``ISFILTERED`` and the like) is settled by
     ``selection_grouping`` (``_finish_grouping``).
   Each translation carries a ``stated_difference`` (``selection_measures.selector_difference``).

The per-option SWITCH decomposition (``switch_decomposition``) is not changed: the parameter
measure is an additional measure, named ``<measure>__selector`` only when a per-option
measure already has the plain name.

Deployed on a warehouse (DBR 18.2 or above; a view with parameters cannot be materialized).
The parameter measures are not compared with Power BI yet.

"Nothing selected" is the empty text, not NULL: the public documentation of metric view
parameters does not say that a NULL default is accepted. A read without an alternate is
``NULLIF(<param>, '')``, so the measure sees BLANK as Power BI does; a CASE over the parameter
needs no NULLIF (an option that is the empty text is refused).
"""

from __future__ import annotations

import logging
import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from src.services.powerbi.switch_decomposition import reaches_external_measure
from src.utils.sql_compose import Literal

from .data_classes import MetricViewSpec, TranslationResult
from .selection_grouping import PREFIX as SELECTION_PREFIX
from .selection_grouping import GroupingShape, GroupingTest, parse_grouping, settle
from .selection_measures import selection_mode, selector_difference
from .slicer_branch import branch_sql, llm_refs
from .slicer_homed import CrossFactDecline, DroppedBranches, other_facts, unlabelled
from .slicer_parameter_dax import (
    EXTERNAL_MEASURE,
    CaseShape,
    DispatchDecline,
    SelectorRef,
    expanded_body,
    live_selector_refs,
    live_token_names,
    parse_case,
    reads_query_grouping,
    rewrite_selectors,
)
from .slicer_parameter_model import (  # noqa: F401 - re-exported
    NOTHING_SELECTED,
    SelectorParameter,
    _param_name,
    _unique,
)
from .slicer_parameter_text import TOKEN_PREFIX, substitute, token_names
from .slicer_report import SlicerReport
from .slicer_selection_rows import (  # noqa: F401 - re-exported
    _dax,
    _is_selection,
    _pbi_name,
    connected_tables,
    cross_fact_reason,
    rehome_candidates,
    unplaced_candidates,
)
from .sql_measure_sanitizer import sanitize_measure_name
from .untranslated_reasons import GENERIC_REASONS
from .utils import to_snake_case

if TYPE_CHECKING:
    from .dax_translator import DaxTranslator

logger = logging.getLogger(__name__)

PBI_KIND = "slicer_parameter"
MEASURE_SUFFIX = "__selector"
# Option values are written into SQL literals; anything that could end a literal or a
# comment is refused rather than escaped.
_UNSAFE_VALUE = re.compile(r"[\\;\r\n]|--|/\*")
# A comparison of a parameter token with a text literal, either side.
_EQ_LITERAL = re.compile(
    rf'"{TOKEN_PREFIX}(\w+)"\s*=\s*"([^"]*)"|"([^"]*)"\s*=\s*"{TOKEN_PREFIX}(\w+)"'
)


def slicer_parameters_enabled(config: Mapping[str, object] | None) -> bool:
    """Whether selection measures become parameters (``selection_measures``, default
    ``parameter``; the old ``slicer_parameters`` switch when that is not set)."""
    return selection_mode(config) == "parameter"


@dataclass
class _Candidate:
    """A measure whose selector reads are rewritten to tokens."""

    name: str  # Power BI measure name
    rewritten: str  # DAX with the parameter tokens
    params: list[str]  # the parameter names whose token the DAX writes
    original: str = ""  # the Power BI DAX, as shown in the YAML comments
    shape: CaseShape | None = None
    shape_reason: str = ""
    grouping: GroupingShape | None = None  # a switch on the query's filters
    approximation: str = ""  # a homed measure's CASE without another fact's branches


@dataclass
class ViewSlicerPlan:
    """What ``plan_view`` decided for one view, applied by ``finish_view``."""

    table_key: str
    llm_enabled: bool
    trivial_only: bool
    measure_rows: dict[
        str, dict
    ]  # every model measure by its name, for branch references
    connected: set[str] = field(default_factory=set)
    taken: set[str] = field(default_factory=set)  # names a parameter must not take
    params: dict[str, SelectorParameter] = field(
        default_factory=dict
    )  # by parameter name
    candidates: dict[str, _Candidate] = field(default_factory=dict)  # by Power BI name
    grouping: dict[str, dict[str, object]] = field(
        default_factory=dict
    )  # the int parameters of grouping tests, by name
    declined: dict[str, str] = field(
        default_factory=dict
    )  # by Power BI name: hard reasons
    process_rows: list[dict] = field(default_factory=list)
    # The tables with a view (facts and mapping-only tables): a branch may read no other.
    fact_keys: set[str] = field(default_factory=set)
    cross_fact: set[str] = field(default_factory=set)  # declined: reads another fact
    # A multi-fact view (multi_fact_views): the facts a branch may read, and how a measure
    # reference is read there (MEASURE() of a fact's measure); empty / None on other views.
    group_facts: set[str] = field(default_factory=set)
    measure_ref: Callable[[str], str | None] | None = None
    view_refs: dict[str, str] = field(default_factory=dict)  # slicer_branch.llm_refs
    # Measures homed here over several facts (approximation_homes): name -> the other facts.
    homed: dict[str, list[str]] = field(default_factory=dict)

    def public_parameters(self) -> list[dict[str, object]]:
        """The parameters the LLM context names (those with a default, so usable)."""
        return [p.to_dict() for p in self.params.values() if p.default is not None]

    def register(self, ref: SelectorRef) -> str:
        """The parameter of a selector (created on first use); returns its name."""
        key = f"{ref.table}[{ref.column}]"
        param = next((p for p in self.params.values() if p.selector == key), None)
        if param is None:
            name = _param_name(ref.table, ref.column, self.taken | set(self.params))
            param = SelectorParameter(name=name, selector=key)
            self.params[name] = param
        if ref.alternate is None:
            param.bare_reads += 1
        else:
            param.kinds.add(ref.numeric)
            if ref.alternate not in param.alternates:
                param.alternates.append(ref.alternate)
        return param.name

    def _fits(self, ref: SelectorRef) -> bool:
        """Whether one more read keeps its parameter at one default."""
        key = f"{ref.table}[{ref.column}]"
        param = next((p for p in self.params.values() if p.selector == key), None)
        if param is None:
            return True
        if ref.alternate is None:
            return param.nothing_selected
        return not param.bare_reads and param.alternates in ([], [ref.alternate])

    def register_test(self, test: GroupingTest) -> str:
        """The int parameter of a grouping test (created on first use); returns its name."""
        selector = f"{test.function}({test.target})"
        for name, param in self.grouping.items():
            if param["selector"] == selector:
                return name
        taken = self.taken | set(self.params) | set(self.grouping)
        name = _unique(test.base_name() or "grouping", taken)
        self.grouping[name] = {
            "name": name,
            "data_type": "int",
            "default": 0,
            "kind": "grouping",
            "selector": selector,
            "allowed_values": ["0", "1"],
        }
        return name

    def reference_dax(self, name: str) -> str:
        """The DAX of a referenced measure with its selectors written as parameter tokens.

        A measure that reads a selector is rewritten here, and its literals join the
        parameter's values. Raises ``DispatchDecline`` when it cannot be read as one."""
        row = self.measure_rows.get(name)
        if row is None:
            raise DispatchDecline(f"branch [{name}] is not a measure of this model")
        dax = _dax(row)
        if not live_selector_refs(dax):
            return dax
        reason = _hard_decline(dax, self.connected, {})
        if reason:
            raise DispatchDecline(f"branch [{name}] reads a selector: {reason}")

        def register(ref: SelectorRef) -> str:
            if not self._fits(ref):
                raise DispatchDecline(
                    f"branch [{name}] reads {ref.table}[{ref.column}] with another alternate "
                    "than the measure; one parameter has one default"
                )
            return self.register(ref)

        rewritten = rewrite_selectors(dax, register)
        cand = _Candidate(name, rewritten, live_token_names(rewritten))
        _collect_values(self, cand)
        unusable = [p for p in cand.params if self.params[p].default is None]
        if unusable:
            raise DispatchDecline(
                f"branch [{name}] reads a selector: {self.params[unusable[0]].unusable_reason()}"
            )
        return rewritten


def _hard_decline(
    dax: str, connected: set[str], dax_by_name: dict[str, dict[str, str]]
) -> str:
    """The reason a candidate is never translated as a parameter ("" when it may be)."""
    reads = live_selector_refs(dax)
    if reads and not connected:
        return "no relationships supplied: a selector table cannot be told from a dimension"
    if any(ref.table in connected for ref in reads):
        return "a selector of this measure has a relationship to the model"
    if EXTERNAL_MEASURE.search(dax) or reaches_external_measure(dax, dax_by_name):
        return "reads an EXTERNALMEASURE"
    return ""


def plan_view(
    table_key: str,
    rows: list[dict],
    all_rows: list[dict],
    *,
    connected: set[str],
    taken_names: set[str],
    llm_enabled: bool,
    trivial_only: bool,
    fact_keys: set[str] | None = None,
    group_facts: set[str] | None = None,
    measure_ref: Callable[[str], str | None] | None = None,
    homed: Mapping[str, list[str]] | None = None,
) -> ViewSlicerPlan:
    """Rewrite the selector reads of the view's measures and register their parameters.

    ``rows`` are the view's measures as ``process_table`` receives them; the returned
    ``process_rows`` replace them. ``all_rows`` is the whole model (branch references).
    ``fact_keys`` are the tables with a view: a measure that reads another one than
    ``table_key`` is not translated here (``cross_fact_reason``), unless it is one of
    ``group_facts`` (a multi-fact view, ``multi_fact_views.slicer_kwargs``) or of the facts a
    measure ``homed`` here was homed away from (``slicer_homed``).
    """
    measure_rows: dict[str, dict] = {}
    for row in all_rows:
        for key in ("measure_name", "original_name"):
            if row.get(key):
                measure_rows.setdefault(str(row[key]), row)
    dax_by_name = {
        name: {"expression": _dax(row)} for name, row in measure_rows.items()
    }
    plan = ViewSlicerPlan(
        table_key,
        llm_enabled,
        trivial_only,
        measure_rows,
        connected=connected,
        taken=set(taken_names),
        fact_keys=set(fact_keys or ()),
        group_facts=set(group_facts or ()),
        measure_ref=measure_ref,
        homed={str(k): list(v) for k, v in (homed or {}).items()},
    )
    dispositions: list[tuple[dict, _Candidate | None]] = []

    for row in rows:
        name = _pbi_name(row)
        dax = _dax(row)
        if not name or not _is_selection(dax, connected):
            dispositions.append((row, None))
            continue
        reason = _hard_decline(dax, connected, dax_by_name)
        if not reason:
            reason = cross_fact_reason(
                dax,
                table_key,
                measure_rows,
                plan.fact_keys,
                plan.group_facts | set(plan.homed.get(name, ())),
            )
            if reason:
                plan.cross_fact.add(name)
        if reason:
            plan.declined[name] = reason
            dispositions.append((row, None))
            continue
        try:
            rewritten = rewrite_selectors(dax, plan.register)
            shape = parse_grouping(rewritten) if reads_query_grouping(dax) else None
        except DispatchDecline as exc:
            plan.declined[name] = str(exc)
            dispositions.append((row, None))
            continue
        found = _Candidate(name, rewritten, live_token_names(rewritten), original=dax)
        found.grouping = shape
        dispositions.append((row, found))

    candidates = [cand for _, cand in dispositions if cand is not None]
    for candidate in candidates:
        _collect_values(plan, candidate)
    for row, cand in dispositions:
        if cand is None:
            plan.process_rows.append(row)
            continue
        unusable = [p for p in cand.params if plan.params[p].default is None]
        if unusable:
            plan.declined[cand.name] = plan.params[unusable[0]].unusable_reason()
            plan.process_rows.append(row)
            continue
        numeric = [p for p in cand.params if plan.params[p].numeric]
        if numeric and cand.shape is None:
            # A number is a parameter only as the choice it selects (SWITCH / IF over it).
            plan.declined[cand.name] = (
                f"numeric selector {plan.params[numeric[0]].selector} is not read by a "
                f"SWITCH or IF on it: {cand.shape_reason}"
            )
            plan.process_rows.append(row)
            continue
        plan.candidates.setdefault(cand.name, cand)
        plan.process_rows.append({**row, "dax_expression": cand.rewritten})
    return plan


def _collect_values(plan: ViewSlicerPlan, cand: _Candidate) -> None:
    """The literals the rewritten DAX compares each parameter with, in order of appearance."""
    try:
        cand.shape = parse_case(cand.rewritten)
    except DispatchDecline as exc:
        cand.shape_reason = str(exc)
    if cand.shape is not None:
        if cand.shape.param not in plan.params:
            cand.shape = None
            cand.shape_reason = (
                "the choice reads a parameter this view does not register"
            )
        else:
            for value, _ in cand.shape.options:
                _add_value(plan.params[cand.shape.param], value, cand.shape.numeric)
    for match in _EQ_LITERAL.finditer(cand.rewritten):
        if match.group(1):
            _add_value(plan.params[match.group(1)], match.group(2), False)
        else:
            _add_value(plan.params[match.group(4)], match.group(3), False)


def _add_value(param: SelectorParameter, value: str, numeric: bool) -> None:
    param.kinds.add(numeric)
    if value not in param.values:
        param.values.append(value)


def finish_view(
    plan: ViewSlicerPlan,
    spec: MetricViewSpec,
    translator: DaxTranslator,
    report: SlicerReport,
) -> set[str]:
    """Apply the plan to the view ``process_table`` built: CASE rebuilds, bare parameter
    names, refusals, outcome per measure, and the parameters of the view. Returns the Power
    BI names of the measures it translated (their dependents are resolved by the caller).
    """
    switch_names = {
        m.measure_name for m in spec.measures if m.category == "switch_decomposition"
    }
    reserved = {str(d.get("name", "")) for d in spec.dimensions} | set(
        spec.fact_columns
    )
    plan.view_refs = llm_refs(spec.measures)
    for name, reason in plan.declined.items():
        row = plan.measure_rows.get(name)
        if row is not None and reads_query_grouping(_dax(row)):
            # A translation of a test of the query's filters (an LLM answer) is not kept: it
            # can only stand for the test with the data (COUNT(DISTINCT c) = 1 and the like).
            _refuse_grouping(spec, name, reason)
        if name in plan.cross_fact:
            # Whatever the translator made of it read this view's columns by name.
            _mark_untranslatable(spec, name, f"slicer parameter: {reason}")
            report.record(name, "declined", reason)
            continue
        for entry in spec.untranslatable:
            if _is_entry(entry, name) and _GROUPING_REASON not in entry.skip_reason:
                entry.skip_reason = f"slicer parameter: {reason}"
        report.record(name, "declined", reason)
    used: set[str] = set()
    for name, cand in plan.candidates.items():
        clash = [p for p in cand.params if plan.params[p].name in reserved]
        clash += [p for p in plan.grouping if p in reserved]
        if clash:
            reason = f"parameter {clash[0]} has the name of a column or dimension"
            _mark_untranslatable(spec, name, f"slicer parameter: {reason}")
            report.record(name, "declined", reason)
            continue
        if cand.grouping is not None:
            used |= _finish_grouping(plan, spec, cand, translator, report, switch_names)
            continue
        used |= _finish_candidate(plan, spec, cand, translator, report, switch_names)
    for param in plan.params.values():
        if param.name in used and param.default is not None:
            spec.parameters.append(param.to_dict())
    spec.parameters.extend(dict(p) for name, p in plan.grouping.items() if name in used)
    return {
        name
        for name, (outcome, _) in report.best.items()
        if name in plan.candidates and outcome in ("rule", "translated")
    }


_GROUPING_REASON = "selection measure (query's filters): "
_RANKX = re.compile(r"\bRANKX\s*\(", re.IGNORECASE)


def _refuse_grouping(spec: MetricViewSpec, name: str, reason: str) -> None:
    """The measure is a gap: its translations are removed; the reason the rules gave comes
    first (it is the more specific one, e.g. the static_ranks hint), then this one."""
    for measure in [m for m in spec.measures if _is_entry(m, name) and m.sql_expr]:
        _to_untranslatable(spec, measure, "")
    for entry in spec.untranslatable:
        if _is_entry(entry, name) and _GROUPING_REASON not in entry.skip_reason:
            if entry.skip_reason in GENERIC_REASONS and _RANKX.search(
                entry.dax_expression or ""
            ):
                # untranslated_reasons names RANKX later, with the static_ranks hint, which
                # says more than "a branch is not translated"; the run's limitations keep this
                # reason.
                continue
            mine = f"{_GROUPING_REASON}{reason}"
            entry.skip_reason = (
                f"{entry.skip_reason} ({mine})" if entry.skip_reason else mine
            )


def _finish_grouping(
    plan: ViewSlicerPlan,
    spec: MetricViewSpec,
    cand: _Candidate,
    translator: DaxTranslator,
    report: SlicerReport,
    switch_names: set[str],
) -> set[str]:
    """A switch on the query's filters (``selection_grouping.settle``); returns the
    parameters its translation reads."""
    if cand.grouping is None:
        raise RuntimeError("a grouping candidate was settled without a grouping")
    settled = settle(
        cand.grouping,
        plan.register_test,
        lambda branch: _branch_sql(plan, branch, translator),
    )
    if settled.sql is None:
        _refuse_grouping(spec, cand.name, settled.text)
        report.record(cand.name, "declined", settled.text)
        return set()
    names = set(plan.params)
    sql = _read_params(plan, substitute(settled.sql, names) or "")
    if any(not _carries(sql, p) for p in cand.params):
        reason = "the translation drops a selector parameter"
        _refuse_grouping(spec, cand.name, reason)
        report.record(cand.name, "declined", reason)
        return set()
    _remove_entries(spec, cand.name)
    difference = settled.text
    if cand.params:
        difference += "; " + _selector_text(plan, cand)[len(SELECTION_PREFIX) :]
    spec.measures.append(
        TranslationResult(
            measure_name=_final_name(spec, cand.name, switch_names),
            original_name=cand.name,
            sql_expr=sql,
            is_translatable=True,
            skip_reason=f"Selection measure ({settled.route.replace('_', ' ')} route)",
            dax_expression=cand.original,
            confidence="medium",
            category="single_table",
            pbi_kind=PBI_KIND,
            stated_difference=difference,
        )
    )
    report.record(cand.name, "rule", f"query's filters: {settled.route}")
    return set(settled.parameters) | {p for p in cand.params if _carries(sql, p)}


def _selector_text(plan: ViewSlicerPlan, cand: _Candidate) -> str:
    return selector_difference(plan.params[p].to_dict() for p in cand.params)


def _read_params(plan: ViewSlicerPlan, sql: str) -> str:
    """``sql`` with each bare read of a "nothing selected" parameter as ``NULLIF(p, '')``."""
    for param in plan.params.values():
        if param.nothing_selected:
            sql = re.sub(
                rf"(?<![\w.']){re.escape(param.name)}(?![\w'])", param.read_sql(), sql
            )
    return sql


def _finish_candidate(
    plan: ViewSlicerPlan,
    spec: MetricViewSpec,
    cand: _Candidate,
    translator: DaxTranslator,
    report: SlicerReport,
    switch_names: set[str],
) -> set[str]:
    """Settle one candidate; returns the parameter names its final translation reads."""
    rule_sql, rule_reason = _case_rule(plan, cand, translator)
    if rule_sql is not None:
        _remove_entries(spec, cand.name)
        name = _final_name(spec, cand.name, switch_names)
        spec.measures.append(
            TranslationResult(
                measure_name=name,
                original_name=cand.name,
                sql_expr=rule_sql,
                is_translatable=True,
                skip_reason=_comment(plan, cand, "a CASE over the parameter"),
                dax_expression=cand.original,
                confidence="medium",
                category="single_table",
                pbi_kind=PBI_KIND,
                stated_difference=_selector_text(plan, cand),
                approximation=cand.approximation,
            )
        )
        report.record(cand.name, "rule", "CASE over the parameter")
        return {p for p in plan.params if _carries(rule_sql, p)}
    translated = [m for m in spec.measures if _is_entry(m, cand.name) and m.sql_expr]
    if translated:
        return _adopt_translations(plan, spec, cand, translated, switch_names, report)
    entries = [u for u in spec.untranslatable if _is_entry(u, cand.name)]
    if not entries:
        report.record(cand.name, "declined", "not emitted in this view")
        return set()
    detail = rule_reason or cand.shape_reason or "no rule covers the expression"
    handed = "LLM attempted" if plan.llm_enabled else "LLM not enabled: needs the LLM"
    for entry in entries:
        entry.dax_expression = cand.original or entry.dax_expression
        entry.skip_reason = f"slicer parameter, not translated by rules ({detail}); {handed}: {entry.skip_reason}"
    report.record(cand.name, "llm", detail)
    return set()


def _adopt_translations(
    plan: ViewSlicerPlan,
    spec: MetricViewSpec,
    cand: _Candidate,
    translated: list[TranslationResult],
    switch_names: set[str],
    report: SlicerReport,
) -> set[str]:
    """A translation from the translator (or the LLM): the bare names, or a refusal."""
    names = set(plan.params)
    left_out = (
        other_facts(
            cand.original,
            plan.table_key,
            plan.measure_rows,
            plan.fact_keys,
            plan.group_facts,
        )
        if cand.name in plan.homed
        else []
    )
    for measure in translated:
        sql = substitute(measure.sql_expr, names) or ""
        if unlabelled(measure, left_out):
            _to_untranslatable(
                spec, measure, f"slicer parameter: {unlabelled(measure, left_out)}"
            )
            report.record(
                cand.name, "declined", "another fact's part left out without a label"
            )
            continue
        dropped = [p for p in cand.params if not _carries(sql, p)]
        if dropped:
            _to_untranslatable(
                spec,
                measure,
                f"the translation drops the selector parameter {dropped[0]}",
            )
            report.record(
                cand.name, "declined", "the translation drops a selector parameter"
            )
            continue
        measure.sql_expr = _read_params(plan, sql)
        measure.pbi_kind = PBI_KIND
        measure.stated_difference = _selector_text(plan, cand)
        measure.skip_reason = measure.skip_reason or _comment(
            plan, cand, "the translator"
        )
        if measure.measure_name in switch_names:
            measure.measure_name = f"{measure.measure_name}{MEASURE_SUFFIX}"
        report.record(cand.name, "translated", "translated by the translator")
    return {
        p
        for measure in translated
        if measure.sql_expr
        for p in plan.params
        if _carries(measure.sql_expr, p)
    }


def _carries(sql: str, param: str) -> bool:
    return (
        param in token_names(sql)
        or re.search(rf"\b{re.escape(param)}\b", sql) is not None
    )


def _case_rule(
    plan: ViewSlicerPlan, cand: _Candidate, translator: DaxTranslator
) -> tuple[str | None, str]:
    """``(sql, "")`` for the CASE over the parameter, or ``(None, reason)``."""
    if cand.shape is None:
        return None, cand.shape_reason
    shape = cand.shape
    # A measure homed here over several facts: another fact's branches are dropped (slicer_homed).
    dropped = DroppedBranches(
        lambda text: other_facts(
            text, plan.table_key, plan.measure_rows, plan.fact_keys, plan.group_facts
        )
    )

    def branch(value: str | None, text: str) -> str:
        if cand.name not in plan.homed:
            return _branch_sql(plan, text, translator)
        return dropped.branch(value, text, lambda t: _branch_sql(plan, t, translator))

    try:
        pieces = []
        for value, text in shape.options:
            if _UNSAFE_VALUE.search(value):
                raise DispatchDecline(
                    f'option "{value}" cannot be written as a literal'
                )
            literal = value if shape.numeric else _sql_string(value)
            pieces.append(f"WHEN {literal} THEN {branch(value, text)}")
        if shape.otherwise is not None:
            pieces.append(f"ELSE {branch(None, shape.otherwise)}")
    except DispatchDecline as exc:
        return None, str(exc)
    essence = dropped.essence_reason(shape, plan.params[shape.param].default)
    if essence:
        return None, essence
    cand.approximation = dropped.text()
    sql = " ".join([f"CASE {shape.param}", *pieces, "END"])
    for param in cand.params:
        if not _carries(sql, param):
            return None, f"the selector {param} is not carried into the translation"
    return substitute(sql, set(plan.params)), ""


_MAX_NESTING = 8


def _branch_sql(
    plan: ViewSlicerPlan, branch: str, translator: DaxTranslator, depth: int = 0
) -> str:
    """The SQL of one branch: a measure reference (its own branch, recursively), a
    composition of references (``slicer_branch``), or the translator's SQL of the text.
    """
    if depth > _MAX_NESTING:
        raise DispatchDecline("a branch refers to measures too deeply")
    branch = expanded_body(branch)  # VARs inlined: a referenced measure often has them
    reason = cross_fact_reason(
        branch, plan.table_key, plan.measure_rows, plan.fact_keys, plan.group_facts
    )
    if reason:
        raise CrossFactDecline(f"a branch {reason}")

    def resolve_ref(name: str) -> str:
        if plan.measure_ref is not None:
            ref = plan.measure_ref(name)
            if ref:
                return ref
        try:
            return _branch_sql(plan, plan.reference_dax(name), translator, depth + 1)
        except DispatchDecline:  # not rebuilt by the rules: the view's LLM translation
            if name in plan.view_refs:
                return plan.view_refs[name]
            raise

    def translate_text(text: str) -> str:
        if EXTERNAL_MEASURE.search(text):
            raise DispatchDecline("a branch reads an EXTERNALMEASURE")
        result = translator.translate(
            {
                "measure_name": "slicer_branch",
                "original_name": "slicer_branch",
                "dax_expression": text,
                "proposed_allocation": plan.table_key,
            },
            plan.table_key,
            trivial_only=plan.trivial_only,
        )
        if not result.is_translatable or not result.sql_expr:
            raise DispatchDecline(
                f"branch {text[:60]!r} is not translated by the rules: "
                f"{(result.skip_reason or '')[:80]}"
            )
        sql = str(result.sql_expr)
        lost = sorted(token_names(text) - token_names(sql))
        if lost:
            raise DispatchDecline(
                f"the translation of a branch drops the selector {lost[0]}"
            )
        return sql

    return branch_sql(branch, resolve_ref, translate_text)


def _sql_string(value: str) -> str:
    # Backslashes escaped too: a slicer value ending in one used to end the literal.
    return Literal(value.replace("\x00", "")).render("databricks")


def _comment(plan: ViewSlicerPlan, cand: _Candidate, how: str) -> str:
    parts = []
    for param_name in cand.params:
        param = plan.params[param_name]
        options = ", ".join(param.show(v) for v in param.values)
        parts.append(
            f"{param.name} ({param.selector}): options {options}, default {param.show(str(param.default))}"
        )
    return f"Slicer parameter, read by {how}: " + "; ".join(parts)


def _is_entry(measure: TranslationResult, name: str) -> bool:
    return measure.original_name == name and measure.category != "switch_decomposition"


def _remove_entries(spec: MetricViewSpec, name: str) -> None:
    spec.measures[:] = [m for m in spec.measures if not _is_entry(m, name)]
    spec.untranslatable[:] = [u for u in spec.untranslatable if not _is_entry(u, name)]


def _final_name(spec: MetricViewSpec, original: str, switch_names: set[str]) -> str:
    """The plain measure name, or ``<name>__selector`` when a per-option measure has it."""
    base = sanitize_measure_name(to_snake_case(original))
    taken = {m.measure_name for m in spec.measures} | {
        u.measure_name for u in spec.untranslatable
    }
    name = base
    if name in switch_names or name in taken:
        name = f"{base}{MEASURE_SUFFIX}"
    return name


def _mark_untranslatable(spec: MetricViewSpec, name: str, reason: str) -> None:
    """Annotate the measure's entries with ``reason``; translated entries are moved out."""
    for measure in [m for m in spec.measures if _is_entry(m, name) and m.sql_expr]:
        _to_untranslatable(spec, measure, reason)
    for entry in spec.untranslatable:
        if _is_entry(entry, name):
            entry.skip_reason = reason


def _to_untranslatable(
    spec: MetricViewSpec, measure: TranslationResult, reason: str
) -> None:
    if measure in spec.measures:
        spec.measures.remove(measure)
    measure.is_translatable = False
    measure.sql_expr = None
    measure.skip_reason = reason
    spec.untranslatable.append(measure)
