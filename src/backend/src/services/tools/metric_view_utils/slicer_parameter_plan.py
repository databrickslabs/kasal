"""The first step of ``slicer_parameters``: ``plan_view``, before ``process_table``.

It rewrites the selector reads of a view's measures to parameter tokens, registers the
parameters and their options, and keeps the hard reasons a measure is not one. The plan it
returns (``ViewSlicerPlan``) is applied by ``slicer_parameters.finish_view``. Split out of
``slicer_parameters``, which re-exports these names.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field

from src.services.powerbi.switch_decomposition import reaches_external_measure

from .selection_grouping import GroupingShape, GroupingTest, parse_grouping
from .slicer_parameter_dax import (
    EXTERNAL_MEASURE,
    CaseShape,
    DispatchDecline,
    SelectorRef,
    live_selector_refs,
    live_token_names,
    parse_case,
    reads_query_grouping,
    rewrite_selectors,
)
from .slicer_parameter_model import SelectorParameter, _param_name, _unique
from .slicer_parameter_text import TOKEN_PREFIX
from .slicer_selection_rows import _dax, _is_selection, _pbi_name, cross_fact_reason

# A comparison of a parameter token with a text literal, either side.
_EQ_LITERAL = re.compile(
    rf'"{TOKEN_PREFIX}(\w+)"\s*=\s*"([^"]*)"|"([^"]*)"\s*=\s*"{TOKEN_PREFIX}(\w+)"'
)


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


@dataclass(frozen=True)
class SlicerScope:
    """What ``plan_view`` is told of the model around one view.

    ``connected``: the tables a relationship reaches (a selector is a table outside them).
    ``taken_names``: the names a parameter must not take. ``fact_keys``: the tables with a
    view; a measure that reads another one is not translated here (``cross_fact_reason``)
    unless it is one of ``group_facts`` (a multi-fact view, ``multi_fact_views.slicer_kwargs``,
    which also gives ``measure_ref``) or of the facts a measure ``homed`` here was homed away
    from (``slicer_homed``).
    """

    connected: set[str]
    taken_names: set[str]
    llm_enabled: bool
    trivial_only: bool
    fact_keys: set[str] | None = None
    group_facts: set[str] | None = None
    measure_ref: Callable[[str], str | None] | None = None
    homed: Mapping[str, list[str]] | None = None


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
    table_key: str, rows: list[dict], all_rows: list[dict], scope: SlicerScope
) -> ViewSlicerPlan:
    """Rewrite the selector reads of the view's measures and register their parameters.

    ``rows`` are the view's measures as ``process_table`` receives them; the returned
    ``process_rows`` replace them. ``all_rows`` is the whole model (branch references).
    ``scope`` says which tables are selectors and which facts a measure may read.
    """
    measure_rows = _measure_rows(all_rows)
    dax_by_name = {
        name: {"expression": _dax(row)} for name, row in measure_rows.items()
    }
    plan = ViewSlicerPlan(
        table_key,
        scope.llm_enabled,
        scope.trivial_only,
        measure_rows,
        connected=scope.connected,
        taken=set(scope.taken_names),
        fact_keys=set(scope.fact_keys or ()),
        group_facts=set(scope.group_facts or ()),
        measure_ref=scope.measure_ref,
        homed={str(k): list(v) for k, v in (scope.homed or {}).items()},
    )
    dispositions = [(row, _candidate(plan, row, dax_by_name)) for row in rows]
    for _, found in dispositions:
        if found is not None:
            _collect_values(plan, found)
    plan.process_rows.extend(
        _process_row(plan, row, cand) for row, cand in dispositions
    )
    return plan


def _measure_rows(all_rows: list[dict]) -> dict[str, dict]:
    """Every model measure by its name and by its Power BI name (first row wins)."""
    measure_rows: dict[str, dict] = {}
    for row in all_rows:
        for key in ("measure_name", "original_name"):
            if row.get(key):
                measure_rows.setdefault(str(row[key]), row)
    return measure_rows


def _candidate(
    plan: ViewSlicerPlan, row: dict, dax_by_name: dict[str, dict[str, str]]
) -> _Candidate | None:
    """The row's selector reads rewritten to tokens; None (and the reason in ``declined``
    when it is a selection measure) when it is not a candidate."""
    name = _pbi_name(row)
    dax = _dax(row)
    if not name or not _is_selection(dax, plan.connected):
        return None
    reason = _decline_reason(plan, name, dax, dax_by_name)
    if reason:
        plan.declined[name] = reason
        return None
    try:
        rewritten = rewrite_selectors(dax, plan.register)
        shape = parse_grouping(rewritten) if reads_query_grouping(dax) else None
    except DispatchDecline as exc:
        plan.declined[name] = str(exc)
        return None
    found = _Candidate(name, rewritten, live_token_names(rewritten), original=dax)
    found.grouping = shape
    return found


def _decline_reason(
    plan: ViewSlicerPlan, name: str, dax: str, dax_by_name: dict[str, dict[str, str]]
) -> str:
    """A hard reason, or the fact the measure reads beside this view's (``cross_fact``)."""
    reason = _hard_decline(dax, plan.connected, dax_by_name)
    if reason:
        return reason
    reason = cross_fact_reason(
        dax,
        plan.table_key,
        plan.measure_rows,
        plan.fact_keys,
        plan.group_facts | set(plan.homed.get(name, ())),
    )
    if reason:
        plan.cross_fact.add(name)
    return reason


def _process_row(plan: ViewSlicerPlan, row: dict, cand: _Candidate | None) -> dict:
    """The row ``process_table`` translates: the rewritten DAX of a kept candidate, else
    the row as it was (a refused candidate's reason goes to ``declined``)."""
    if cand is None:
        return row
    reason = _unusable_reason(plan, cand)
    if reason:
        plan.declined[cand.name] = reason
        return row
    plan.candidates.setdefault(cand.name, cand)
    return {**row, "dax_expression": cand.rewritten}


def _unusable_reason(plan: ViewSlicerPlan, cand: _Candidate) -> str:
    """Why a candidate's parameters cannot stand for its selectors ("" when they can)."""
    unusable = [p for p in cand.params if plan.params[p].default is None]
    if unusable:
        return plan.params[unusable[0]].unusable_reason()
    numeric = [p for p in cand.params if plan.params[p].numeric]
    if numeric and cand.shape is None:
        # A number is a parameter only as the choice it selects (SWITCH / IF over it).
        return (
            f"numeric selector {plan.params[numeric[0]].selector} is not read by a "
            f"SWITCH or IF on it: {cand.shape_reason}"
        )
    return ""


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
