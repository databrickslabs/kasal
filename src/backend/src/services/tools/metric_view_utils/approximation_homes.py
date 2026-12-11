"""A measure over several facts, homed on its main fact so the approximation round can offer it.

A measure whose columns are in more than one fact has no view: a view reads one fact. With
``multi_fact_views: conformed`` such a measure may get a combined view (``multi_fact_views.py``).
Without it, and with ``approximations: label`` and ``approximation_scope: all`` (the defaults)
and the LLM fallback on, it is homed on its main fact: the fact with a view that its DAX reads
most often (ties: the first the allocator lists). There it is translated like any other measure.
Its DAX still reads the other facts, and a view has none of their rows, so

* an exact LLM answer is refused (``llm_answer_checks.other_fact_violation`` with no statement):
  it could only leave the other facts' part out without saying so;
* an approximation is placed only when its statement names each fact whose part it leaves out
  ("the part from <fact> is not included").

The facts are recorded on the main fact's ``TableInfo.approximation_homes``, which is how the
check knows the measure was homed here. Pure over the mapping rows; no I/O.
"""

from __future__ import annotations

import re
from collections.abc import Mapping, MutableMapping
from typing import Protocol

from . import approximations
from .data_classes import TableInfo
from .measure_allocator import CROSS_FACT_KEY, VERDICT_KEY
from .multi_fact_builder import enabled as multi_fact_views_enabled
from .multi_fact_views import SlicerKwargs
from .multi_fact_views import slicer_kwargs as multi_fact_slicer_kwargs

#: Mapping-row key: the facts of a measure homed by this module (its main fact first).
HOMED_KEY = "_approximation_home"


def _facts(row: Mapping[str, object]) -> list[str]:
    for key in (CROSS_FACT_KEY, VERDICT_KEY):
        found = row.get(key)
        facts = found.get("facts") if isinstance(found, Mapping) else None
        if isinstance(facts, list) and len(facts) > 1:
            return [str(f) for f in facts if f]
    return []


def _reads(dax: str, table: str) -> int:
    return len(
        re.findall(rf"(?<![\w'])'?{re.escape(table)}'?\s*\[", dax, re.IGNORECASE)
    )


def main_fact(dax: str, facts: list[str]) -> str:
    """The fact the DAX reads most often; ties go to the first listed."""
    return max(facts, key=lambda fact: (_reads(dax, fact), -facts.index(fact)))


def rehome(
    mapping: list[dict],
    tables: Mapping[str, TableInfo],
    view_tables: set[str],
    config: Mapping[str, object],
    llm_enabled: bool,
) -> list[str]:
    """Home each measure over several facts on its main fact (module docstring). Returns the
    Power BI names moved."""
    if not llm_enabled or multi_fact_views_enabled(config):
        return []
    if approximations.round_scope(config) != "all":
        return []
    moved: list[str] = []
    for row in mapping:
        if str(row.get("proposed_allocation") or "") in view_tables:
            continue
        facts = [fact for fact in _facts(row) if fact in view_tables]
        if not facts:
            continue
        dax = str(row.get("dax_expression") or "")
        home = main_fact(dax, facts)
        row["proposed_allocation"] = home
        row[HOMED_KEY] = [home, *(f for f in _facts(row) if f != home)]
        name = str(row.get("original_name") or row.get("measure_name") or "")
        tables[home].approximation_homes[name] = [f for f in _facts(row) if f != home]
        moved.append(name)
    return moved


class HomedSlicerKwargs(SlicerKwargs, total=False):
    """``SlicerKwargs`` and the measures homed on the view (``plan_view``'s ``homed``)."""

    homed: dict[str, list[str]]


def slicer_kwargs(pipeline: object, table_key: str) -> HomedSlicerKwargs:
    """The selection planner's arguments for the view of ``table_key``: those of a multi-fact
    view (``multi_fact_views.slicer_kwargs``) and the measures homed here (``slicer_homed``).
    """
    kwargs = HomedSlicerKwargs(**multi_fact_slicer_kwargs(pipeline, table_key))
    info = (getattr(pipeline, "mquery_tables", None) or {}).get(table_key)
    if info is not None and info.approximation_homes:
        kwargs["homed"] = dict(info.approximation_homes)
    return kwargs


class _Pipeline(Protocol):
    """What ``rehome_in`` reads of ``MetricViewPipeline`` (read-only, so any mapping type fits)."""

    @property
    def mapping(self) -> list[dict]: ...

    @property
    def mquery_tables(self) -> Mapping[str, TableInfo]: ...

    @property
    def config(self) -> Mapping[str, object]: ...

    @property
    def llm_config(self) -> Mapping[str, object] | None: ...

    @property
    def _limitations(self) -> MutableMapping[str, object]: ...

    def _view_tables(self) -> set[str]: ...


def rehome_in(pipeline: _Pipeline) -> None:
    """``rehome`` over a pipeline's rows, before they are grouped by table; the moved measures
    are listed in the run's limitations (``approximation_homes``)."""
    moved = rehome(
        pipeline.mapping,
        pipeline.mquery_tables,
        pipeline._view_tables(),
        pipeline.config,
        bool((pipeline.llm_config or {}).get("use_llm_fallback")),
    )
    if moved:
        pipeline._limitations["approximation_homes"] = moved
