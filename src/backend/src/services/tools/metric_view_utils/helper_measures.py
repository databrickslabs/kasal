"""The passes that add measures and notes after the views have their dimensions (one call from the
pipeline, so ``pipeline.py`` does not grow).

Order matters: a share of a total first (its helper ``<m>_all`` is the one a ratio under removal
reuses when the two are equal), then a ratio under a removed context, then the what-if parameters
(their notes and the report, after every reason is set).
"""

from __future__ import annotations

from typing import Protocol

from . import (
    approximations,
    calendar_rows,
    cross_fact_parts,
    disconnected_totals,
    ratio_under_removal,
    selection_measures,
    share_of_total,
    source_approximation,
    stated_differences,
    static_ranks,
    what_if_values,
)
from .data_classes import MetricViewSpec, TableInfo


class _HelperHost(Protocol):
    """What the passes read of the pipeline: its specs, its limitations, its mapping and config."""

    all_specs: dict[str, MetricViewSpec]
    _limitations: dict
    mapping: list[dict]
    config: dict
    mquery_tables: dict[str, TableInfo]

    @property
    def translator(self) -> cross_fact_parts.Translator: ...


def add_helpers(host: _HelperHost) -> list[str]:
    """Run the passes in order. Returns the views whose measures or reasons changed (their comments
    are rebuilt by the caller)."""
    changed = set(share_of_total.add_share_helpers(host.all_specs))
    changed.update(ratio_under_removal.add_ratio_helpers(host.all_specs))
    changed.update(
        what_if_values.finish(
            host.all_specs, host.mapping, host.config, host._limitations
        )
    )
    # After the what-if pass: the rank pass reads each measure's own DAX, which that pass restores.
    changed.update(
        static_ranks.add_static_ranks(host.all_specs, host.config, host._limitations)
    )
    # After the ranks (their source is the body the calendar rows wrap), before the totals (a total
    # is on every row, the calendar's rows included).
    changed.update(
        calendar_rows.add_calendar_rows(host.all_specs, host.config, host._limitations)
    )
    changed.update(
        disconnected_totals.add_totals(
            host.all_specs,
            host.mapping,
            host.mquery_tables,
            host._limitations,
            static_ranks.fact_query,
        )
    )
    # A measure over several facts that no combined view holds: its main fact's view, with the part
    # of each other fact joined on the keys they share (cross_fact_parts.py). After the totals and
    # the calendar, whose source queries it wraps.
    changed.update(
        cross_fact_parts.place(
            host.mapping,
            host.all_specs,
            host.mquery_tables,
            host.translator,
            host.config,
            host._limitations,
        )
    )
    stated_differences.apply(host.all_specs)
    # A source read past a row limit: its measures' approximation or stated difference
    # (source_approximation.py), before both are propagated below.
    changed.update(
        source_approximation.label_measures(host.all_specs, host.mquery_tables)
    )
    # Last: a measure that reads a measure with a stated difference carries it (any arithmetic
    # of measures), one that reads a selection measure its selection difference, and one that
    # reads an approximated measure its approximation (listed in limitations["approximations"]).
    changed.update(stated_differences.inherit(host.all_specs))
    selection_measures.inherit_differences(host.all_specs)
    changed.update(
        approximations.finish(host.all_specs, host.config, host._limitations)
    )
    return sorted(changed)
