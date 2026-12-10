"""The passes that add measures and notes after the views have their dimensions (one call from the
pipeline, so ``pipeline.py`` does not grow).

Order matters: a share of a total first (its helper ``<m>_all`` is the one a ratio under removal
reuses when the two are equal), then a ratio under a removed context, then the what-if parameters
(their notes and the report, after every reason is set).
"""

from __future__ import annotations

from typing import Protocol

from . import (
    ratio_under_removal,
    selection_measures,
    share_of_total,
    stated_differences,
    static_ranks,
    what_if_values,
)
from .data_classes import MetricViewSpec


class _HelperHost(Protocol):
    """What the passes read of the pipeline: its specs, its limitations, its mapping and config."""

    all_specs: dict[str, MetricViewSpec]
    _limitations: dict
    mapping: list[dict]
    config: dict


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
    changed.update(static_ranks.add_static_ranks(host.all_specs, host.config, host._limitations))
    stated_differences.apply(host.all_specs)
    # Last: a measure that reads a selection measure carries its difference too.
    selection_measures.inherit_differences(host.all_specs)
    return sorted(changed)
