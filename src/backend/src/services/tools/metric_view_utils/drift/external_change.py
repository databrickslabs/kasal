"""A dimension somebody else added to a deployed metric view is not drift.

A deployed metric view can gain dimensions that Kasal's YAML does not have, for
example when another tool runs ``ALTER VIEW`` on it to expose a column. Measured
against the YAML the view "differs", yet nothing Kasal wrote has changed.

``classify_external_change`` reuses the deployer's field-by-field comparison
(``definition_differences``) and puts a pair of definitions in one of three classes:

  unchanged                  no difference
  external_additive_change   every difference is a dimension that only the deployed
                             view has: no measure added, changed or removed, no
                             dimension of the YAML changed or removed, the same
                             source, joins, filter, parameters and materialization
  drift                      anything else, exactly as before

``plan_redeploy`` and ``merge_dimensions`` serve a redeploy that keeps such
dimensions. The merge is textual, like the drift patcher: the dimensions are
appended to the YAML's ``dimensions:`` block and every other line stays as it is.

Pure functions: no I/O.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field

import yaml

from src.services.tools.metric_view_deployer_utils.definition import (
    definition_differences,
    item_names,
    only_deployed,
)
from src.services.tools.metric_view_utils.drift.patcher import (
    _block_span,
    _content_end,
    _item_indent,
    _render_items,
)

UNCHANGED = "unchanged"
EXTERNAL_ADDITIVE = "external_additive_change"
DRIFT = "drift"

_DIMENSIONS = "dimensions"


@dataclass(frozen=True)
class ExternalChange:
    """How a deployed definition differs from the YAML it was deployed from."""

    status: str
    added_dimensions: list[str] = field(default_factory=list)
    other_differences: list[str] = field(default_factory=list)

    @property
    def additive(self) -> bool:
        return self.status == EXTERNAL_ADDITIVE


def deployed_only_dimensions(
    repo: Mapping[str, object], deployed: Mapping[str, object]
) -> list[str]:
    """Names of the dimensions only the deployed view has, in deployed order."""
    ours = set(item_names(repo, _DIMENSIONS))
    return [name for name in item_names(deployed, _DIMENSIONS) if name not in ours]


def classify_external_change(
    repo: Mapping[str, object], deployed: Mapping[str, object]
) -> ExternalChange:
    """Class of the difference between a YAML spec and the deployed spec."""
    differences = definition_differences(repo, deployed)
    if not differences:
        return ExternalChange(UNCHANGED)
    added = deployed_only_dimensions(repo, deployed)
    additions = {only_deployed("dimension", name) for name in added}
    other = [d for d in differences if d not in additions]
    if added and not other:
        return ExternalChange(EXTERNAL_ADDITIVE, added)
    return ExternalChange(DRIFT, added, other)


@dataclass(frozen=True)
class RedeployPlan:
    """What a redeploy of ``repo`` over ``deployed`` does to the deployed-only dimensions."""

    #: every dimension only the deployed view has, in deployed order
    deployed_only: list[str]
    #: the ones a redeploy can carry over, as the deployed view defines them
    keep: list[dict[str, object]]
    #: the ones whose name the YAML already uses for another column when case is
    #: ignored; the YAML's column wins and the deployed dimension cannot be kept
    collisions: list[str]
    #: True when the deployed view is the YAML plus these dimensions and nothing else
    proven: bool


def plan_redeploy(
    repo: Mapping[str, object], deployed: Mapping[str, object]
) -> RedeployPlan:
    names = deployed_only_dimensions(repo, deployed)
    taken = {
        name.lower()
        for key in ("measures", _DIMENSIONS)
        for name in item_names(repo, key)
    }
    by_name = {
        item["name"]: item
        for item in _as_list(deployed.get(_DIMENSIONS))
        if isinstance(item, dict) and isinstance(item.get("name"), str)
    }
    keep: list[dict[str, object]] = []
    collisions: list[str] = []
    for name in names:
        if name.lower() in taken:
            collisions.append(name)
            continue
        taken.add(name.lower())
        keep.append(dict(by_name[name]))
    proven = bool(names) and classify_external_change(repo, deployed).additive
    return RedeployPlan(names, keep, collisions, proven)


def _as_list(value: object) -> list[object]:
    return value if isinstance(value, list) else []


def merge_dimensions(
    yaml_text: str, dimensions: list[dict[str, object]]
) -> tuple[str | None, list[str]]:
    """``yaml_text`` with ``dimensions`` appended to its ``dimensions:`` block.

    Returns ``(text, [])``, or ``(None, problems)`` when the result does not parse
    to the same definition plus exactly these dimensions.
    """
    if not dimensions:
        return yaml_text, []
    lines = yaml_text.split("\n")
    span = _block_span(lines, _DIMENSIONS)
    if span is None:
        while lines and not lines[-1].strip():
            lines.pop()
        lines += [f"{_DIMENSIONS}:", ""]
        span = (len(lines) - 2, len(lines) - 1)
    at = _content_end(lines, span)
    lines[at:at] = _render_items(dimensions, _item_indent(lines, span))
    merged = "\n".join(lines)
    problems = _merge_problems(yaml_text, merged, dimensions)
    return (None, problems) if problems else (merged, [])


def _merge_problems(
    original_text: str, merged_text: str, added: list[dict[str, object]]
) -> list[str]:
    try:
        original = yaml.safe_load(original_text)
        merged = yaml.safe_load(merged_text)
    except yaml.YAMLError as exc:
        return [f"the merged YAML does not parse: {exc}"]
    if not isinstance(original, dict) or not isinstance(merged, dict):
        return ["the merged YAML is not a mapping"]
    problems = [
        f"top-level '{key}' changed"
        for key in sorted(set(original) | set(merged), key=str)
        if key != _DIMENSIONS and original.get(key) != merged.get(key)
    ]
    before = _as_list(original.get(_DIMENSIONS))
    after = _as_list(merged.get(_DIMENSIONS))
    if after != before + list(added):
        problems.append(
            "the dimensions are not the YAML's own followed by the kept ones"
        )
    return problems
