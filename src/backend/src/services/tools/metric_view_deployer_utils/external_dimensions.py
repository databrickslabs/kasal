"""Dimensions somebody else added to a deployed metric view: report them, and keep them.

``verify_view`` is the deployer's ``verify`` for one view. A view whose live definition
is the YAML plus added dimensions only is reported as ``external_additive_change`` with
the added names, not as ``differs`` (the classes are defined in
``metric_view_utils/drift/external_change.py``).

``prepare_redeploy`` runs before a ``CREATE OR REPLACE``, which would otherwise delete
every dimension the YAML does not name. What it does with the dimensions only the
deployed view has is set by ``external_dimensions`` in the tool's configuration (it is
not an argument an agent can pass):

  keep (default)  append them to the YAML that is deployed
  overwrite       deploy the YAML as it is; the result names what was removed
  ask             leave the view as it is and return ``needs_decision``, for a person
                  to choose keep or overwrite and run the deploy again

The deployer keeps no record of what it deployed earlier. When the YAML also differs
from the deployed view elsewhere, it cannot tell a dimension added by someone else from
one an earlier YAML had and this one dropped; both are treated the same, and the result
says ``provenance: unproven``.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass

from src.services.tools.metric_view_utils.drift.external_change import (
    EXTERNAL_ADDITIVE,
    classify_external_change,
    merge_dimensions,
    plan_redeploy,
)

from .definition import (
    deployed_spec_from_describe,
    parse_yaml_spec,
    verify_describe_outcome,
)
from .sql_helpers import SqlRunner, error_text
from .yaml_safety import yaml_is_safe

KEEP = "keep"
OVERWRITE = "overwrite"
ASK = "ask"
POLICIES = (KEEP, OVERWRITE, ASK)
DEFAULT_POLICY = KEEP
NEEDS_DECISION = "needs_decision"

_NOT_FOUND = re.compile(r"not[ _]found|does not exist|cannot be found", re.IGNORECASE)


def resolve_policy(value: object) -> tuple[str, str | None]:
    """``(policy, error)`` for the configured ``external_dimensions`` value."""
    if value is None or (isinstance(value, str) and not value.strip()):
        return DEFAULT_POLICY, None
    policy = str(value).strip().lower()
    if policy in POLICIES:
        return policy, None
    return DEFAULT_POLICY, (
        f"Unknown external_dimensions {value!r}; expected one of: {', '.join(POLICIES)}"
    )


def dry_run_note(policy: str) -> dict[str, object]:
    """What a dry run says: it sends nothing, so it has not read the deployed view."""
    return {"policy": policy, "checked": False}


def _describe(view_name: str) -> str:
    return f"DESCRIBE TABLE EXTENDED {view_name} AS JSON"


def verify_view(
    run_sql: SqlRunner, view_fqn: str, repo: Mapping[str, object]
) -> dict[str, object]:
    """``verify`` for one view, with the added-dimensions-only case as its own status."""
    outcome = run_sql(_describe(view_fqn))
    result = verify_describe_outcome(outcome, view_fqn, repo)
    if result.get("status") != "differs":
        return result
    deployed = deployed_spec_from_describe(outcome.get("data"))
    if deployed is None:
        return result
    change = classify_external_change(repo, deployed)
    if not change.additive:
        return result
    return {
        **result,
        "status": EXTERNAL_ADDITIVE,
        "added_dimensions": change.added_dimensions,
        "note": (
            "the deployed view is the YAML plus dimensions added outside Kasal; "
            "nothing the YAML defines has changed"
        ),
    }


@dataclass(frozen=True)
class Prepared:
    """Outcome of ``prepare_redeploy`` for one view."""

    #: the YAML to deploy (the input, or the input plus the kept dimensions)
    yaml: str
    #: the ``external_dimensions`` section of the view's result, when there is one
    report: dict[str, object] | None = None
    #: set when the view must not be deployed now: the result to return instead
    held: dict[str, object] | None = None


def prepare_redeploy(
    run_sql: SqlRunner, view_name: str, yaml_content: str, policy: str
) -> Prepared:
    """Read the deployed view and decide what the redeploy does with its extra dimensions."""
    outcome = run_sql(_describe(view_name))
    if not outcome.get("success"):
        if _NOT_FOUND.search(error_text(outcome)):
            return Prepared(yaml_content)  # first deploy: nothing to keep
        return Prepared(
            yaml_content,
            {
                "policy": policy,
                "checked": False,
                "note": "the deployed definition could not be read before the "
                "redeploy; dimensions added outside Kasal, if any, were not kept",
            },
        )
    deployed = deployed_spec_from_describe(outcome.get("data"))
    repo = parse_yaml_spec(yaml_content)
    if deployed is None or repo is None:
        return Prepared(yaml_content)
    plan = plan_redeploy(repo, deployed)
    if not plan.deployed_only:
        return Prepared(yaml_content)

    report: dict[str, object] = {
        "policy": policy,
        "dimensions": plan.deployed_only,
        "provenance": EXTERNAL_ADDITIVE if plan.proven else "unproven",
    }
    if plan.collisions:
        report["collisions"] = plan.collisions
    names = ", ".join(plan.deployed_only)

    if policy == ASK:
        report["action"] = "none"
        return Prepared(
            yaml_content,
            report,
            {
                "status": NEEDS_DECISION,
                "view_name": view_name,
                "external_dimensions": report,
                "message": (
                    f"not deployed: the deployed view has {len(plan.deployed_only)} "
                    f"dimension(s) the YAML does not have ({names}). Set "
                    "external_dimensions to 'keep' or 'overwrite' in the tool's "
                    "configuration and run the deploy again"
                ),
            },
        )
    if policy == OVERWRITE or not plan.keep:
        report["action"] = "overwritten"
        return Prepared(yaml_content, report)

    merged, problems = merge_dimensions(yaml_content, plan.keep)
    if merged is not None and not yaml_is_safe(merged):
        merged, problems = None, ["a kept dimension holds a dangerous SQL pattern"]
    if merged is None:
        report["action"] = "none"
        return Prepared(
            yaml_content,
            report,
            {
                "status": "error",
                "view_name": view_name,
                "external_dimensions": report,
                "message": (
                    f"could not carry over the dimensions only the deployed view has "
                    f"({names}): {'; '.join(problems)}. View left as is; set "
                    "external_dimensions to 'overwrite' to deploy without them"
                ),
            },
        )
    report["action"] = "kept"
    report["kept"] = [str(item["name"]) for item in plan.keep]
    return Prepared(merged, report)


def annotate(entry: dict[str, object], prepared: Prepared) -> dict[str, object]:
    """Add the ``external_dimensions`` section, and what it means, to a deploy result."""
    report = prepared.report
    if report is None:
        return entry
    entry["external_dimensions"] = report
    notes: list[str] = []
    collisions = report.get("collisions")
    if entry.get("status") == "error":
        if report.get("action") == "kept":
            notes.append(
                "the view is as it was; the statement that failed carried over "
                f"{len(_names(report.get('kept')))} dimension(s) from the deployed "
                f"view ({', '.join(_names(report.get('kept')))}); if the error names "
                "one of them, set external_dimensions to 'overwrite'"
            )
    elif report.get("action") == "overwritten":
        notes.append(
            "this redeploy removed dimension(s) only the deployed view had: "
            + ", ".join(_names(report.get("dimensions")))
        )
    elif collisions:
        notes.append(
            "not kept, the YAML uses the name for another column: "
            + ", ".join(_names(collisions))
        )
    if notes:
        existing = entry.get("message")
        entry["message"] = "; ".join(([str(existing)] if existing else []) + notes)
    return entry


def _names(value: object) -> list[str]:
    return [str(v) for v in value] if isinstance(value, list) else []


def decisions_needed(
    results: Mapping[str, Mapping[str, object]],
) -> list[dict[str, object]]:
    """One entry per view waiting for a keep / overwrite decision."""
    waiting: list[dict[str, object]] = []
    for view, result in results.items():
        if result.get("status") != NEEDS_DECISION:
            continue
        report = result.get("external_dimensions")
        waiting.append(
            {
                "view": view,
                "view_name": result.get("view_name"),
                "dimensions": (
                    report.get("dimensions") if isinstance(report, Mapping) else []
                ),
                "options": [KEEP, OVERWRITE],
                "how": "set external_dimensions in the Metric View Deployer's "
                "configuration and run the deploy again",
            }
        )
    return waiting
