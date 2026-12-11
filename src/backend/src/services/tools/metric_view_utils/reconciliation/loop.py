"""Iterative generate → deploy → reconcile → refine loop.

The reconciliation layer verifies a UCMV against the live Power BI model. This
module closes the feedback loop: after each generation cycle it reconciles, and
feeds the measures that did NOT match (with sample PBI-vs-UCMV mismatches) back
into the next generation cycle, so the model refines the failing measures — up to
``max_cycles`` or until an overall cell-alignment target is reached.

Design: the three side-effecting steps (generate / deploy / reconcile) are
INJECTED callables, exactly like the reconciliation runner injects its query
executors. The loop itself is pure control flow, so it is unit-tested with fakes
and never touches Databricks or Power BI here. The composing tool
(``ucmv_reconciliation_tool`` / the generator) supplies the real callables.

Note: reconciliation queries a DEPLOYED metric view, so every cycle deploys — a
real, repeated side effect. The loop only runs when the caller has creds + a
warehouse; otherwise generation stays single-pass.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Optional

from ..raw_fields import RawMap, as_int, as_list, as_map, opt_float, str_or
from .view_status import status_counts

# A reconciliation report / generation output: a JSON-shaped mapping.
GenerateFn = Callable[[Optional[list[RawMap]]], Mapping[str, object] | None]
DeployFn = Callable[[RawMap], Mapping[str, object] | None]
ReconcileFn = Callable[[RawMap, RawMap], Mapping[str, object] | None]

# How many mismatching cells to carry back per measure as feedback — enough to
# show the pattern to the model, not the whole failing set.
_MAX_FEEDBACK_SAMPLES = 5


@dataclass
class CycleResult:
    """Outcome of one generate→deploy→reconcile cycle."""

    cycle: int
    overall_pct: float
    measures_at_100: int
    total_measures: int
    failing_measures: list[str] = field(default_factory=list)
    deploy_ok: bool = True
    note: str = ""
    # {view: error} for the views that did not deploy; the cycle reconciled the others.
    deploy_failures: dict[str, str] = field(default_factory=dict)
    # {view: [removed item (error)]}: what a deploy heal took out so the view deployed.
    deploy_healed: dict[str, list[str]] = field(default_factory=dict)
    # {view: error} for the deployed views the comparison with Power BI failed on.
    reconcile_errors: dict[str, str] = field(default_factory=dict)
    # {view: reason} for the views compared without an error but with no compared cell.
    not_compared: dict[str, str] = field(default_factory=dict)


@dataclass
class LoopResult:
    """The whole loop: per-cycle history plus the BEST cycle's artifacts."""

    cycles: list[CycleResult] = field(default_factory=list)
    final_yaml: RawMap = field(default_factory=dict)
    final_reconciliation: RawMap = field(default_factory=dict)
    # {view: {pct, cycle}}: the cycle each view's final YAML and result come from.
    best_by_view: dict[str, dict[str, object]] = field(default_factory=dict)
    stop_reason: str = (
        ""  # target_reached | converged | max_cycles | deploy_failed | no_recon
    )
    best_cycle: int = 0
    best_pct: float = 0.0
    # {view: error}: the deploy failures (after healing) of the cycle ``final_yaml`` is from.
    final_failures: dict[str, str] = field(default_factory=dict)


#: Failure keys that are not a metric view of ``final_yaml`` (a source view, an uncompared view).
_NOT_A_VIEW_FAILURE = ("source_layer:", "mapping:")
# ``deploy_outcome`` prefixes the deployer's status: "skipped" is a view never sent.
_SKIPPED = "skipped:"


def refused_views(result: LoopResult) -> dict[str, str]:
    """``{view: error}``: the views of ``final_yaml`` that failed to deploy, healing included, in
    the cycle their YAML comes from. A deploy step would fail on them the same way, so they are
    the run's refused views, not its definitions. A view whose best version was compared
    (``best_by_view``) deployed. Empty when the loop stopped because nothing deployed: then the
    YAML stays as it is, to fix and redeploy."""
    if result.stop_reason == "deploy_failed":
        return {}
    return {
        view: error
        for view, error in _failed_views(result).items()
        if not _never_sent(error)
    }


def not_sent_views(result: LoopResult) -> dict[str, str]:
    """``{view: reason}``: the views of ``final_yaml`` the deployer skipped without sending them
    (no measure, or a TODO placeholder source). They are not refused by the warehouse; the
    run reports them apart (``refused_views`` has the rest)."""
    if result.stop_reason == "deploy_failed":
        return {}
    return {
        view: error
        for view, error in _failed_views(result).items()
        if _never_sent(error)
    }


def _failed_views(result: LoopResult) -> dict[str, str]:
    return {
        view: error
        for view, error in result.final_failures.items()
        if view in result.final_yaml
        and view not in result.best_by_view
        and not view.startswith(_NOT_A_VIEW_FAILURE)
    }


def _never_sent(error: str) -> bool:
    """The deployer's ``skipped`` outcome: the view was not sent to the warehouse."""
    return error.startswith(_SKIPPED)


def _overall_pct(recon_report: RawMap) -> Optional[float]:
    """Overall cell-alignment percentage from a reconciliation report, or None
    when nothing was scored (so the loop can stop rather than divide by zero)."""
    overall = as_map(recon_report.get("overall"))
    total = overall.get("cells_total")
    if not total:
        return None
    return opt_float(overall.get("overall_cell_pct")) or 0.0


def build_refinement_feedback(
    recon_report: RawMap, target_pct: float = 100.0
) -> list[RawMap]:
    """Turn a reconciliation report into per-measure feedback for the measures
    below ``target_pct``. Each item is self-contained so the DAX-translation step
    can tell the model which measure was wrong and show a few real mismatches:

        {"view", "measure", "pct_aligned", "classification",
         "sample_mismatches": [{dimension, period, ucmv_value, pbi_value, delta}]}

    Only ``real_error`` / unclassified misses are surfaced — a measure classified
    as ``drift`` (PBI not refreshed) or ``known_defect`` is NOT a translation bug,
    so re-prompting on it would be noise.
    """
    feedback: list[RawMap] = []
    for view_name, view in as_map(recon_report.get("views")).items():
        for measure, info_raw in as_map(as_map(view).get("measures")).items():
            info = as_map(info_raw)
            pct = opt_float(info.get("pct_aligned"))
            if pct is None or pct >= target_pct:
                continue
            classification = str_or(info.get("classification"), "")
            if classification in ("drift", "known_defect", "aligned"):
                continue  # not a translation problem — don't re-prompt on it
            feedback.append(
                {
                    "view": view_name,
                    "measure": measure,
                    "pct_aligned": pct,
                    "classification": classification,
                    "sample_mismatches": as_list(info.get("sample_mismatches"))[
                        :_MAX_FEEDBACK_SAMPLES
                    ],
                }
            )
    return feedback


def feedback_to_prompt_map(feedback: object) -> dict[str, str]:
    """Normalise reconciliation feedback into ``{measure_name -> hint string}`` for
    the DAX-translation prompt. Accepts the ``build_refinement_feedback`` list OR a
    pre-built ``{measure: hint}`` dict; ignores junk."""
    if isinstance(feedback, Mapping):
        return {str(k): str(v) for k, v in feedback.items() if v}
    out: dict[str, str] = {}
    for item_raw in as_list(feedback):
        if not isinstance(item_raw, Mapping):
            continue
        item = as_map(item_raw)
        if not item.get("measure"):
            continue
        parts: list[str] = []
        if item.get("deploy_error"):
            parts.append(
                f"was removed because the view failed to deploy: {item['deploy_error']}"
            )
        pct = opt_float(item.get("pct_aligned"))
        if pct is not None:
            parts.append(f"only {pct:.1f}% of cells matched Power BI")
        for s_raw in as_list(item.get("sample_mismatches"))[:3]:
            s = as_map(s_raw)
            parts.append(
                f"[{s.get('dimension')}/{s.get('period')}] "
                f"UCMV={s.get('ucmv_value')} vs PBI={s.get('pbi_value')}"
            )
        out[str(item["measure"])] = (
            "; ".join(parts) if parts else "did not match Power BI"
        )
    return out


def run_reconciliation_loop(
    *,
    generate: GenerateFn,
    deploy: DeployFn,
    reconcile: ReconcileFn,
    max_cycles: int = 5,
    target_pct: float = 100.0,
    refine_pct: float | None = None,
) -> LoopResult:
    """Run the iterative loop.

    Injected callables:
    - ``generate(feedback) -> {"yaml": {view: yaml_str}, "mappings": {view: mapping}}``
      (``feedback`` is None on the first cycle, else the list from
      ``build_refinement_feedback``).
    - ``deploy(yaml) -> {"ok": bool, ...}`` — deploys the views; the loop needs a
      live view to reconcile. Return falsy/``ok=False`` to abort the loop. With
      ``deployed_views`` the cycle reconciles only those, and ``failures``
      (``{view: error}``) is kept on the cycle.
    - ``reconcile(yaml, mappings) -> recon_report`` — the reconciliation report
      with an ``overall`` block.

    Returns the BEST cycle's YAML + reconciliation (highest overall %), the
    per-cycle history, and why it stopped.

    Two numbers, two jobs. ``target_pct`` is the STOP criterion (the cycle that reaches it
    ends the loop). ``refine_pct`` decides what is retranslated: only measures below it are
    sent back to the LLM, the others are carried forward. It defaults to ``target_pct``; the
    generator passes the acceptance bar (``review_bar_pct``, 90), so a measure reconciled at
    90 to 99.9 % is no longer sent back to the model that already matched it.
    """
    refine = target_pct if refine_pct is None else refine_pct
    max_cycles = max(1, int(max_cycles))
    result = LoopResult()
    best_views: dict[str, tuple[float, int, object, RawMap]] = {}
    feedback: Optional[list[RawMap]] = None
    prev_pct: Optional[float] = None

    for cycle in range(1, max_cycles + 1):
        gen = as_map(generate(feedback))
        yaml_specs = as_map(gen.get("yaml"))
        mappings = as_map(gen.get("mappings"))

        deploy_out = as_map(deploy(yaml_specs))
        deploy_ok = bool(deploy_out.get("ok", True))
        failures = {
            str(k): str(v) for k, v in as_map(deploy_out.get("failures")).items()
        }
        if not deploy_ok:
            result.cycles.append(
                CycleResult(
                    cycle=cycle,
                    overall_pct=0.0,
                    measures_at_100=0,
                    total_measures=0,
                    deploy_ok=False,
                    note=str_or(deploy_out.get("error"), "deploy failed"),
                    deploy_failures=failures,
                )
            )
            result.stop_reason = "deploy_failed"
            if not result.final_yaml:
                result.final_yaml = (
                    yaml_specs  # the YAML stays available to fix and redeploy
                )
            break
        healed = {
            str(k): [str(x) for x in as_list(v)]
            for k, v in as_map(deploy_out.get("healed")).items()
        }
        # A healed view is compared as deployed: its healed YAML, its fresh mapping.
        yaml_overrides = as_map(deploy_out.get("yaml_overrides"))
        mapping_overrides = as_map(deploy_out.get("mapping_overrides"))
        yaml_specs = {**yaml_specs, **yaml_overrides}
        # A healed view without a new mapping is not compared: its old mapping may name
        # a dimension or measure the heal removed.
        mappings = {k: v for k, v in mappings.items() if k not in yaml_overrides}
        mappings = {**mappings, **mapping_overrides}
        if "deployed_views" in deploy_out:
            deployed = {str(v) for v in as_list(deploy_out.get("deployed_views"))}
            mappings = {k: v for k, v in mappings.items() if k in deployed}

        report = as_map(reconcile(yaml_specs, mappings))
        pct = _overall_pct(report)
        overall = as_map(report.get("overall"))
        cr = CycleResult(
            cycle=cycle,
            overall_pct=pct if pct is not None else 0.0,
            measures_at_100=as_int(overall.get("measures_at_100")),
            total_measures=as_int(overall.get("total_measures")),
            failing_measures=[
                str(f["measure"]) for f in build_refinement_feedback(report, refine)
            ],
            note=str_or(deploy_out.get("note"), ""),
            deploy_failures=failures,
            deploy_healed=healed,
            reconcile_errors={
                str(view): str(as_map(out).get("error"))
                for view, out in as_map(report.get("views")).items()
                if as_map(out).get("error")
            },
            not_compared={
                str(view): str(as_map(out).get("reason"))
                for view, out in as_map(report.get("views")).items()
                if as_map(out).get("status") == "not_compared"
                and not as_map(out).get("error")
            },
        )
        result.cycles.append(cr)

        # Nothing scored → cannot iterate on quality.
        if pct is None:
            result.stop_reason = "no_recon"
            if not result.final_yaml:
                result.final_yaml, result.final_reconciliation = yaml_specs, report
                result.final_failures = failures
            break

        _keep_best_views(best_views, cycle, report, yaml_specs)
        # Track the best cycle so a later, worse cycle never overwrites a good one.
        if pct > result.best_pct or not result.final_yaml:
            result.best_pct = pct
            result.best_cycle = cycle
            result.final_yaml = yaml_specs
            result.final_reconciliation = report
            result.final_failures = failures

        if pct >= target_pct:
            result.stop_reason = "target_reached"
            break
        if prev_pct is not None and pct <= prev_pct:
            result.stop_reason = "converged"  # no improvement — stop burning cycles
            break
        prev_pct = pct
        feedback = build_refinement_feedback(report, refine)
    else:
        result.stop_reason = "max_cycles"

    _merge_best_views(result, best_views)
    return result


def _view_pct(data: object) -> Optional[float]:
    summary = as_map(as_map(data).get("summary"))
    if not as_int(summary.get("cells_total")):
        return None
    return opt_float(summary.get("overall_cell_pct"))


def _keep_best_views(
    best: dict[str, tuple[float, int, object, RawMap]],
    cycle: int,
    report: RawMap,
    yaml_specs: RawMap,
) -> None:
    """Per view, the cycle where it matched Power BI best (its YAML and its result). A refine
    cycle can break one view while it improves another; the cycle total cannot tell."""
    for view, data in as_map(report.get("views")).items():
        pct = _view_pct(data)
        if pct is not None and (view not in best or pct > best[view][0]):
            best[view] = (pct, cycle, yaml_specs.get(view), as_map(data))


def _merge_best_views(
    result: "LoopResult", best: dict[str, tuple[float, int, object, RawMap]]
) -> None:
    """The result carries every view's best version and an overall from exactly those.
    A view no cycle scored keeps its entry from the chosen cycle's report (its status and
    reason), so the final reconciliation lists every view that was compared or tried."""
    if not best:
        return
    result.final_yaml = {
        **result.final_yaml,
        **{v: y for v, (_p, _c, y, _d) in best.items() if y is not None},
    }
    unscored = {
        str(v): d
        for v, d in as_map(result.final_reconciliation.get("views")).items()
        if v not in best
    }
    views = {**unscored, **{v: d for v, (_p, _c, _y, d) in best.items()}}
    total = sum(
        as_int(as_map(as_map(d).get("summary")).get("cells_total"))
        for d in views.values()
    )
    aligned = sum(
        as_int(as_map(as_map(d).get("summary")).get("cells_aligned"))
        for d in views.values()
    )
    at_100 = sum(
        as_int(as_map(as_map(d).get("summary")).get("measures_at_100"))
        for d in views.values()
    )
    measures = sum(
        as_int(as_map(as_map(d).get("summary")).get("total_measures"))
        for d in views.values()
    )
    result.final_reconciliation = {
        **result.final_reconciliation,
        "views": views,
        "overall": {
            "views": len(views),
            "views_by_status": status_counts(views),
            "cells_total": total,
            "cells_aligned": aligned,
            "overall_cell_pct": round(100.0 * aligned / total, 2) if total else 0.0,
            "measures_at_100": at_100,
            "total_measures": measures,
        },
    }
    result.best_by_view = {
        v: {"pct": p, "cycle": c} for v, (p, c, _y, _d) in best.items()
    }
