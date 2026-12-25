"""Iterative-reconciliation gate for the UC Metric View generator.

When reconciliation is requested (explicitly, or implied by a warehouse id) and
the call is not already running inside the loop, delegate to the
generate → deploy → reconcile → refine orchestrator. The loop calls the
generator back with reconciliation off, so there is no recursion.

``enable_reconciliation: false`` switches the loop off, also when a warehouse id
is set: a warehouse id implies the loop only while the option is unset. The
call's own value wins over the tool's configured one.

Missing prerequisites never fail silently: the returned reason names exactly
what is missing, and generation then runs single-pass. The reason is in the
answer twice: as ``reconciliation_skipped`` (the UI and the history read it) and
as an entry of ``warnings`` (a headless run lists it under ``tool_warnings``),
so a loop that stopped on an error does not look like a run that had none.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING

from .conversion_history_writer import DaxHistoryRecord

if TYPE_CHECKING:
    from src.services.tools.ucmv_iterative_recon import ToolRunner

logger = logging.getLogger(__name__)

_OFF_TEXTS = frozenset({"false", "0", "no", "off"})


def reconciliation_switched_off(tool: object, kwargs: Mapping[str, object]) -> bool:
    """Whether ``enable_reconciliation`` is set to false: in the call, else in the tool's
    configuration. Unset (None, or blank text) is not "off"."""
    configured = getattr(tool, "_default_config", None)
    for source in (kwargs, configured if isinstance(configured, Mapping) else {}):
        value = source.get("enable_reconciliation")
        if value is None or (isinstance(value, str) and not value.strip()):
            continue
        if isinstance(value, str):
            return value.strip().lower() in _OFF_TEXTS
        return not value
    return False


def reconciliation_note(skipped: str | None) -> dict[str, object]:
    """The generator's answer keys for a loop that was wanted and did not run:
    ``reconciliation_skipped`` (None when it ran or was not wanted) and, with a reason,
    the same text under ``warnings``."""
    note: dict[str, object] = {"reconciliation_skipped": skipped}
    if skipped:
        note["warnings"] = [skipped]
    return note


def store_final_definitions(
    tool: object, loop_out: Mapping[str, object], get: Callable[[str], object]
) -> None:
    """Store the loop's final definitions as the run's newest conversion-history row.

    Each generate cycle stores the views as it wrote them. The loop then heals a view that
    failed to deploy (``ucmv_recon_heal``) and deploys the healed definition; only its
    answer carried that one, so the run's files (``kasal.sdk.artifacts``, which reads the
    history first) and a deploy step after the run got the definition that had failed.
    A view the loop could not deploy, healing included (``deploy_refused``), is stored empty:
    an empty definition in a later row removes the earlier ones from the run's files.
    Fail-open: the answer still carries the definitions."""
    definitions = loop_out.get("yaml")
    save = getattr(tool, "_save_dax_to_conversion_history", None)
    refused = loop_out.get("deploy_refused")
    refused_names = [str(k) for k in refused] if isinstance(refused, Mapping) else []
    not_sent = loop_out.get("deploy_not_sent")
    if isinstance(not_sent, Mapping):
        refused_names += [str(k) for k in not_sent]
    if not isinstance(definitions, Mapping) or save is None:
        return
    definitions = {**dict(definitions), **{name: "" for name in refused_names}}
    if not definitions:
        return
    from src.services.tools.metric_view_utils.utils import run_async

    items = loop_out.get("untranslatable_items")
    mappings = loop_out.get("pbi_ucmv_mapping")
    try:
        run_async(
            save(
                DaxHistoryRecord(
                    raw_dax=[],
                    yaml_output=dict(definitions),
                    sql_output=loop_out.get("sql") or {},
                    workspace_id=get("workspace_id"),
                    dataset_id=get("dataset_id"),
                    catalog=get("catalog"),
                    schema=get("schema_name"),
                    untranslatable_items=(
                        list(items) if isinstance(items, list) else []
                    ),
                    pbi_ucmv_mapping=(
                        dict(mappings) if isinstance(mappings, Mapping) else {}
                    ),
                )
            )
        )
    except Exception as error:  # storing is fail-open, as for a cycle
        logger.warning(
            "[UCMV] the loop's final definitions were not stored: %s",
            error,
            exc_info=True,
        )


def run_reconciliation_gate(
    tool: ToolRunner,
    kwargs: dict[str, object],
    get: Callable[[str], object],
) -> tuple[str | None, str | None]:
    """Run the reconciliation loop when requested and possible.

    Returns ``(loop_report_json, skip_reason)``. ``loop_report_json`` is set when
    the loop ran and the caller must return it. ``skip_reason`` is set when
    reconciliation was wanted but did not run; it is None otherwise.
    """
    recon_requested = get("enable_reconciliation") or get("warehouse_id")
    if not recon_requested or kwargs.get("_in_recon_loop"):
        return None, None
    if reconciliation_switched_off(tool, kwargs):
        logger.info("[UCMV] enable_reconciliation is false: single-pass generation")
        return None, None

    # Reconciliation needs BOTH sides: a Databricks SQL warehouse (to deploy +
    # query the view) AND a Power BI connection + credentials (to pull the
    # ground-truth numbers). A warehouse alone is NOT enough — with no PBI creds
    # the loop deploys the view then fails every one on "pbi_workspace_id is
    # required", which surfaces as a generic "deploy failed". Name exactly what
    # is missing so the UI/history says why.
    from src.services.tools.metric_view_utils.reconciliation_prereqs import (
        missing_reconciliation_inputs,
    )

    missing = missing_reconciliation_inputs(get)
    if missing:
        skipped = (
            "Reconciliation was requested but did NOT run — missing: "
            f"{'; '.join(missing)}. Fill these in the UC Metric View "
            "Generator's Reconciliation tab to enable the live cell-by-cell "
            "Power BI check; generation ran single-pass."
        )
        logger.warning("[UCMV] %s", skipped)
        return None, skipped

    try:
        from src.services.tools.ucmv_iterative_recon import run_from_generator

        loop_out = run_from_generator(tool, kwargs)
        if loop_out is not None:
            store_final_definitions(tool, loop_out, get)
            return json.dumps(loop_out), None
        skipped = (
            "Reconciliation was requested but did NOT run — the warehouse "
            "or Power BI credentials could not be resolved; generation ran "
            "single-pass."
        )
        logger.warning("[UCMV] %s", skipped)
        return None, skipped
    except Exception as e:
        # The loop must never break generation: fall back to single-pass.
        skipped = (
            f"Reconciliation was requested but FAILED: {e}. The generate, deploy "
            "and compare loop stopped there: this answer is the single-pass "
            "generation, and no view of it was deployed or compared with Power BI "
            "by this run."
        )
        logger.warning(
            "[UCMV] %s — falling back to single-pass.", skipped, exc_info=True
        )
        return None, skipped
