"""Assembly of the pipeline config and of the raw Power Query M sources.

Merges the optional overlays (per-model naming vocabulary, implicit-column
measures, reconciliation carry-forward overrides) into the pipeline config, and
recovers raw Power Query M sources to SQL when LLM fallback is on.
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass

from src.services.tools.metric_view_utils.what_if_values import (
    MODE_OPTION as WHAT_IF_MODE_OPTION,
)
from src.services.tools.metric_view_utils.static_rank_shapes import (
    OPTION as STATIC_RANKS_OPTION,
)
from src.services.tools.metric_view_utils.approximations import (
    OPTION as APPROXIMATIONS_OPTION,
)
from src.services.tools.metric_view_utils.approximations import (
    SCOPE_OPTION as APPROXIMATION_SCOPE_OPTION,
)
from src.services.tools.metric_view_utils.approximations import (
    parse_mode as parse_approximations,
)
from src.services.tools.metric_view_utils.approximations import (
    parse_scope as parse_approximation_scope,
)
from src.services.tools.metric_view_utils.calendar_rows import (
    OPTION as CALENDAR_ROWS_OPTION,
)
from src.services.tools.metric_view_utils.calendar_rows import (
    parse_mode as parse_calendar_rows,
)
from src.services.tools.metric_view_utils.static_rank_shapes import (
    flag as static_ranks_flag,
)
from src.services.tools.metric_view_utils.selection_measures import (
    OPTION as SELECTION_OPTION,
)
from src.services.tools.metric_view_utils.selection_measures import selection_mode
from src.services.tools.metric_view_utils.what_if_values import OPTION as WHAT_IF_OPTION
from src.services.tools.metric_view_utils.what_if_values import parse_option
from .shared_types import RunAsync, as_list, as_str, parse_json_input

logger = logging.getLogger(__name__)


def _bucket(config: dict[str, object], key: str) -> dict[str, object]:
    """``config[key]`` as a dict, created (or replaced if not a dict) as needed."""
    existing = config.get(key)
    if isinstance(existing, dict):
        return existing
    fresh: dict[str, object] = {}
    config[key] = fresh
    return fresh


def _apply_naming_config(config: dict[str, object], naming_raw: object) -> None:
    """Per-model naming/period vocabulary for the metadata lint and period folding.

    The reference model's values are the defaults; only other models supply it.
    Lands under config["naming_config"] where the pipeline (lint) and JoinDetector
    (period) read it.
    """
    if not naming_raw:
        return
    try:
        naming = parse_json_input(naming_raw, {})
        if isinstance(naming, dict) and naming:
            config["naming_config"] = naming
    except (json.JSONDecodeError, TypeError) as e:
        logger.warning("[UCMV] Failed to parse naming_config: %s", e)


def _merge_implicit_column_measures(
    config: dict[str, object], implicit_raw: object
) -> None:
    """Implicit visual-column measures ride inside ``config``, same bucket shape as
    switch_decompositions — merge rather than overwrite, in case config_json already
    carried one (e.g. a manually supplied config in a standalone/JSON-mode run).
    """
    if not implicit_raw:
        return
    try:
        implicit = parse_json_input(implicit_raw, {})
        if isinstance(implicit, dict) and implicit:
            bucket = _bucket(config, "implicit_column_measures")
            for table, entries in implicit.items():
                target = bucket.setdefault(table, [])
                if isinstance(target, list):
                    target.extend(as_list(entries))
    except (json.JSONDecodeError, TypeError) as e:
        logger.warning("[UCMV] Failed to parse implicit_column_measures: %s", e)


def _merge_manual_overrides(config: dict[str, object], overrides_raw: object) -> None:
    """Carry-forward overrides from the reconciliation loop.

    Measures that already reconciled in a PRIOR cycle arrive as manual_overrides,
    so table_processor reuses their SQL verbatim and drops them from the LLM batch.
    Only the measures that MISSED are re-translated on a refine cycle.
    """
    if not overrides_raw:
        return
    try:
        overrides = (
            parse_json_input(overrides_raw, {})
            if isinstance(overrides_raw, str)
            else overrides_raw
        )
        if isinstance(overrides, dict) and overrides:
            bucket = _bucket(config, "manual_overrides")
            for table, entries in overrides.items():
                if isinstance(entries, list):
                    target = bucket.setdefault(table, [])
                    if isinstance(target, list):
                        target.extend(entries)
    except (json.JSONDecodeError, TypeError) as e:
        logger.warning("[UCMV] Failed to parse manual_overrides: %s", e)


def apply_config_overlays(
    config: dict[str, object],
    *,
    in_recon_loop: bool,
    naming_raw: object,
    implicit_column_measures_raw: object,
    manual_overrides_raw: object,
    pinned_overrides: object = None,
    what_if_raw: object = None,
    what_if_mode_raw: object = None,
    static_ranks_raw: object = None,
    selection_measures_raw: object = None,
    calendar_rows_raw: object = None,
    approximations_raw: object = None,
    approximation_scope_raw: object = None,
) -> None:
    """Merge the optional overlays into ``config`` (mutates it in place).

    ``pinned_overrides`` (rerun pins) go LAST: the first override of a measure wins, so a
    carry-forward or user override of the same measure takes precedence over a pin."""
    # Cross-fact UNION sources are emitted ONLY inside the reconciliation loop,
    # where PBI validates the numbers cell-by-cell (see cross_table_source_planner).
    if in_recon_loop:
        config["reconciliation_active"] = True
    _apply_naming_config(config, naming_raw)
    _merge_implicit_column_measures(config, implicit_column_measures_raw)
    _merge_manual_overrides(config, manual_overrides_raw)
    _merge_manual_overrides(config, pinned_overrides)
    # After the merges: a skeleton entry passed as a tool argument is a note as well.
    _drop_placeholder_overrides(config)
    if what_if_raw is not None and what_if_raw != "":
        config[WHAT_IF_OPTION] = parse_option(what_if_raw)
    if what_if_mode_raw is not None and str(what_if_mode_raw).strip():
        config[WHAT_IF_MODE_OPTION] = str(what_if_mode_raw).strip().lower()
    if static_ranks_raw is not None and str(static_ranks_raw).strip():
        config[STATIC_RANKS_OPTION] = static_ranks_flag(static_ranks_raw)
    if selection_measures_raw is not None and str(selection_measures_raw).strip():
        # Validated here, so a wrong value fails the run before anything is generated.
        config[SELECTION_OPTION] = selection_mode(
            {SELECTION_OPTION: selection_measures_raw}
        )
    if calendar_rows_raw is not None and str(calendar_rows_raw).strip():
        config[CALENDAR_ROWS_OPTION] = parse_calendar_rows(calendar_rows_raw)
    if approximations_raw is not None and str(approximations_raw).strip():
        config[APPROXIMATIONS_OPTION] = parse_approximations(approximations_raw)
    elif config.get(APPROXIMATIONS_OPTION) is not None:
        # A value from config_json is validated as well: a wrong one fails before generation.
        config[APPROXIMATIONS_OPTION] = parse_approximations(
            config[APPROXIMATIONS_OPTION]
        )
    scope = approximation_scope_raw
    if scope is None or not str(scope).strip():
        scope = config.get(APPROXIMATION_SCOPE_OPTION)
    if (
        scope is not None
    ):  # validated here as well: a wrong value fails before generation
        config[APPROXIMATION_SCOPE_OPTION] = parse_approximation_scope(scope)


def _drop_placeholder_overrides(config: dict[str, object]) -> None:
    """Remove the override skeleton config generation writes for complex measures.

    Each entry is a note for a person (``expr: "TODO: complex measure 'X' — DAX: ..."``), not
    SQL. Taken as an override it replaced the measure with that text, which is then rejected,
    and it took the measure out of the list the DAX translation (rules and LLM) works on: the
    measure was never translated at all. Without the placeholder it is translated like any
    other. A filled-in override (real SQL) is kept."""
    overrides = config.get("manual_overrides")
    if not isinstance(overrides, dict):
        return
    for table, entries in list(overrides.items()):
        if isinstance(entries, list):
            overrides[table] = [
                entry
                for entry in entries
                if not (
                    isinstance(entry, dict)
                    and str(entry.get("expr") or "").lstrip().upper().startswith("TODO")
                )
            ]


def capture_raw_sources(mquery_entries: list[dict]) -> dict[str, str]:
    """The ORIGINAL source expression per table, before any M→SQL recovery.

    Captured so the UI can show the FULL raw Power Query M (not just the derived
    Source SQL) and audit which transformation steps it carries. Keyed by PBI
    table_name; mapped to the emit table_key later.
    """
    raw_source_by_name: dict[str, str] = {}
    if isinstance(mquery_entries, list):
        for entry in mquery_entries:
            if isinstance(entry, dict) and entry.get("table_name"):
                raw_source_by_name[str(entry["table_name"])] = str(
                    entry.get("transpiled_sql") or ""
                )
    return raw_source_by_name


@dataclass(frozen=True)
class RawMRecovery:
    """Outcome of the raw Power Query M → SQL recovery."""

    entries: list[dict]
    raw_m_count: int
    raw_m_recovered: int


def recover_raw_m_sources(
    mquery_entries: list[dict],
    *,
    use_llm: bool,
    llm_model: str | None,
    run_async: RunAsync,
) -> RawMRecovery:
    """Rewrite raw-M table sources to Spark SQL the parser can read (opt-in).

    When a table's source is raw M (`let ... in ...`) with no embedded native SQL,
    MQueryParser cannot extract a FROM clause, so the table yields no view. With
    LLM fallback enabled, rewrite those entries' transpiled_sql to a SELECT. Fail-
    open: entries the LLM cannot translate are left as they were.

    The counts are returned so the post-emit safety net can tell "no raw-M
    tables" from "raw-M tables whose recovery produced nothing" (the shape of an
    LLM failure that otherwise reads as a silent 0 views).
    """
    raw_m_count = 0
    raw_m_recovered = 0
    entries = mquery_entries
    if use_llm and isinstance(entries, list) and entries:
        try:
            from src.services.tools.metric_view_utils.mquery_parser import (
                _is_pbi_only,
                looks_like_raw_mquery,
            )

            # Power BI-only tables have no source to recover; counting them made a
            # correct "nothing recovered" read as a failed LLM.
            raw_m_count = sum(
                1
                for e in entries
                if isinstance(e, dict)
                and looks_like_raw_mquery(as_str(e.get("transpiled_sql")))
                and not _is_pbi_only(as_str(e.get("transpiled_sql")))
            )
            if raw_m_count:
                from src.services.tools.metric_view_utils.mquery_llm_fallback import (
                    recover_sources_with_llm,
                )

                logger.info(
                    "[UCMV] %s raw M-Query table(s) detected; attempting M→SQL LLM recovery",
                    raw_m_count,
                )
                entries, raw_m_recovered = run_async(
                    recover_sources_with_llm(
                        entries,
                        model=(llm_model or "databricks-claude-sonnet-4-5"),
                    )
                )
                logger.info(
                    "[UCMV] M→SQL recovery: %s/%s table(s) recovered",
                    raw_m_recovered,
                    raw_m_count,
                )
        except Exception as m_err:
            logger.warning(
                "[UCMV] M→SQL LLM recovery skipped (non-fatal): %s",
                m_err,
                exc_info=True,
            )
    return RawMRecovery(
        entries=entries,
        raw_m_count=raw_m_count,
        raw_m_recovered=raw_m_recovered,
    )
