"""Metric View Validator Tool — validates generated UC Metric Views against DAX expressions.

Wraps MetricExpressionValidatorPipeline as a CrewAI tool. Accepts the UCMV
Generator output (YAML + measures JSON) and produces a per-measure validation
report with VALID/EQUIVALENT/REVIEW/INVALID status.
"""

import json
import logging
import os
import re
import tempfile
import time
from typing import TYPE_CHECKING, Any, Optional, Type

from pydantic import BaseModel, Field, PrivateAttr

from src.services.tools.base import BaseTool
from src.services.tools.metric_view_validation_utils.comparison_status import (
    comparison_summary_for,
)

if TYPE_CHECKING:
    from src.services.tools.metric_view_validation_utils.pipeline import (
        MetricExpressionValidatorPipeline,
    )

logger = logging.getLogger(__name__)


class MetricViewValidatorSchema(BaseModel):
    """Input schema for MetricViewValidatorTool."""

    ucmv_output: Optional[str] = Field(
        None,
        description="Raw UCMV Generator output JSON (contains yaml, sql, stats keys). Preferred input.",
    )
    yaml_content: Optional[str] = Field(
        None,
        description="JSON dict of table_key → YAML string (alternative to ucmv_output)",
    )
    measures_json: Optional[str] = Field(
        None,
        description="JSON string of measure_table_mapping (same input as UCMV Generator)",
    )


def _temp_file(kind: str, table_key: object, suffix: str, text: str) -> str:
    """A private temp file holding ``text``; its name carries the table key as plain
    characters only (a key with ``/`` or ``..`` is never a path)."""
    file_key = re.sub(r"\W", "_", str(table_key))[:40]
    with tempfile.NamedTemporaryFile(
        mode="w", suffix=suffix, delete=False, prefix=f"{kind}_{file_key}_"
    ) as handle:
        handle.write(text)
        return handle.name


def _remove_files(*paths: str) -> None:
    for path in paths:
        try:
            if path:
                os.unlink(path)
        except OSError:
            pass


def _compact_output(
    results: dict,
    yaml_tables: dict,
    untranslatable_items: list,
    totals: dict,
    ucmv_output: object,
) -> dict:
    """The agent-facing result of one validation: totals, per-view counts, the measures
    that need attention (capped) and the views' YAML. When crew 2b handed in a comparison
    with Power BI, each judged measure carries its outcome next to the static verdict (the
    verdicts themselves do not change)."""
    comparison = comparison_summary_for(results, ucmv_output)
    # ── Build a COMPACT agent-facing return ──────────────────────────────
    # The crew agent ingests this tool result into its LLM context. Returning
    # the full per-measure `details` for every table PLUS all the YAML docs
    # overflowed the model's context window on large models (28+ views →
    # "Context window exceeded", non-retryable). The full detail is already
    # captured in the execution trace / DB, so the agent only needs:
    #   - the summary totals,
    #   - per-table COUNTS (no per-measure detail),
    #   - the measures that actually need a human (REVIEW/INVALID), capped.
    # yaml is dropped from the return entirely (agent never needs it back).
    _ATTENTION_CAP = 50
    per_table_summary: dict = {}
    attention: list = []
    for table_key, r in results.items():
        if not isinstance(r, dict):
            per_table_summary[table_key] = r
            continue
        if "skipped" in r or "error" in r:
            per_table_summary[table_key] = r
            continue
        # SLIM per-measure list for the UI's expandable breakdown: measure
        # name + status (+ a short reason), NOT the heavy differences/
        # similarities/dax/sql comparison arrays. This restores the "every
        # measure and whether it's EQUIVALENT/VALID/…" dropdown at ~11 KB for
        # 28 tables (the full comparison text was the ~110 KB overflow and
        # stays in the trace only).
        slim_details = []
        for m in r.get("details", []):
            mer = m.get("measure_eval_result", {}) or {}
            status = mer.get("status")
            # A skipped measure carries a plain 'reason' string; an evaluated
            # one carries similarities/differences arrays. Keep one short line
            # either way (tiny in tokens).
            if mer.get("reason"):
                reason_line = str(mer["reason"])[:160]
            else:
                arr = mer.get("similarities") or mer.get("differences") or []
                reason_line = arr[0][:120] if arr else ""
            slim_details.append(
                {
                    "measure_name": m.get("measure_name"),
                    # keep the nested shape the viewer already reads
                    "measure_eval_result": {
                        "status": status,
                        "similarities": [reason_line] if reason_line else [],
                        **(
                            {"comparison": mer["comparison"]}
                            if "comparison" in mer
                            else {}
                        ),
                    },
                }
            )
            # Also surface the actionable ones in the top-level attention list.
            if status in ("REVIEW", "INVALID"):
                attention.append(
                    {
                        "table": table_key,
                        "measure_name": m.get("measure_name"),
                        "status": status,
                        "detail": mer,
                    }
                )
        per_table_summary[table_key] = {
            "evaluated": r.get("evaluated", 0),
            "valid": r.get("valid", 0),
            "equivalent": r.get("equivalent", 0),
            "review": r.get("review", 0),
            "invalid": r.get("invalid", 0),
            "total_measures": r.get("total_measures", r.get("evaluated", 0)),
            "details": slim_details,
        }

    attention_truncated = len(attention) > _ATTENTION_CAP
    output: dict = {
        "summary": {
            "tables_validated": len(results),
            "total_evaluated": totals["total_evaluated"],
            "total_valid": totals["total_valid"],
            "total_equivalent": totals["total_equivalent"],
            "total_review": totals["total_review"],
            "total_invalid": totals["total_invalid"],
        },
        "per_table_summary": per_table_summary,
        # Only measures needing human attention (REVIEW/INVALID), capped.
        "attention": attention[:_ATTENTION_CAP],
        "attention_truncated": attention_truncated,
        # The generated YAML IS included — it's small (~11 KB even for 28
        # views) and the UI needs it for the 1:1 metric-view downloads. It was
        # NOT the source of the context overflow; the per-measure `details`
        # (~110 KB) were, and those stay stripped (only `attention` +
        # `per_table_summary` counts represent them). Full per-measure detail
        # remains queryable in the execution trace.
        "yaml": yaml_tables,
        # Non-transpiled measures (passed through from the UCMV generator, not
        # evaluated here — they have no SQL). Lets the validation UI list WHICH
        # measures were not emitted + why, next to the per-table quality counts.
        "untranslatable_items": untranslatable_items,
        "full_detail_in_trace": True,
    }

    logger.info(
        f"[Validator] Done: {totals['total_valid']} VALID, {totals['total_equivalent']} EQUIVALENT, "
        f"{totals['total_review']} REVIEW, {totals['total_invalid']} INVALID out of {totals['total_evaluated']} "
        f"({len(attention)} need attention"
        f"{', capped at %d' % _ATTENTION_CAP if attention_truncated else ''})"
    )
    output["summary"].update(comparison)
    return output


# ── Reading the tool's inputs ────────────────────────────────────────────


def _yaml_from_ucmv(ucmv_raw: str | dict, yaml_raw: str | dict) -> str | dict:
    """The views' YAML in a raw UCMV Generator output (``yaml_raw`` when it holds none)."""
    ucmv_data = json.loads(ucmv_raw) if isinstance(ucmv_raw, str) else ucmv_raw
    if isinstance(ucmv_data, dict):
        if "yaml" in ucmv_data:
            yaml_raw = ucmv_data["yaml"]
        elif "proposed_config" not in ucmv_data:  # Config Proposer output, not UCMV
            yaml_raw = ucmv_data
    logger.info(
        f"[Validator] Extracted YAML from ucmv_output: {len(yaml_raw) if isinstance(yaml_raw, dict) else 'str'}"
    )
    return yaml_raw


def _parse_inputs(
    ucmv_raw: str | dict | None, yaml_raw: str | dict, measures_raw: str | list
) -> tuple[dict, list]:
    """The views' YAML (by table key) and the measures handed in. Raises
    ``json.JSONDecodeError`` on input that is not JSON."""
    # If ucmv_output is provided, extract yaml from it
    if ucmv_raw:
        yaml_raw = _yaml_from_ucmv(ucmv_raw, yaml_raw)
    yaml_tables: dict = json.loads(yaml_raw) if isinstance(yaml_raw, str) else yaml_raw
    measures: list = (
        json.loads(measures_raw) if isinstance(measures_raw, str) else measures_raw
    )
    return yaml_tables, measures


def _untranslatable_items(ucmv_raw: str | dict | None) -> list:
    """Non-transpiled measures carried through from the UCMV generator so the
    validation UI can list WHICH measures were not emitted and why (the
    per-table counts alone don't tell a reviewer that). Passed through
    untouched — the validator does not evaluate them (they have no SQL)."""
    if not ucmv_raw:
        return []
    try:
        ucmv_full = json.loads(ucmv_raw) if isinstance(ucmv_raw, str) else ucmv_raw
    except (json.JSONDecodeError, TypeError):
        return []
    if isinstance(ucmv_full, dict):
        items = ucmv_full.get("untranslatable_items")
        if isinstance(items, list):
            return items
    return []


def _flatten_by_table(by_table: dict) -> list:
    """The measures of every table of ``resolved_measures_by_table``, in one list."""
    flat: list = []
    for rows in by_table.values():
        flat.extend(rows)
    return flat


def _resolved_measures(ucmv_raw: str | dict, measures: list) -> list:
    """PREFERRED source: resolved_measures_by_table from the UCMV output. This
    is the translated measures paired with their ORIGINAL DAX, keyed by the
    FACT TABLE (same key as the YAML). It is the only source with the correct
    measure↔fact-table pairing the comparison needs — the raw measures list
    is keyed by PBI holder-table and won't line up with the YAML."""
    try:
        ucmv_full = json.loads(ucmv_raw) if isinstance(ucmv_raw, str) else ucmv_raw
        if isinstance(ucmv_full, dict) and ucmv_full.get("resolved_measures_by_table"):
            flat = _flatten_by_table(ucmv_full["resolved_measures_by_table"])
            if flat:
                measures = flat
                logger.info(
                    f"[Validator] Using {len(measures)} resolved measures "
                    f"(fact-table-keyed, with DAX) from UCMV output"
                )
    except (json.JSONDecodeError, TypeError):
        pass
    return measures


def _measures_with_dax(ucmv_raw: str | dict, measures: list) -> list:
    """The measures of the UCMV output's ``measures_with_dax`` key, if it has one."""
    try:
        ucmv_full = json.loads(ucmv_raw) if isinstance(ucmv_raw, str) else ucmv_raw
        if isinstance(ucmv_full, dict) and "measures_with_dax" in ucmv_full:
            measures = ucmv_full["measures_with_dax"]
            logger.info(
                f"[Validator] Extracted {len(measures)} measures from UCMV measures_with_dax"
            )
    except (json.JSONDecodeError, TypeError):
        pass
    return measures


def _measure_table_mapping(measures: list) -> dict[str, str]:
    """Build table→mapping lookup from measures.

    Nothing reads the lookup (each view is validated with ``{table_key: "source"}``),
    but building it reads every measure, so a measure that is not a mapping fails the
    run here, before any view is validated.
    """
    table_mapping = {}
    for m in measures:
        table = m.get("proposed_allocation", m.get("table_name", ""))
        if table and table != "__unassigned__":
            table_mapping[table] = "source"
    return table_mapping


# ── Validating the views ─────────────────────────────────────────────────

_TOTAL_KEYS = (
    "total_evaluated",
    "total_valid",
    "total_equivalent",
    "total_review",
    "total_invalid",
)

# (verdict, the per-view count it is tallied under)
_VERDICT_COUNTS = (
    ("VALID", "valid"),
    ("EQUIVALENT", "equivalent"),
    ("REVIEW", "review"),
    ("INVALID", "invalid"),
)


def _verdict_counts(evaluated: list) -> dict[str, int]:
    """How many evaluated measures got each verdict."""
    return {
        key: sum(
            1
            for m in evaluated
            if m.get("measure_eval_result", {}).get("status") == verdict
        )
        for verdict, key in _VERDICT_COUNTS
    }


def _skipped_detail(m: dict) -> dict:
    """A skipped measure, as the UI breakdown lists it: its name and why it was skipped."""
    kind = m.get("measure_eval")  # 'simple' | 'unmatched'
    reason = (
        "Trivial aggregation — nothing to compare (correct by construction)"
        if kind == "simple"
        else "No source DAX measure to compare against"
    )
    return {
        "measure_name": m.get("measure_name"),
        "measure_eval_result": {
            "status": "skipped",
            "reason": reason,
        },
    }


class _ViewValidator:
    """Runs the expression validator over each view of one run, and keeps the run's
    totals."""

    def __init__(
        self,
        pipeline_cls: "type[MetricExpressionValidatorPipeline]",
        measures: list,
    ) -> None:
        self.pipeline_cls = pipeline_cls
        self.measures = measures
        self.totals: dict[str, int] = dict.fromkeys(_TOTAL_KEYS, 0)

    def validate_all(self, yaml_tables: dict) -> dict[str, dict]:
        """Each view's result, by table key (a view with no YAML is left out)."""
        results: dict[str, dict] = {}

        # Every measure of the model, for the measures a DAX expression references (the
        # referenced measure may sit on another view's table than this view's mapping).
        definitions_path = _temp_file("defs", "all", ".json", json.dumps(self.measures))

        for table_key, yaml_str in yaml_tables.items():
            if not yaml_str or not yaml_str.strip():
                continue
            results[table_key] = self._validate(table_key, yaml_str, definitions_path)
        _remove_files(definitions_path)
        return results

    def _validate(self, table_key: str, yaml_str: str, definitions_path: str) -> dict:
        """One view's result: its verdict counts and details, a skip or an error."""
        yaml_path = mapping_path = ""
        try:
            # The validator expects file paths: the YAML, and this table's measures.
            yaml_path = _temp_file("mv", table_key, ".yml", yaml_str)
            table_measures = [
                m
                for m in self.measures
                if m.get("proposed_allocation") == table_key
                or m.get("table_name") == table_key
            ]
            mapping_path = _temp_file(
                "map", table_key, ".json", json.dumps(table_measures)
            )

            if not table_measures:
                return {"skipped": "No measures found for this table"}

            pipeline = self.pipeline_cls(
                table_mappings={table_key: "source"},
            )
            result = pipeline.run(
                metrics_view_yaml_path=yaml_path,
                table_mapping_json_path=mapping_path,
                measure_definitions_json_path=definitions_path,
            )
            return self._tally(result)

        except Exception as e:
            logger.warning(f"[Validator] {table_key}: {e}")
            return {"error": str(e)}
        finally:
            _remove_files(yaml_path, mapping_path)

    def _tally(self, result: dict) -> dict:
        """Add one view's verdicts to the run's totals, and return the view's result."""
        evaluated = result.get("evaluated", [])
        counts = _verdict_counts(evaluated)

        self.totals["total_evaluated"] += len(evaluated)
        for key, count in counts.items():
            self.totals[f"total_{key}"] += count

        # Surface the SKIPPED measures too (with a reason), so the UI
        # breakdown shows EVERY measure — not just the evaluated ones —
        # and the reviewer understands why the rest weren't compared.
        # These do NOT count toward evaluated/valid/etc. The validation
        # pipeline buckets a skipped measure as either 'simple' (a
        # trivial FUNC(table.col) aggregation — correct by construction,
        # nothing to compare) or 'unmatched' (no source DAX measure to
        # compare against).
        skipped_details = [_skipped_detail(m) for m in result.get("skipped", [])]

        return {
            "evaluated": len(evaluated),
            **counts,
            # total = evaluated + skipped, so the UI can show "N of M".
            "total_measures": len(evaluated) + len(skipped_details),
            # evaluated (with verdicts) FIRST, then skipped (with reasons).
            "details": evaluated + skipped_details,
        }


# ── Reading this run's UCMV Generator output from the database ───────────


async def _latest_generator_output(
    group_ids: list[str], job_id: Optional[str]
) -> Optional[str]:
    """The output of the latest UCMV Generator span (of run ``job_id``, if set)."""
    from src.services.tools.tool_session_provider import ToolSessionProvider

    async with ToolSessionProvider.session() as session:
        from src.services.trace.service import ExecutionTraceService

        return await ExecutionTraceService(session).latest_output_for_span_prefix(
            "UC Metric View Generator", group_ids=group_ids, job_id=job_id
        )


def _trace_content(raw: str) -> object:
    """The tool result a trace output holds (its ``content``, decoded when a string)."""
    data = json.loads(raw)
    content = data.get("content", "")
    return json.loads(content) if isinstance(content, str) else content


def _measures_in_output(inner: object) -> list:
    """The measures a UCMV Generator output records, or an empty list."""
    if not isinstance(inner, dict):
        return []
    # PREFERRED: resolved_measures_by_table (fact-table-keyed, with DAX)
    if inner.get("resolved_measures_by_table"):
        flat = _flatten_by_table(inner["resolved_measures_by_table"])
        if flat:
            return flat
    # Fallback: measures_with_dax (raw, holder-table-keyed)
    if "measures_with_dax" in inner and inner["measures_with_dax"]:
        with_dax: list = inner["measures_with_dax"]
        return with_dax
    return []


async def _query_measures(group_ids: list[str], job_id: Optional[str]) -> list:
    """The measures of this run's latest UCMV Generator span, or an empty list."""
    # The UCMV tool output contains the full result with yaml/sql/stats
    # The stats section has per-table measure info, but we need the raw
    # DAX measures. Try fetching from the UCMV tool's input (execution inputs).
    raw = await _latest_generator_output(group_ids, job_id)
    if not raw:
        return []
    return _measures_in_output(_trace_content(raw))


def _measures_with_retry(group_ids: list[str], job_id: Optional[str]) -> list:
    """Retry up to 5x to handle the race condition where the UCMV
    Generator's DB write hasn't committed yet when the validator starts."""
    from src.db.loop_operations import create_and_run_loop

    for attempt in range(5):
        try:
            result: list = create_and_run_loop(_query_measures(group_ids, job_id))
            if result:  # _query_measures returns a (possibly empty) list of measures
                return result
            if attempt < 4:
                logger.info(
                    f"[Validator] Measures not in DB yet (attempt {attempt+1}/5), retrying in 3s..."
                )
                time.sleep(3)
        except Exception as e:
            logger.debug(f"[Validator] DB query attempt {attempt+1} failed: {e}")
            if attempt < 4:
                time.sleep(2)
    return []


def _ucmv_in_trace_output(raw: str) -> Optional[dict]:
    """The UCMV output (YAML and all) a trace output holds, if it holds one."""
    try:
        inner = _trace_content(raw)
        if isinstance(inner, dict) and "yaml" in inner:
            logger.info("[Validator] Found UCMV output in execution_trace")
            return inner
    except (TypeError, ValueError, AttributeError) as exc:
        logger.debug("[Validator] trace output unreadable: %s", exc)
    return None


async def _query_latest_ucmv(group_ids: list[str], job_id: Optional[str]) -> dict:
    """The latest UCMV Generator output (of run ``job_id``, if set), or an empty dict."""
    from src.services.tools.tool_session_provider import ToolSessionProvider

    # Strategy 1: the latest UCMV Generator span (of run job_id, if set).
    raw = await _latest_generator_output(group_ids, job_id)
    inner = _ucmv_in_trace_output(raw) if raw else None
    if inner is not None:
        return inner

    # Strategy 2: the latest result (of run job_id) with a full UCMV payload
    # (written by the safety-net status update after the queue-drain fix).
    async with ToolSessionProvider.execution_history_service() as history:
        inner2 = await history.latest_result_with_keys(
            ["yaml", "sql", "stats"], group_ids=group_ids, job_id=job_id
        )
        if inner2 and isinstance(inner2, dict) and "yaml" in inner2:
            logger.info("[Validator] Found UCMV output in executionhistory.result")
            return inner2

        return {}


def _latest_ucmv_with_retry(
    group_ids: list[str], job_id: Optional[str], attempts: int
) -> dict:
    """``_query_latest_ucmv``, retried ``attempts`` times while the output is missing."""
    # Use create_and_run_loop — the only reliable pattern in subprocess context.
    # asyncio.run() fails in subprocesses because it inherits the parent's event
    # loop policy. create_and_run_loop creates a fully isolated fresh loop, the
    # same pattern used successfully by OTel trace writes in subprocess mode.
    from src.db.loop_operations import create_and_run_loop

    for attempt in range(attempts):
        last = attempt == attempts - 1
        try:
            result: Optional[dict] = create_and_run_loop(
                _query_latest_ucmv(group_ids, job_id)
            )
            if result and isinstance(result, dict) and "yaml" in result:
                logger.info(
                    f"[Validator] Found UCMV YAML in DB (attempt {attempt + 1})"
                )
                return result
            if not last:
                logger.info(
                    f"[Validator] UCMV not in DB yet (attempt {attempt+1}/{attempts}), retrying in 3s..."
                )
                time.sleep(3)
        except Exception as e:
            logger.warning(f"[Validator] DB query attempt {attempt+1} failed: {e}")
            if not last:
                time.sleep(2)
    return {}


class MetricViewValidatorTool(BaseTool):
    """Validate generated UC Metric Views against original DAX expressions."""

    name: str = "Metric View Validator"
    description: str = (
        "Validates generated UC Metric View YAML definitions against the original "
        "DAX expressions. Compares each translated measure's SQL expression with "
        "the source DAX to detect semantic mismatches, missing filters, or "
        "incorrect aggregations. Returns VALID/EQUIVALENT/REVIEW/INVALID per measure."
    )
    args_schema: Type[BaseModel] = MetricViewValidatorSchema
    _default_config: dict = PrivateAttr(default_factory=dict)

    model_config = {"arbitrary_types_allowed": True, "extra": "allow"}

    def __init__(self, **kwargs: Any) -> None:
        config_keys = ("ucmv_output", "yaml_content", "measures_json")
        # Always seed ucmv_output so flow_methods.py injection check
        # (`'ucmv_output' in tool._default_config`) matches this tool.
        default_config: dict = {"ucmv_output": None}
        for key in config_keys:
            val = kwargs.pop(key, None)
            if val is not None:
                default_config[key] = val
        super().__init__(**kwargs)
        self._default_config = default_config

    def _run(self, **kwargs: Any) -> str:
        """Execute the validation pipeline."""
        from src.services.tools.metric_view_validation_utils.pipeline import (
            MetricExpressionValidatorPipeline,
        )

        def _get(key: str) -> Any:
            val = kwargs.get(key)
            if val is not None:
                return val
            return self._default_config.get(key)

        # Try ucmv_output first (raw UCMV Generator output with yaml/sql/stats keys)
        ucmv_raw = _get("ucmv_output")
        yaml_raw = _get("yaml_content") or "{}"
        measures_raw = _get("measures_json") or "[]"

        # Edits the user saved on THIS run (Save, or approving its review gate)
        # win over the run's raw output. Another run's edits are never read.
        ucmv_raw = self._with_saved_edits(ucmv_raw)

        try:
            yaml_tables, measures = _parse_inputs(ucmv_raw, yaml_raw, measures_raw)
        except json.JSONDecodeError as e:
            return json.dumps({"error": f"Invalid JSON input: {e}"})

        # Fallback: no YAML handed in — read THIS run's UCMV Generator output.
        if not yaml_tables:
            yaml_tables, ucmv_raw = self._yaml_from_run(yaml_tables, ucmv_raw)

        if not yaml_tables:
            return json.dumps(
                {
                    "error": "No YAML content provided. Pass ucmv_output (raw UCMV Generator output) "
                    "or yaml_content (JSON dict of table_key → YAML string)."
                }
            )

        untranslatable_items = _untranslatable_items(ucmv_raw)
        measures = self._resolve_measures(measures, ucmv_raw)
        _measure_table_mapping(measures)

        validator = _ViewValidator(MetricExpressionValidatorPipeline, measures)
        results = validator.validate_all(yaml_tables)
        compact = _compact_output(
            results, yaml_tables, untranslatable_items, validator.totals, ucmv_raw
        )
        return json.dumps(compact, indent=2, default=str)

    def _with_saved_edits(self, ucmv_raw: str | dict | None) -> str | dict | None:
        """This run's saved UCMV edits, as the UCMV output to validate, when there are
        any; otherwise ``ucmv_raw``."""
        try:
            saved = self._fetch_saved_ucmv_edits_from_db()
            if saved and isinstance(saved, dict) and "yaml" in saved:
                logger.info(
                    "[Validator] Found this run's saved UCMV edits — using edited YAML instead of flow-passed output"
                )
                ucmv_raw = json.dumps(saved)
        except Exception as _e:
            logger.debug("[Validator] Could not check for saved edits: %s", _e)
        return ucmv_raw

    def _yaml_from_run(
        self, yaml_tables: dict, ucmv_raw: str | dict | None
    ) -> tuple[dict, str | dict | None]:
        """The views' YAML from this run's UCMV Generator output, and that output (to
        validate with) when it is the full one."""
        logger.info(
            "[Validator] No YAML in args — fetching this run's UCMV Generator output"
        )
        try:
            _db_result = self._fetch_run_ucmv_from_db()
            if isinstance(_db_result, dict) and "yaml" in _db_result:
                # Full UCMV output — extract yaml and keep the rest for validation
                yaml_tables = _db_result["yaml"]
                # Store full output for built-in validation
                ucmv_raw = json.dumps(_db_result)
                logger.info(
                    f"[Validator] Fetched full UCMV output from DB: {len(yaml_tables)} tables"
                )
            elif isinstance(_db_result, dict):
                yaml_tables = _db_result
        except Exception as db_err:
            logger.warning(f"[Validator] DB fallback failed: {db_err}")
        return yaml_tables, ucmv_raw

    def _resolve_measures(self, measures: list, ucmv_raw: str | dict | None) -> list:
        """The measures to compare against: those handed in, else those the UCMV output
        records, else those this run's UCMV Generator recorded in its trace."""
        if not measures and ucmv_raw:
            measures = _resolved_measures(ucmv_raw, measures)

        # If no measures, try extracting from the UCMV output (measures_with_dax key)
        if not measures and ucmv_raw:
            measures = _measures_with_dax(ucmv_raw, measures)

        # Last: the measures THIS run's UCMV Generator recorded in its trace.
        if not measures:
            logger.info("[Validator] No measures — fetching this run's UCMV output")
            try:
                measures = self._fetch_measures_from_db()
                logger.info(f"[Validator] Fetched {len(measures)} measures from DB")
            except Exception as db_err:
                logger.warning(f"[Validator] Measures DB fallback failed: {db_err}")
        return measures

    def _run_scope(self) -> tuple[Optional[str], list[str]]:
        """This run's job id (trace context) and group (GroupContext).

        Every DB lookup below reads only this run's own rows: another run's
        generator output or edits, in this workspace or another, are never used.
        """
        from src.services.tools.tool_session_provider import ToolSessionProvider

        job_id = (getattr(self, "trace_context", None) or {}).get("job_id")
        return job_id, ToolSessionProvider.run_group_ids()

    def _fetch_measures_from_db(self) -> list:
        """Measures recorded by THIS run's UCMV Generator, or an empty list."""
        job_id, group_ids = self._run_scope()
        if not job_id or not group_ids:
            return []

        from src.services.tools.async_bridge import run_sync_with_context

        try:
            return run_sync_with_context(
                lambda: _measures_with_retry(group_ids, job_id), timeout=60
            )
        except Exception:
            return []

    def _fetch_saved_ucmv_edits_from_db(self) -> dict:
        """The UCMV edits a user saved on THIS run, or an empty dict.

        Read from the run's own row (``checkpoint_data.ucmv_yaml_edits``, written
        by the result Save and by approving the run's review gate), found by the
        run's job id and only if that run is in the run's own group. A run with
        no job id or no group context reads nothing.
        """
        from src.services.tools.tool_session_provider import ToolSessionProvider

        job_id, group_ids = self._run_scope()
        if not job_id or not group_ids:
            return {}

        async def _query() -> dict:
            async with ToolSessionProvider.execution_history_service() as history:
                edits = await history.saved_ucmv_edits(job_id, group_ids=group_ids)
            return edits if isinstance(edits, dict) and "yaml" in edits else {}

        from src.db.loop_operations import create_and_run_loop
        from src.services.tools.async_bridge import run_sync_with_context

        try:
            saved: dict = run_sync_with_context(
                lambda: create_and_run_loop(_query()), timeout=15
            )
            return saved
        except Exception:
            return {}

    def _fetch_run_ucmv_from_db(self) -> dict:
        """THIS run's UCMV Generator output, for a flow whose injection missed it.

        The validator never falls back to another run's output: no job id, nothing.
        """
        job_id, _ = self._run_scope()
        return self._fetch_latest_ucmv_from_db(job_id) if job_id else {}

    @staticmethod
    def _fetch_latest_ucmv_from_db(
        job_id: Optional[str] = None, attempts: int = 5
    ) -> dict:
        """The latest UCMV Generator output in this workspace (YAML and all).

        With ``job_id``, from that run only (the validator's own lookup). The
        Genie config generator and visual mapper call it without one, to run
        standalone after an earlier UCMV run in the same workspace.

        ``attempts`` bounds the retries (3s apart) that wait for a generator's
        write to commit. The Genie config generator and visual mapper pass 1
        for their own-run lookup: a flow's crews share its job id, so a run's
        own output is there on the first read or not at all.
        """
        from src.services.tools.tool_session_provider import ToolSessionProvider

        group_ids = ToolSessionProvider.run_group_ids()
        if not group_ids:
            return {}
        return _latest_ucmv_with_retry(group_ids, job_id, attempts)
