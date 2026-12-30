"""Judge lifecycle: listing, creating, assigning and deleting the judges a
run is graded by, plus the eval feedback loop.

Judges are stored in the MLflow Prompt Registry (see ``judge_registry``) and
invoked on demand through LLMManager — never registered as MLflow scorers.

Mixed into ``PromptOptimizationService`` rather than composed, so this is pure
movement: every method still reads ``self`` exactly as it did in the single
3,031-line file, and the public surface is unchanged.
"""

import asyncio
import logging
from typing import Any, Dict, List, Optional, Tuple

from src.core.text_clip import clip
from src.services.prompt_optimization.config import DEFAULT_TARGET_MODEL
from src.services.prompt_optimization.gepa.mlflow_session import (
    mlflow_session,
    resolve_mlflow_backend,
)
from src.services.prompt_optimization.host import PromptOptimizationHost
from src.services.prompt_optimization.judge_registry import (
    JudgeRegistry,
    uc_schema_of,
)
from src.services.prompt_optimization.labels.review import trace_filter
from src.utils.user_context import GroupContext

logger = logging.getLogger(__name__)

#: How much of each answer the grading list shows. Smaller than what the judge
#: reads: one page of the list holds up to 200 of them.
REVIEWED_CHARS = 20_000


def _judge_link(backend: Any, registry_uri: str) -> Any:
    """``prompt name -> URL`` into the MLflow UI where the judge lives: the
    OSS Prompts page locally; on Databricks the crew-traces experiment's
    Prompts tab (the documented way to reach UC prompts)."""
    if getattr(backend, "kind", "") != "databricks":
        from src.services.mlflow import local

        return lambda prompt_name: local.prompt_url(registry_uri, prompt_name)
    workspace_url = str(
        getattr(getattr(backend, "auth", None), "workspace_url", "") or ""
    )
    experiment_id = ""
    try:
        import mlflow

        experiment = mlflow.get_experiment_by_name(getattr(backend, "experiment", ""))
        experiment_id = str(getattr(experiment, "experiment_id", "") or "")
    except Exception as exc:  # noqa: BLE001 — a link is a convenience
        logger.debug("[judges] no experiment id for the prompt link: %s", exc)
    if not (workspace_url and experiment_id):
        return lambda prompt_name: None
    tab = f"{workspace_url.rstrip('/')}/ml/experiments/{experiment_id}/prompts"
    return lambda prompt_name: tab


class JudgeOperationsMixin(PromptOptimizationHost):
    async def list_crew_evals(
        self, crew_id: str, group_context: Optional[GroupContext] = None
    ) -> List[Dict[str, Any]]:
        """List this crew's optimization-evaluation traces (for in-app grading)."""
        backend = await resolve_mlflow_backend(self.session, group_context)
        if not backend:
            return []

        def _list() -> List[Dict[str, Any]]:
            import mlflow

            with mlflow_session(backend):
                # Generous window: eval traces accumulate across runs, and a
                # too-small page silently hides previously GRADED answers
                # (observed live — graded traces fell out of a 25-trace page).
                traces = mlflow.search_traces(
                    filter_string=trace_filter(
                        crew_id, getattr(group_context, "primary_group_id", None)
                    ),
                    max_results=200,
                    return_type="list",
                )
                out: List[Dict[str, Any]] = []
                for trace in traces:
                    deliverable = ""
                    try:
                        for span in trace.search_spans(name="crew_optimization_eval"):
                            outputs = span.outputs or {}
                            deliverable = str(outputs.get("deliverable", ""))
                            break
                    except Exception as exc:
                        logger.debug("Could not read deliverable span: %s", exc)
                    assessments: List[Any] = []
                    try:
                        assessments = trace.search_assessments() or []
                    except Exception as exc:
                        logger.debug("Could not read trace assessments: %s", exc)
                    info = trace.info
                    out.append(
                        {
                            "trace_id": getattr(info, "trace_id", None)
                            or getattr(info, "request_id", ""),
                            "timestamp_ms": getattr(info, "timestamp_ms", None)
                            or getattr(info, "request_time", None),
                            "deliverable": clip(deliverable, REVIEWED_CHARS),
                            "assessment_count": len(assessments),
                        }
                    )
                return out

        return await asyncio.to_thread(_list)

    async def add_eval_feedback(
        self,
        trace_id: str,
        value: Optional[float] = None,
        comment: Optional[str] = None,
        expectation: Optional[str] = None,
        group_context: Optional[GroupContext] = None,
        judge: Optional[str] = None,
    ) -> bool:
        """Attach human assessments to an eval trace — a grade (Feedback:
        judgment of what WAS produced) and/or an expectation (ground truth of
        what SHOULD have been produced). Both are harvested into the judge's
        rubric on the next optimization run.

        ``judge`` (a crew-scoped registry name) additionally records the grade
        under THAT judge's name, sourced HUMAN. That pair is what MemAlign
        matches when aligning the judge (see alignment.py): a grade logged only
        as ``human_grade`` is harvested by GEPA but invisible to alignment."""
        if value is None and not (expectation or "").strip():
            raise ValueError("Provide a grade, an expectation, or both")
        backend = await resolve_mlflow_backend(self.session, group_context)
        if not backend:
            raise ValueError(
                "In-app eval feedback requires MLflow: a Databricks workspace "
                "(deployed) or a local MLflow server (dev)."
            )

        def _log() -> bool:
            import mlflow
            from mlflow.entities import AssessmentSource, AssessmentSourceType

            # Explicitly HUMAN: mlflow's default source is not, and MemAlign
            # only learns from human-sourced assessments.
            source = AssessmentSource(
                source_type=AssessmentSourceType.HUMAN,
                source_id=(getattr(group_context, "group_email", None) or "kasal"),
            )
            with mlflow_session(backend):
                if value is not None:
                    grade = max(0.0, min(10.0, float(value)))
                    rationale = (comment or "").strip() or None
                    for feedback_name in filter(None, ["human_grade", judge]):
                        mlflow.log_feedback(
                            trace_id=trace_id,
                            name=feedback_name,
                            value=grade,
                            rationale=rationale,
                            source=source,
                        )
                if (expectation or "").strip():
                    mlflow.log_expectation(
                        trace_id=trace_id,
                        name="human_expectation",
                        value=(expectation or "").strip(),
                    )
                return True

        return await asyncio.to_thread(_log)

    @staticmethod
    def _crew_judge_prefix(crew_id: str) -> str:
        """Registry-name prefix that scopes a judge to one crew (assignment is
        encoded in the name — no schema change, survives restarts)."""
        return f"crew_{str(crew_id).replace('-', '')[:12]}__"

    async def _judge_registry_target(
        self, group_context: Optional[GroupContext]
    ) -> Tuple[str, Optional[str]]:
        """Where this group's judge prompts live: ``(registry_uri, uc_schema)``.
        Resolved exactly like GEPA's crew prompts — Unity Catalog needs the
        three-level prefix, a local server does not."""
        registry_uri, sample_name = await self._resolve_registry("judge", group_context)
        return registry_uri, uc_schema_of(registry_uri, sample_name)

    async def judge_registry_info(
        self, group_context: Optional[GroupContext] = None
    ) -> Dict[str, Any]:
        """Where this group's judges live, for the dialog to say so — and, when
        nothing resolves, WHY (an empty judge list and an unreachable registry
        must not look the same)."""
        backend = await resolve_mlflow_backend(self.session, group_context)
        if not backend:
            return {
                "kind": None,
                "location": None,
                "url": None,
                "message": (
                    "No MLflow backend for this workspace: configure a Databricks "
                    "workspace (Prompt Registry preview + schema grants), or launch "
                    "Kasal against a local MLflow server."
                ),
            }
        try:
            registry_uri, uc_schema = await self._judge_registry_target(group_context)
        except ValueError as exc:
            return {
                "kind": backend.kind,
                "location": None,
                "url": None,
                "message": str(exc),
            }
        location = f"Unity Catalog {uc_schema}" if uc_schema else registry_uri
        if backend.kind == "databricks":
            url = await asyncio.to_thread(
                lambda: _judge_link(backend, registry_uri)("")  # the Prompts tab
            )
        else:
            url = f"{registry_uri.rstrip('/')}/#/prompts"
        return {"kind": backend.kind, "location": location, "url": url, "message": None}

    async def list_judges(
        self, group_context: Optional[GroupContext] = None
    ) -> List[Dict[str, Any]]:
        """List the judges in the prompt registry.

        Names starting with a crew prefix ('crew_<id>__') are ASSIGNED to that
        crew; others are shared library judges. `name` is the display name,
        `full_name` the identity.
        """
        backend = await resolve_mlflow_backend(self.session, group_context)
        if not backend:
            logger.warning("[judges] no MLflow backend for this group; nothing to list")
            return []
        registry_uri, uc_schema = await self._judge_registry_target(group_context)

        def _list() -> List[Dict[str, Any]]:
            with mlflow_session(backend):
                registry = JudgeRegistry(registry_uri, uc_schema)
                link = _judge_link(backend, registry_uri)
                rows = []
                for spec in registry.list():
                    row = spec.as_dict()
                    row["url"] = link(registry.prompt_name(spec.full_name))
                    rows.append(row)
                logger.info(
                    "[judges] %d judge(s) in %s registry %s%s",
                    len(rows),
                    backend.kind,
                    registry_uri,
                    f" ({uc_schema})" if uc_schema else "",
                )
                return rows

        return await asyncio.to_thread(_list)

    async def create_judge(
        self,
        name: str,
        instructions: str,
        model: Optional[str] = None,
        crew_id: Optional[str] = None,
        group_context: Optional[GroupContext] = None,
    ) -> Dict[str, Any]:
        """Create an LLM judge from Kasal (no MLflow UI needed).

        `instructions` is plain-language criteria; it must reference the answer
        via the {{ outputs }} template variable (added automatically when
        missing). `model` is a Kasal model key — the judge is invoked through
        LLMManager, so the key is stored as-is.
        """
        backend = await resolve_mlflow_backend(self.session, group_context)
        if not backend:
            raise ValueError(
                "Judge creation requires MLflow: a Databricks workspace "
                "(deployed) or a local MLflow server "
                "(Configuration → MLflow, for development)."
            )
        safe_name = "".join(c if c.isalnum() or c == "_" else "_" for c in name.strip())
        if not safe_name:
            raise ValueError("Judge name is required")
        text = instructions.strip()
        if not text:
            raise ValueError("Judge instructions are required")
        if "{{ outputs }}" not in text and "{{outputs}}" not in text:
            text += "\n\nThe answer to evaluate:\n{{ outputs }}"
        model_key = model or DEFAULT_TARGET_MODEL
        scoped_name = (
            f"{self._crew_judge_prefix(crew_id)}{safe_name}" if crew_id else None
        )
        registry_uri, uc_schema = await self._judge_registry_target(group_context)

        def _create() -> Dict[str, Any]:
            with mlflow_session(backend):
                registry = JudgeRegistry(registry_uri, uc_schema)
                # ALWAYS save the shared library original; when created from a
                # crew's dialog, ALSO save the crew-scoped copy (auto-assign).
                # Saving only the scoped copy made the judge invisible in every
                # other crew's Assign menu — there was no library original to
                # assign (observed live).
                for reg_name in filter(None, [safe_name, scoped_name]):
                    registry.save(
                        reg_name,
                        text,
                        model_key,
                        commit_message="created in Kasal's Optimize dialog",
                    )
                return {
                    "name": safe_name,
                    "full_name": scoped_name or safe_name,
                    "model": model_key,
                }

        return await asyncio.to_thread(_create)

    async def assign_judge(
        self, name: str, crew_id: str, group_context: Optional[GroupContext] = None
    ) -> Dict[str, Any]:
        """Assign a shared library judge to a crew by saving a crew-scoped copy
        (same instructions/model) under the crew's name prefix."""
        backend = await resolve_mlflow_backend(self.session, group_context)
        if not backend:
            raise ValueError("Judge assignment requires MLflow (Databricks or local).")
        registry_uri, uc_schema = await self._judge_registry_target(group_context)

        def _assign() -> Dict[str, Any]:
            with mlflow_session(backend):
                registry = JudgeRegistry(registry_uri, uc_schema)
                source = registry.load(name)
                if source is None:
                    raise ValueError(f"Judge '{name}' is not in the library.")
                scoped_name = f"{self._crew_judge_prefix(crew_id)}{name}"
                registry.save(
                    scoped_name,
                    source.instructions,
                    source.model,
                    commit_message=f"assigned from library judge '{name}'",
                )
                return {"name": name, "full_name": scoped_name, "crew_id": crew_id}

        return await asyncio.to_thread(_assign)

    async def update_judge(
        self,
        name: str,
        instructions: Optional[str] = None,
        model: Optional[str] = None,
        group_context: Optional[GroupContext] = None,
    ) -> Dict[str, Any]:
        """Update a judge's instructions and/or model.

        `name` is the FULL identity (library judge, or a crew-scoped
        'crew_<id>__name' copy — editing an assigned copy changes what that
        crew's runs use). Saving under the same name creates a new prompt
        version, and reads return the latest. Omitted fields keep their current
        values. Editing a library judge does NOT touch copies already assigned
        to crews — those are snapshots taken at assign time.
        """
        backend = await resolve_mlflow_backend(self.session, group_context)
        if not backend:
            raise ValueError("Judge update requires MLflow (Databricks or local).")
        new_text = (instructions or "").strip()
        if not new_text and not model:
            raise ValueError("Nothing to update: provide instructions and/or a model")
        registry_uri, uc_schema = await self._judge_registry_target(group_context)

        def _update() -> Dict[str, Any]:
            with mlflow_session(backend):
                registry = JudgeRegistry(registry_uri, uc_schema)
                current = registry.load(name)
                if current is None:
                    raise ValueError(f"Judge '{name}' not found.")
                text = new_text or current.instructions.strip()
                if not text:
                    raise ValueError("Judge instructions are required")
                if "{{ outputs }}" not in text and "{{outputs}}" not in text:
                    text += "\n\nThe answer to evaluate:\n{{ outputs }}"
                final_model = model or current.model
                registry.save(
                    name,
                    text,
                    final_model,
                    commit_message="edited in Kasal's Optimize dialog",
                    # Model changes keep learned examples. Criteria edits need
                    # fresh alignment so old feedback does not judge a new rubric.
                    memory=(
                        current.memory
                        if text.strip() == current.instructions.strip()
                        else None
                    ),
                )
                return {"name": name, "model": final_model}

        return await asyncio.to_thread(_update)

    async def delete_judge(
        self, name: str, group_context: Optional[GroupContext] = None
    ) -> bool:
        """Delete a judge (all versions) by its full identity."""
        backend = await resolve_mlflow_backend(self.session, group_context)
        if not backend:
            raise ValueError("Judge deletion requires MLflow (Databricks or local).")
        registry_uri, uc_schema = await self._judge_registry_target(group_context)

        def _delete() -> bool:
            with mlflow_session(backend):
                return JudgeRegistry(registry_uri, uc_schema).delete(name)

        return await asyncio.to_thread(_delete)
