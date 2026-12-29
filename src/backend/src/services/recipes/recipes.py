"""Mine completed crew executions into reusable workflow recipes.

Phase 1 of workflow reuse: a WRITE-ONLY path that turns finished runs into
recipes. Nothing reads them yet and no user-facing behaviour changes, so this
can run for a while and build a corpus before anything depends on it.

Why a periodic sweeper and not a hook on the status write:
``ExecutionStatusService.update_status`` is tempting, but the crew path writes
its terminal status from INSIDE the spawned subprocess
(``paths/crew/execution_runner.py``). A hook there would run in the child
interpreter — the same trap that made a decided HITL gate leave its badge stuck,
because the subprocess's announcements never reached the parent. A parent-side
sweep sidesteps it entirely: idempotent, cannot fail a run, decoupled from the
status write, and it back-fills history on first pass.
"""

import logging
from typing import Any, Dict, List, Optional, Tuple

from sqlalchemy.ext.asyncio import AsyncSession

from src.models.execution_history import ExecutionHistory
from src.repositories.workflow_recipe_repository import WorkflowRecipeRepository
from src.repositories.workflow_recipe_trial_repository import (
    WorkflowRecipeTrialRepository,
)
from src.services.recipes.distil import (
    _SHAPE_SIGNALS,
    build_intent_text,
    intent_hash,
    trace_shape,
)
from src.services.recipes.exemplars import ExemplarDecision as ExemplarDecision
from src.services.recipes.exemplars import decide_exemplars
from src.services.recipes.recipe_settings import (
    configured_min_similarity,
    exemplars_enabled,
    mine_batch,
)
from src.services.recipes.trials import RecipeMeasurementMixin

logger = logging.getLogger(__name__)

# Only crews carry a reusable graph. A light-agent ("agent") run is a single
# agent with one task — there is no structure to reuse — and flows are authored
# by hand rather than derived by an LLM, so neither has a derivation cost to
# remove.
_MINEABLE_EXECUTION_TYPES = {"crew"}

# Mining reads only runs that reached this state. It is NOT a quality claim:
# COMPLETED means the crew finished, not that its output was right.
_MINEABLE_STATUS = "COMPLETED"


class WorkflowRecipeService(RecipeMeasurementMixin):
    """Distils finished crew runs into recipes.

    Retrieval, curation and the trial write live here; the exemplar decision is
    in ``exemplars``, and trial linking plus the effectiveness report are mixed in
    from ``trials``.
    """

    def __init__(self, session: AsyncSession):
        self.session = session
        self.repository = WorkflowRecipeRepository(session)
        self.trial_repository = WorkflowRecipeTrialRepository(session)
        # Cross-domain reads go through the OWNING SERVICE, not its repository:
        # runs and traces are execution's/trace's data, and their services are where
        # scoping and shaping live (see tests/unit/architecture/).
        from src.services.execution.run_records import RunRecordService
        from src.services.trace.service import ExecutionTraceService

        self.execution_service = RunRecordService(session)
        self.trace_service = ExecutionTraceService(session)

    # ------------------------------------------------------------------ mining

    async def _candidate_executions(self) -> List[ExecutionHistory]:
        """Completed crew runs, newest first.

        Already-mined runs are filtered per-candidate against the matching
        recipe's ``mined_job_ids`` rather than here — a bulk pre-filter on
        ``source_job_id`` would miss every run that dedup folded in and rewrote
        away, which is exactly how the sweep failed to converge.
        """
        return await self.execution_service.get_recent_runs(
            limit=mine_batch(), status=_MINEABLE_STATUS
        )

    async def _trace_shape(self, job_id: str) -> Dict[str, Any]:
        """Descriptive stats for a run, read from what it ACTUALLY did.

        Tools are taken from trace spans rather than the configured tool list: a
        tool that was bound but never called is not part of what made this crew
        work, and shipping it in a recipe would propagate dead configuration.

        Three fields are read from places that are NOT obvious, each because the
        obvious place is empty:

        - ``tool_name`` is in ``trace_metadata``. ``output`` carries only
          ``{duration_ms, extra_data}``, so reading it from there returned None
          for every span and every recipe recorded ``tool_names=[]`` and
          ``tool_call_count=0`` — including runs with 59 real tool calls.
        - a tool FAILURE is text inside ``output.content`` (``"Tool error: …"``),
          not an event type. No span type contains the word "error", so counting
          ``"error" in event_type`` counted nothing.
        - a guardrail REJECTION is only visible in ``span_name``
          (``kasal.guardrail.failed``); its ``event_type`` is ``llm_guardrail``,
          exactly as a pass is.

        ``distinct_tool_call_count`` is new and cheap: a crew that calls the same
        tool with the same arguments over and over is looping, not working, and
        the ratio against ``tool_call_count`` is the clearest available signal of
        that. One observed run made 59 calls of which ~12 were distinct.
        """
        rows = await self.trace_service.get_event_shape_by_job_id(job_id)
        return dict(trace_shape(rows))

    @staticmethod
    def _mcp_servers(agents_yaml: Dict, tasks_yaml: Dict) -> List[str]:
        """MCP servers selected anywhere in the crew, deduplicated."""
        servers: set = set()
        for holder in list((agents_yaml or {}).values()) + list(
            (tasks_yaml or {}).values()
        ):
            if not isinstance(holder, dict):
                continue
            configs = holder.get("tool_configs")
            if not isinstance(configs, dict):
                continue
            mcp = configs.get("MCP_SERVERS")
            names = mcp.get("servers") if isinstance(mcp, dict) else mcp
            if isinstance(names, list):
                servers.update(str(n) for n in names if n)
        return sorted(servers)

    @staticmethod
    def _distil(execution: ExecutionHistory) -> Optional[Tuple[Dict[str, Any], str]]:
        """Turn one execution row into recipe fields, or None if not mineable.

        Static and side-effect free: everything it needs is on the row, which
        keeps the mineability rules directly testable.
        """
        inputs = execution.inputs if isinstance(execution.inputs, dict) else {}

        if inputs.get("execution_type") not in _MINEABLE_EXECUTION_TYPES:
            return None
        # PROVENANCE GUARD: a run that was itself started from a recipe must not
        # be mined back in, or the corpus starts learning from its own output.
        if inputs.get("source_recipe_id") is not None:
            return None

        agents_yaml = inputs.get("agents_yaml")
        tasks_yaml = inputs.get("tasks_yaml")
        if not isinstance(agents_yaml, dict) or not isinstance(tasks_yaml, dict):
            return None
        if not agents_yaml or not tasks_yaml:
            return None

        text = build_intent_text(execution.run_name, tasks_yaml)
        if not text:
            return None

        return (
            {
                "group_id": execution.group_id,
                "group_email": getattr(execution, "group_email", None),
                "intent_text": text,
                "intent_hash": intent_hash(text),
                "agents_yaml": agents_yaml,
                "tasks_yaml": tasks_yaml,
                "mcp_servers": WorkflowRecipeService._mcp_servers(
                    agents_yaml, tasks_yaml
                ),
                "source_job_id": execution.job_id,
            },
            text,
        )

    # -------------------------------------------------------------- embedding

    @staticmethod
    async def embed(text: str, group_id: Optional[str] = None) -> Optional[List[float]]:
        """Embed one string with the SAME resolver knowledge ingest/search use.

        Write and read must embed with the same model or the vectors never
        match, so both sides go through ``resolve_knowledge_embedder_config``
        (Databricks in production, local Ollama in dev).

        Returns None rather than raising when no embedder is reachable: a recipe
        without a vector is simply not retrievable yet, which must never be
        allowed to fail a mining sweep or a crew generation.
        """
        try:
            from src.services.knowledge.embedder import (
                resolve_knowledge_embedder_config,
            )
            from src.services.llm.manager import LLMManager

            config = await resolve_knowledge_embedder_config(group_id=group_id)
            return await LLMManager.get_embedding(text, embedder_config=config)
        except Exception as embed_err:  # noqa: BLE001
            logger.warning(f"[WorkflowRecipes] Embedding unavailable: {embed_err}")
            return None

    async def backfill_embeddings(self, limit: int = 100) -> int:
        """Embed recipes that have no vector yet.

        Separate from mining so an embedder outage degrades to "not retrievable
        yet" instead of losing the recipe: the structure is captured on the
        sweep, and the vector is filled in whenever the embedder returns.
        """
        embedded = 0
        for recipe in await self.repository.list_missing_embeddings(limit=limit):
            vector = await self.embed(recipe.intent_text, recipe.group_id)
            if vector is None:
                break  # embedder is down; try again next sweep
            recipe.embedding = vector
            embedded += 1
        if embedded:
            await self.session.commit()
        return embedded

    # ---------------------------------------------------------------- retrieval

    async def find_similar_for_prompt(
        self,
        prompt: str,
        group_ids: List[str],
        limit: int = 3,
    ) -> List[Tuple[Any, float]]:
        """Recipes most similar to a user's generation prompt, best first.

        NOTE the asymmetry this matches across: a recipe's ``intent_text`` is
        built from the GENERATED run name and task descriptions, while the query
        is the user's own phrasing. They describe the same job in different
        registers, so scores run lower than a like-for-like comparison would —
        the threshold is calibrated for that, not for prose-vs-prose.
        """
        if not prompt or not group_ids:
            return []
        vector = await self.embed(prompt, group_ids[0] if group_ids else None)
        if vector is None:
            return []
        return await self.repository.find_similar(vector, group_ids, limit=limit)

    async def suggest_for_prompt(
        self,
        prompt: str,
        group_ids: List[str],
        limit: int = 3,
        min_similarity: Optional[float] = None,
    ) -> List[Dict[str, Any]]:
        """Reuse candidates for a prompt, already thresholded.

        Returns [] when nothing clears the bar — deliberately, rather than
        "closest anyway". A ranked list always has a best row, so a caller that
        forgets to check the score would happily propose an unrelated crew.
        """
        threshold = (
            configured_min_similarity() if min_similarity is None else min_similarity
        )
        hits = await self.find_similar_for_prompt(prompt, group_ids, limit=limit)
        relevant = [(r, s) for r, s in hits if s >= threshold]

        # Relevance first, then human judgement. Everything left has already
        # cleared the similarity floor, so all of it is genuinely on-topic; among
        # equals, an explicit "this is the good one" outranks a few hundredths of
        # cosine distance. Stable sort, so similarity order survives within each
        # group. Ordering only — a 'bad'/'hidden' recipe never reaches this point,
        # the retrieval query already dropped it.
        relevant.sort(key=lambda pair: getattr(pair[0], "curation", None) != "good")
        from src.services.decisions.policies import rank

        relevant = await rank(
            "recipe_reuse",
            prompt,
            relevant,
            [r.intent_text for r, _ in relevant],
            group_id=group_ids[0] if len(group_ids) == 1 else None,
        )

        return [
            self.to_summary(recipe, similarity=round(score, 4))
            for recipe, score in relevant
        ]

    # --------------------------------------------------------------- exemplars

    async def prepare_exemplars(
        self,
        prompt: str,
        group_ids: List[str],
        limit: int = 2,
    ) -> ExemplarDecision:
        """Decide what the library contributes to one generation, and record why.

        Exemplars are sourced ONLY from recipes a human marked 'good'. That
        restriction is the entire safety story: mining can say a crew FINISHED but
        never that it was correct, so learning from merely-completed runs would
        teach the generator whatever shape happened to survive — and, because
        generated crews get mined in turn, reinforce it each round until the
        library agrees only with itself. A blessed recipe is the one claim in the
        system backed by a person looking at the result.

        Consequence worth stating plainly: with nothing curated the text is "" and
        generation is byte-for-byte unchanged. The feature switches itself on as
        the workspace curates, rather than shipping enabled and hoping.

        Returns the decision rather than just the text so the caller can record a
        trial — including the CONTROL case, where blessed matches existed and were
        withheld on purpose. A control that is not recorded is indistinguishable
        from a generation that never had a match, which would collapse the two
        populations the report needs to keep apart.
        """
        decision = ExemplarDecision(prompt=prompt or "")
        if not exemplars_enabled() or not prompt or not group_ids:
            return decision
        try:
            hits = await self.find_similar_for_prompt(prompt, group_ids, limit=8)
        except Exception as retrieval_err:  # noqa: BLE001
            # Generation must never fail because reuse lookup did.
            logger.warning(
                f"[WorkflowRecipes] Exemplar lookup skipped: {retrieval_err}"
            )
            return decision

        return decide_exemplars(decision, hits, limit)

    # ---------------------------------------------------------------- curation

    async def curate(
        self,
        recipe_id: int,
        curation: Optional[str],
        group_ids: List[str],
        curated_by: Optional[str] = None,
    ) -> Optional[Any]:
        """Record a human judgement on a recipe, or clear it with ``None``.

        This is the ONLY trustworthy quality signal the system has. Everything
        mined is merely "a crew that finished" — which says nothing about whether
        the right rows landed in postgres — so 'good' here is what a later phase
        is allowed to learn from, and 'bad'/'hidden' immediately take a recipe
        out of circulation.

        Returns None when the recipe does not exist in these workspaces, so the
        caller can 404 rather than silently no-op.
        """
        from datetime import datetime

        from src.repositories.workflow_recipe_repository import VALID_CURATIONS

        if curation is not None and curation not in VALID_CURATIONS:
            raise ValueError(
                f"Invalid curation {curation!r}; expected one of "
                f"{VALID_CURATIONS} or null"
            )

        recipe = await self.repository.get_by_id(recipe_id, group_ids)
        if recipe is None:
            return None

        recipe.curation = curation
        recipe.curated_by = curated_by if curation else None
        recipe.curated_at = datetime.utcnow() if curation else None
        await self.session.commit()
        await self.repository.reload(recipe)
        return recipe

    async def record_reuse(self, recipe_id: int, group_ids: List[str]) -> Optional[Any]:
        """Note that a suggestion was actually taken up.

        The accept rate is the cheapest honest signal available: it is a human
        choosing this crew over generating a fresh one, captured without asking
        anyone to rate anything. It also measures whether the similarity floor is
        set sensibly — suggestions that are never accepted mean it is too low.
        """
        recipe = await self.repository.get_by_id(recipe_id, group_ids)
        if recipe is None:
            return None
        recipe.times_reused = (recipe.times_reused or 0) + 1
        await self.session.commit()
        await self.repository.reload(recipe)
        return recipe

    async def delete(self, recipe_id: int, group_ids: List[str]) -> bool:
        """Remove one recipe from the workspace's library.

        A recipe is not a record of what happened — the run history is — so
        deleting one loses nothing but the reuse candidate itself. Curating it
        'bad' or 'hidden' takes it out of circulation while keeping the row;
        this is for when it should not exist at all.

        Returns False when it does not exist in these workspaces, so the caller
        can 404 rather than report a delete that never happened.
        """
        deleted = await self.repository.delete_by_id(recipe_id, group_ids)
        if deleted:
            await self.session.commit()
        return deleted

    async def delete_for_groups(self, group_ids: List[str]) -> Dict[str, int]:
        """Drop the recipe library and its trial ledger for these workspaces.

        Called when run history is deleted: recipes are distilled FROM runs and
        keep pointing at ``source_job_id`` values that no longer exist, and they
        keep feeding exemplars into crew generation from crews the user believes
        they erased. Trials go with them for the same reason — they measure runs.

        Does not commit: run deletion owns the transaction, so the recipes and
        the runs they came from disappear together or not at all. An empty list
        deletes nothing; there is no "every workspace" form.
        """
        recipes = await self.repository.delete_by_groups(group_ids)
        trials = await self.trial_repository.delete_by_groups(group_ids)
        return {"recipe_count": recipes, "trial_count": trials}

    @staticmethod
    def to_summary(recipe: Any, similarity: Optional[float] = None) -> Any:
        """Recipe row -> API summary. One mapping, so the library listing and a
        curation/reuse response cannot drift apart.

        Callers that just committed must ``refresh`` first: commit expires the
        instance, so reading these attributes would lazy-load and raise
        MissingGreenlet on the async session — the write lands and only the
        response fails, which is a confusing 500 to debug.
        """
        from src.schemas.workflow_recipe import RecipeSummary

        return RecipeSummary(
            recipe_id=recipe.id,
            intent_text=recipe.intent_text,
            run_count=recipe.run_count,
            agent_count=len(recipe.agents_yaml or {}),
            task_count=len(recipe.tasks_yaml or {}),
            tool_names=recipe.tool_names or [],
            mcp_servers=recipe.mcp_servers or [],
            source_job_id=recipe.source_job_id,
            similarity=similarity,
            curation=recipe.curation,
            times_reused=recipe.times_reused,
            updated_at=recipe.updated_at.isoformat() if recipe.updated_at else None,
        )

    async def list_for_group(self, group_ids: List[str], limit: int = 50) -> List[Any]:
        """The workspace's recipe library, as summaries."""
        recipes = await self.repository.list_by_group(group_ids, limit=limit)
        return [self.to_summary(r) for r in recipes]

    async def recipes_by_job(
        self, group_ids: List[str], limit: int = 500
    ) -> Dict[str, Dict[str, Any]]:
        """Map every mined job_id to the recipe it belongs to.

        Exists for the run list, which needs to show recipe state on each row.
        Returning the whole index in one call rather than exposing a per-job
        lookup keeps that list at one request instead of one per visible run.

        Keyed on EVERY id in ``mined_job_ids``, not just ``source_job_id``:
        dedup rewrites source_job_id to the newest run of an intent, so keying
        on it alone would leave the 28 earlier runs of a repeated intent looking
        as though they had never been mined.
        """
        index: Dict[str, Dict[str, Any]] = {}
        for recipe in await self.repository.list_by_group(group_ids, limit=limit):
            entry = {
                "recipe_id": recipe.id,
                "curation": recipe.curation,
                "intent_text": (recipe.intent_text or "").splitlines()[0][:200],
                "run_count": recipe.run_count,
                "times_reused": recipe.times_reused,
            }
            for job_id in recipe.mined_job_ids or []:
                index[str(job_id)] = entry
        return index

    async def mine_new_executions(self) -> int:
        """Distil any completed crew runs that have no recipe yet.

        Returns how many recipes were created or refreshed. Idempotent: an
        execution already represented is skipped, so repeated sweeps are cheap.
        """
        created = 0
        for execution in await self._candidate_executions():
            try:
                if await self._mine_one(execution):
                    created += 1
            except Exception as distil_err:  # one bad run must not stop the sweep
                logger.warning(
                    f"[WorkflowRecipes] Skipped {execution.job_id}: {distil_err}"
                )

        if created:
            await self.session.commit()
        return created

    async def _mine_one(self, execution: ExecutionHistory) -> bool:
        """Create or refresh the recipe of one run. False when the run is not mined
        (not mineable, already folded in, or rejected by its own guardrail)."""
        distilled = self._distil(execution)
        if distilled is None:
            return False
        fields, _text = distilled
        existing = await self.repository.get_for_mining(
            fields["intent_hash"], fields["group_id"]
        )

        if existing is not None and execution.job_id in (existing.mined_job_ids or []):
            return False  # already folded in — nothing to do

        shape = await self._trace_shape(execution.job_id)

        # A run whose OWN verifier rejected it is not a reusable plan.
        # ``COMPLETED`` is wider than it looks: guardrail_on_exhausted
        # is "degrade" for deep tasks, so a task the guardrail refused
        # three times still finishes and still reads COMPLETED. Four of
        # the first five recipes ever mined in this workspace were runs
        # like that — every one of them wrote nothing to the database it
        # claimed to have populated. Recency ranking cannot save a
        # corpus whose members are all failures, so the filter belongs
        # at INGEST, not at retrieval.
        if shape.get("guardrail_failure_count"):
            logger.info(
                f"[WorkflowRecipes] Skipped {execution.job_id}: "
                f"guardrail rejected it "
                f"({shape['guardrail_failure_count']} failure(s)); a run "
                "its own verifier refused is not an exemplar"
            )
            return False

        for signal in _SHAPE_SIGNALS:
            shape.pop(signal, None)
        fields.update(shape)

        if existing is not None:
            # Same intent as a recipe we already hold. Refresh it to the
            # NEWEST run rather than inserting a near-duplicate — 29
            # repeats of one intent should occupy one slot, not 29.
            # Recency is the tiebreaker on purpose: with no trustworthy
            # quality signal yet, "the version you most recently ran" is
            # honest, where "fewest tool calls / shortest duration"
            # would actively reward a crew that did less work.
            seen = list(existing.mined_job_ids or [])
            seen.append(execution.job_id)
            for key, value in fields.items():
                if key not in ("group_id", "group_email"):
                    setattr(existing, key, value)
            # Reassign (not mutate) so SQLAlchemy marks the JSON dirty.
            existing.mined_job_ids = seen
            existing.run_count = len(seen)
        else:
            fields["mined_job_ids"] = [execution.job_id]
            fields["run_count"] = 1
            await self.repository.create(fields)
        return True

    # ------------------------------------------------------------- measurement

    async def record_trial(
        self,
        decision: "ExemplarDecision",
        generated: Optional[Dict[str, Any]] = None,
        group_id: Optional[str] = None,
        group_email: Optional[str] = None,
    ) -> Optional[Any]:
        """Write one row of the measurement ledger. Never raises.

        Called after generation succeeds, so the row carries the ids of what was
        actually produced — those ids are what later links this generation to the
        run it became. Failure here is logged and dropped: a measurement that
        breaks the thing it measures is worse than a gap in the data.

        Trials are recorded for EVERY generation that consulted the library,
        including the ``none_available`` case. Those rows are the denominator —
        without them "18% of generations got exemplars" has no 100%.
        """
        try:
            agents = (generated or {}).get("agents") or []
            tasks = (generated or {}).get("tasks") or []
            agent_ids = [
                str(a.get("id")) for a in agents if isinstance(a, dict) and a.get("id")
            ]
            task_ids = [
                str(t.get("id")) for t in tasks if isinstance(t, dict) and t.get("id")
            ]

            trial = await self.trial_repository.create(
                {
                    "group_id": group_id,
                    "group_email": group_email,
                    "prompt_hash": intent_hash(decision.prompt),
                    "prompt_text": (decision.prompt or "")[:2000],
                    "candidates": decision.candidates,
                    "candidate_count": len(decision.candidates),
                    "blessed_count": decision.blessed_count,
                    "best_similarity": decision.best_similarity,
                    "arm": decision.arm,
                    "injected_recipe_ids": decision.injected_recipe_ids,
                    "agent_ids": agent_ids,
                    "task_ids": task_ids,
                    "agent_count": len(agents),
                    "task_count": len(tasks),
                }
            )
            await self.session.commit()
            logger.info(
                f"[WorkflowRecipes] Trial recorded arm={decision.arm} "
                f"candidates={len(decision.candidates)} agents={len(agents)}"
            )
            return trial
        except Exception as trial_err:  # noqa: BLE001 — never disturb generation
            logger.warning(f"[WorkflowRecipes] Trial not recorded: {trial_err}")
            return None

    # ------------------------------------------------------------------ sweeper

    @staticmethod
    async def sweep() -> int:
        """Entry point for the periodic parent-side task.

        Mines first, then fills in any missing vectors — so a recipe is always
        captured even when the embedder is unavailable, and becomes retrievable
        on a later pass. Finally links pending trials to the runs their generated
        crews produced, which can only happen here: the generation that wrote the
        trial finished long before the user pressed run.
        """
        from src.db.session import routed_scoped_session

        async with routed_scoped_session() as session:
            service = WorkflowRecipeService(session)
            mined = await service.mine_new_executions()
            await service.backfill_embeddings()
            try:
                await service.link_trials()
            except Exception as link_err:  # noqa: BLE001 — mining must still count
                logger.warning(f"[WorkflowRecipes] Trial linking skipped: {link_err}")
            return mined
