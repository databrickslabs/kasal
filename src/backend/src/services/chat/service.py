"""Light/chat single-agent execution service.

Dedicated engine-level service for the "chat" (light) answer mode — the
single-agent counterpart to :class:`CrewPreparation` + ``run_crew_in_process``
(crews) and :class:`KasalFlowService` (flows). It owns the single-agent build,
memory wiring, tool/agent-lifecycle tracing, ``Agent.kickoff_async``,
and terminal status. Runs IN-PROCESS for sub-second latency.

The module-level ``run_light_agent`` entry point lives at the bottom of this
module (mirroring ``run_crew_in_process`` in the crew path and
``run_flow_in_process`` in the flow path) and delegates to
:class:`LightAgentService`. It was previously misplaced in
``paths/crew/execution_runner`` and moved here as part of the engine-path
refactor, so existing callers/tests keep working.

The steps of a turn live in sibling modules: ``turn_setup`` (what the turn
knows before its agent is built), ``run_tracing`` / ``run_handlers`` /
``run_stream`` (its traces and SSE), ``run_hooks`` (tool approval and replay),
``turn_memory`` and ``turn_surface`` (what it remembers and renders as).
"""

import functools
import logging
from typing import Any, Callable, Dict, Optional, Tuple

from src.core.logger import LoggerManager
from src.models.execution_status import ExecutionStatus
from src.services.chat.memory_trace_handlers import MemoryTraceHandlers
from src.services.chat.run_handlers import BusBindings, ChatRunHandlers, RunIdentity
from src.services.chat.run_hooks import RunHooks
from src.services.chat.run_stream import ChatRunStream
from src.services.chat.run_trace_writer import RunTraceWriter as _RunTraceWriter
from src.services.chat.run_tracing import ChatRunTracer
from src.services.chat.turn_memory import build_turn_memory, follow_up_turn
from src.services.chat.turn_setup import (
    ChatTurn,
    prepare_turn,
    restore_user_context,
    run_log,
)
from src.services.chat.turn_surface import TurnSurface, slide_payload
from src.services.execution.finalization import (
    ExecutionOutcome,
    persist_execution_outcome,
)
from src.services.settings.engine_settings import setting as engine_setting
from src.utils.user_context import GroupContext

logger = logging.getLogger(__name__)
# The terminal steps of a run log here too: this module's logger does not reach
# system.log, and a run that answered but never reached COMPLETED was invisible.
_system_log = LoggerManager.get_instance().system


async def _flush_after_failure(tracer: Optional[ChatRunTracer]) -> None:
    """Flush + release the run's private trace session. Guarded: the failure may
    predate the tracer."""
    if tracer is None:
        return
    try:
        await tracer.flush(5)
    except Exception as flush_err:  # noqa: BLE001
        logger.debug(f"[light_agent] trace flush on failure skipped: {flush_err}")


async def _tool_factory(db_session: Any, group_id: str) -> Any:
    """The run's ToolFactory, or a basic one when the full build fails."""
    from src.services.settings.api_keys import ApiKeysService
    from src.services.tools.tool_factory import ToolFactory

    _factory_group = group_id if group_id != "default" else None
    try:
        api_keys_service = ApiKeysService(db_session, group_id=_factory_group)
        return await ToolFactory.create(
            config={"group_id": group_id} if _factory_group else {},
            api_keys_service=api_keys_service,
        )
    except Exception as tf_err:  # noqa: BLE001
        logger.warning(
            f"[light_agent] ToolFactory.create failed, using basic factory: {tf_err}"
        )
        tool_factory = ToolFactory({"group_id": group_id} if _factory_group else {})
        try:
            await tool_factory.initialize()
        except Exception as init_err:  # noqa: BLE001
            logger.debug("ToolFactory initialize failed: %s", init_err)
        return tool_factory


def _answer_of(kicked: Any) -> Tuple[str, bool]:
    """The kickoff's answer text, and whether the run hit its execution budget."""
    answer = getattr(kicked, "raw", None)
    budget_exhausted = getattr(kicked, "budget_exhausted", False) is True
    if answer is None:
        answer = str(kicked) if kicked is not None else ""
    return answer, budget_exhausted


class LightAgentService:
    """Engine-level service for the single-agent ("chat"/light) path."""

    async def run_light_agent_execution(
        self,
        execution_id: str,
        config: Any,
        group_context: Optional[GroupContext] = None,
        session: Any = None,
    ) -> Dict[str, Any]:
        """Run a SINGLE agent via CrewAI ``Agent.kickoff_async`` — the "chat"
        (light) answer mode. No crew, no tasks/process, no planning/reasoning.

        Engine-level counterpart of the crew runners (:func:`run_crew_in_process`):
        the service layer resolves the engine and delegates here, so all
        CrewAI-specific work (agent build, kickoff, trace emission) stays in the
        engine. Runs IN-PROCESS (no subprocess spin-up) for sub-second latency and
        writes its own terminal status, so a fast answer is fetchable via the REST
        poller even when the SSE listener attaches late.

        Tool activity is surfaced to the chat trace pane through a per-agent
        ``step_callback`` (scoped to THIS agent instance, not the global event bus,
        so concurrent in-process runs never cross-talk — tenant-safe). It emits a
        ``<tool>_run`` trace per tool step via ``ExecutionTraceService.create_trace``,
        which persists the trace and broadcasts it over SSE (in-process, so not the
        subprocess no-op path).

        Args:
            execution_id: Execution/job ID (already has a RUNNING row).
            config: ``CrewConfig`` with exactly one agent + one task (chat mode).
            group_context: Multi-tenant context (group + optional OBO token).
            session: Unused; kept for signature parity with the crew runners.

        Returns:
            ``{"execution_id", "status"[, "error"]}``.
        """
        _log = run_log(execution_id, group_context)
        restore_user_context(group_context)
        _trace_writer: Optional[_RunTraceWriter] = None
        tracer: Optional[ChatRunTracer] = None
        try:
            logger.info(f"[light_agent] Starting light agent execution {execution_id}")
            turn = await prepare_turn(self, execution_id, config, group_context, _log)
            _trace_writer = _RunTraceWriter()
            tracer = ChatRunTracer(turn, _trace_writer)
            answer, budget_exhausted, surface = await self._answer_turn(turn, tracer)
            return await self._finish_turn(
                turn, tracer, surface, answer, budget_exhausted
            )
        except Exception as e:
            logger.error(
                f"[light_agent] Error in light agent execution {execution_id}: {e}",
                exc_info=True,
            )
            _log(f"Chat agent failed: {e}")
            await _flush_after_failure(tracer)
            outcome = await persist_execution_outcome(
                execution_id,
                ExecutionOutcome("FAILED", f"Light agent execution failed: {e}"),
            )
            return {
                "execution_id": execution_id,
                "status": ExecutionStatus.FAILED.value,
                "status_persisted": outcome.persisted,
                "error": str(e),
            }
        finally:
            # Release the run's private trace session on EVERY exit — including
            # cancellation. CancelledError is a BaseException, so the `except
            # Exception` above never runs on it; without this a cancelled chat run
            # orphans the trace session's Lakebase connection, GC-reaped later as a
            # "non-checked-in connection". close() is idempotent, so the success and
            # error paths that already closed it are unaffected. None: the run ended
            # before the writer was constructed. Teardown must never raise.
            if _trace_writer is not None:
                try:
                    await _trace_writer.close()
                except Exception as close_err:  # noqa: BLE001
                    logger.debug("Trace writer close failed: %s", close_err)

    async def _answer_turn(
        self, turn: ChatTurn, tracer: ChatRunTracer
    ) -> Tuple[str, bool, TurnSurface]:
        """Build the agent and run the turn, inside the run's tool session."""
        # One session for factory, agent and kickoff keeps MCP/tool resources live.
        from src.services.chat.tool_session import chat_tool_session

        async with chat_tool_session(turn.execution_id) as db_session:
            tool_factory = await _tool_factory(db_session, turn.group_id)
            agent = await self._build_agent(turn, tool_factory)

            # ── Memory (recall + persist) — chat parity w/ crews ──
            # Attach a unified Memory so kickoff_async auto-recalls relevant
            # context and persists this turn. Best-effort: never breaks the run.
            # _attach_memory RETURNS the Memory it built. It used to be read
            # back off the agent (getattr(agent, "memory")), which cannot
            # work: the engine's Agent is a pydantic model with no `memory`
            # field and no extra="allow", so `agent.memory = mem` raises
            #   ValueError: "Agent" object has no field "memory"
            # inside _attach_crew_memory_to_agents, which swallows it at
            # debug level. Memory was built correctly every time — the log
            # even says "Configured unified Memory with default storage" —
            # and then thrown away one line later, so chat had no recall or
            # persistence while crews (which never read agent.memory) worked.
            #
            # The unified Memory is also the bus ``source`` for this run's
            # MemoryQuery/Save/Retrieval events (emitted with source=<the
            # Memory> and, unlike tool/LLM events, WITHOUT an agent_id), so
            # the handlers scope by identity (``source is _agent_memory``) —
            # tenant-safe for concurrent in-process light runs. None means
            # memory was not attached (disabled / no backend) → no traces.
            _agent_memory = await self._attach_memory(agent, turn)
            kicked, surface = await self._kick_off(turn, tracer, agent, _agent_memory)
            answer, budget_exhausted = _answer_of(kicked)
            follow_up_turn(turn, agent, _agent_memory, answer, budget_exhausted)
        return answer, budget_exhausted, surface

    async def _build_agent(self, turn: ChatTurn, tool_factory: Any) -> Any:
        from src.services.execution.kernel.agent_tools import build_agent_with_tools

        agent_spec: Dict[str, Any] = turn.agent_spec
        # Thread the requesting user's OBO token into MCP creation (see
        # _build_mcp_configs) so Databricks-managed MCP servers authenticate
        # on behalf of the user, not the app service principal.
        user_obo_token = getattr(turn.group_context, "access_token", None)
        mcp_config, mcp_call_config = self._build_mcp_configs(
            agent_spec, turn.group_id, user_obo_token
        )

        agent = await build_agent_with_tools(
            agent_spec,
            group_id=turn.group_id,
            default_model="databricks-llama-4-maverick",
            label=str(agent_spec.get("role") or agent_spec.get("name") or "chat-agent"),
            tool_ids=agent_spec.get("tools") or None,
            tool_factory=tool_factory,
            tool_configs=agent_spec.get("tool_configs", {}),
            tool_service=None,
            mcp_config=mcp_config,
            mcp_call_config=mcp_call_config,
        )

        # ── Genie MCP fixups — parity with the crew/flow task_builder ─────
        # The light agent has no Task, so it skips build_task_args() and the
        # MCP/Genie fixups it performs. Apply them here against the agent's
        # tools so a Genie MCP server picked in the chat "+" menu actually
        # works (without this, a co-assigned GenieTool errors "Genie space ID
        # is not configured"). Output formatting is intentionally NOT done —
        # the answer flows through the shared A2UI composer like any other.
        self._apply_genie_mcp_fixups(agent)
        return agent

    def _streaming_llm(self, agent: Any) -> Any:
        """The transport that makes this agent's model requests and emits
        Kasal tool/LLM events, opted into token streaming.

        The CrewAI harness puts that transport behind ``KasalBackedLLM.inner``;
        targeting the wrapper would set streaming on an object that never makes
        the HTTP request, and its identity would not match the event source. The
        Kasal harness uses the transport directly, so unwrapping is a no-op there.

        Native function-calling / MCP tool events can arrive with ``from_agent``
        already nulled by ToolUsageEvent.__init__ (it copies agent_id/role off
        from_agent then clears it) — or, for a direct LLM tool call, with NO agent
        attribution at all. Matching ``source is _agent_llm`` catches those, and
        is tenant-safe: build_agent builds a fresh LLM per agent, so each
        in-process light run has its own instance.
        """
        _agent_llm = self._transport_llm(getattr(agent, "llm", None))

        # Token streaming (chat live-typing): opt the per-run LLM into
        # streamed completions so the engine emits LLMStreamChunkEvent
        # per text delta. Both the Chat Completions and Responses API
        # adapters honor the flag. Kill switch: Engines → Advanced → Chat.
        if _agent_llm is not None and engine_setting("chat_token_streaming"):
            try:
                _agent_llm.stream = True
            except Exception as stream_err:  # noqa: BLE001
                logger.debug(f"[light_agent] token streaming not enabled: {stream_err}")
        return _agent_llm

    async def _kick_off(
        self, turn: ChatTurn, tracer: ChatRunTracer, agent: Any, agent_memory: Any
    ) -> Tuple[Any, TurnSurface]:
        """Register this run's handlers and hooks, run the agent, remove them."""
        _agent_llm = self._streaming_llm(agent)
        run = RunIdentity(
            agent=agent,
            agent_id=str(getattr(agent, "id", "") or ""),
            role_lower=str(turn.role or "").strip().lower(),
            agent_llm=_agent_llm,
        )
        handlers = ChatRunHandlers(
            turn=turn,
            tracer=tracer,
            run=run,
            matches_run=functools.partial(self._event_matches_run, run=run),
        )
        # ── Memory tracing (Memory Read / Context Retrieved / Write) ──
        # Scoped to THIS run's Memory instance (the bus source), mirroring
        # the field extraction the crew/flow OTel bridge uses so the Jobs
        # timeline renders identical rows. The handlers live in
        # chat/memory_trace_handlers.py.
        memory_traces = MemoryTraceHandlers(
            agent_memory=agent_memory,
            base_trace=tracer.base,
            schedule_trace=tracer.schedule,
            log=turn.log,
        )
        stream = ChatRunStream(
            execution_id=turn.execution_id, run=run, main_loop=tracer.main_loop
        )
        surface = TurnSurface(turn, tracer, stream)
        await surface.open()

        bindings = BusBindings(handlers, memory_traces, stream.on_llm_chunk)
        bindings.register(agent_memory)
        hooks = RunHooks.install(turn)

        logger.info(
            f"[light_agent] Kicking off single agent for execution {turn.execution_id}"
        )
        try:
            from src.services.chat.turn_kickoff import kickoff_chat_turn

            kicked = await kickoff_chat_turn(
                self,
                agent,
                turn.config,
                turn.execution_id,
                turn.trace_context,
                turn.group_context,
                turn.group_id,
                turn.prompt,
                turn.agent_spec,
                turn.conversation_preamble,
                agent_memory,
                turn.log,
                output_evidence=handlers.slide_evidence,
            )
        finally:
            hooks.uninstall()
            bindings.unregister()
        return kicked, surface

    async def _finish_turn(
        self,
        turn: ChatTurn,
        tracer: ChatRunTracer,
        surface: TurnSurface,
        answer: str,
        budget_exhausted: bool,
    ) -> Dict[str, Any]:
        """Compose the result, land the traces, then write the terminal status."""
        turn_result = "reached its execution limit" if budget_exhausted else "completed"
        turn.log(f"Chat agent '{turn.role}' {turn_result} ({len(answer or '')} chars)")

        result_payload: Any = answer
        if turn.slide_edit and not budget_exhausted:
            result_payload = slide_payload(turn, answer)
        result_payload = await surface.compose(answer, budget_exhausted, result_payload)

        # Flush trace writes before terminal status — guarantees the
        # fire-and-forget persists (response_run + every tool trace) actually
        # land, instead of racing the request teardown — then release the
        # run's private trace session.
        await tracer.flush(10)

        terminal_status = "FAILED" if budget_exhausted else "COMPLETED"
        outcome = await persist_execution_outcome(
            turn.execution_id,
            ExecutionOutcome(
                terminal_status,
                (
                    "Execution limit reached; partial output retained"
                    if budget_exhausted
                    else "Light agent execution completed"
                ),
                result_payload,
            ),
        )
        _system_log.info(
            f"[light_agent] Light agent execution {turn.execution_id}: {terminal_status}"
        )
        return {
            "execution_id": turn.execution_id,
            "status": terminal_status,
            "status_persisted": outcome.persisted,
        }

    @staticmethod
    def _transport_llm(llm: Any) -> Any:
        """Return the object that makes requests and emits Kasal LLM events.

        CrewAI agents hold a ``KasalBackedLLM`` adapter whose ``inner`` object is
        the real transport. Kasal agents already hold that transport directly.
        """
        inner = getattr(llm, "inner", None)
        return inner if inner is not None else llm

    @staticmethod
    def _event_matches_run(event: Any, source: Any, run: RunIdentity) -> bool:
        """True if a bus event belongs to THIS in-process light run.

        Tool events reach the shared bus from several sources — the agent executor
        (``from_agent`` → ``agent_id``), the LLM's inline function caller, and MCP
        wrappers — so match on ANY reliable identity signal. Concurrent chat users
        share this in-process bus, so every clause must be run-unique (tenant-safe).

        ``source is agent_llm`` is checked FIRST: CrewAI emits tool/LLM events with
        ``source=<the LLM>``, and ``ToolUsageEvent.__init__`` copies agent_id/role off
        ``from_agent`` then nulls it — so a native function-calling / MCP tool call
        can arrive with NO agent attribution at all. The LLM instance is unique per
        run (``build_agent`` builds a fresh LLM per agent), so this is safe.
        """
        agent, agent_id, agent_llm = run.agent, run.agent_id, run.agent_llm
        if source is not None and agent_llm is not None and source is agent_llm:
            return True
        eid = getattr(event, "agent_id", None)
        if eid is not None and agent_id and str(eid) == agent_id:
            return True
        if agent is not None and getattr(event, "agent", None) is agent:
            return True
        fa = getattr(event, "from_agent", None)
        if fa is not None and agent_id and str(getattr(fa, "id", "")) == agent_id:
            return True
        erole = getattr(event, "agent_role", None)
        if erole and run.role_lower and str(erole).strip().lower() == run.role_lower:
            return True
        return False

    @staticmethod
    def _resolve_group_id(config: Any, group_context: Optional[GroupContext]) -> str:
        """Resolve the workspace group_id for this light-agent (chat) run.

        Prefers the execution's authoritative ``config.group_id`` (set by the
        pipeline — the SAME value the crew/task path uses) over the runtime
        ``group_context``. The group_context can reach the execution worker
        without ``primary_group_id``/``group_ids`` and would otherwise fall back
        to ``"default"``, which breaks workspace-scoped lookups: e.g. an MCP
        server enabled only for this workspace resolves to 0 servers under
        ``"default"`` (find_by_names_group_scope matches group_id exactly), so
        chat "answer mode" silently dropped MCP tools while crew/research kept them.

        Otherwise the turn's own group id. A turn with none is refused (and
        already was, by ``fill_tool_configs_from_catalog``); no group is ever
        derived from the email or defaulted.
        """
        from src.services.catalog.run_lookup import require_run_workspace

        resolved: Optional[str] = getattr(config, "group_id", None) or getattr(
            group_context, "primary_group_id", None
        )
        return resolved or require_run_workspace(group_context)[0]

    @staticmethod
    def _build_mcp_configs(
        agent_spec: Dict[str, Any], group_id: str, user_token: Optional[str]
    ) -> tuple:
        """Build (mcp_config, mcp_call_config) for the chat agent's MCP tools.

        Threads the requesting user's OBO token through so Databricks-managed MCP
        servers (Genie, UC functions) authenticate ON BEHALF OF THE USER rather
        than the app service principal — without it MCPIntegration falls back to
        SPN and per-user Genie spaces fail with PERMISSION_DENIED. The crew/flow
        paths already pass user_token; the in-process chat path previously did not.
        ``user_token`` is omitted when absent so service-level (PAT/SPN) auth still
        applies for non-OBO runs.
        """
        mcp_config = dict(agent_spec)
        mcp_config["group_id"] = group_id
        mcp_call_config: Dict[str, Any] = {"group_id": group_id}
        if user_token:
            mcp_config["user_token"] = user_token
            mcp_call_config["user_token"] = user_token
        return mcp_config, mcp_call_config

    @staticmethod
    def _apply_genie_mcp_fixups(agent: Any) -> None:
        """Bridge a selected Genie MCP server's space id into a co-assigned
        GenieTool — the functional fixup the crew/flow ``build_task_args`` performs.

        The light agent has no Task, so it never runs ``build_task_args`` and would
        otherwise miss this (a co-assigned GenieTool errors "Genie space ID is not
        configured"). Output FORMATTING is intentionally not done here: the answer
        flows through the shared A2UI composer like every other deliverable.
        """
        from src.services.execution.kernel.genie_formatting import (
            apply_genie_mcp_space_id,
        )

        # Copy the picked Genie MCP server's space id into any co-assigned GenieTool
        # (scans agent.tools) so it doesn't error "Genie space ID is not configured".
        applied_space = apply_genie_mcp_space_id([], agent)
        if applied_space:
            logger.info(
                "[light_agent] configured GenieTool spaceId '%s' from the selected "
                "Genie MCP server",
                applied_space,
            )

    async def _kickoff_with_mlflow_trace(
        self,
        agent: Any,
        kickoff_prompt: str | list[dict[str, str]],
        config: Any,
        execution_id: str,
        trace_context: str,
        group_context: Optional[GroupContext],
        group_id: str,
    ) -> Any:
        """Run ``agent.kickoff_async`` inside this teamspace's MLflow root trace.

        See ``chat/turn_trace``: the parent-process MLflow setup, never the crew
        subprocess's, because this runs in the server beside other turns.
        """
        from src.services.chat.turn_trace import kickoff_with_mlflow_trace

        return await kickoff_with_mlflow_trace(
            agent, kickoff_prompt, config, execution_id, trace_context, group_context
        )

    async def _conversation_preamble(
        self,
        config: Any,
        group_context: Optional[GroupContext],
        group_id: str,
        log: Callable[[str], None],
    ) -> str:
        """Recent turns of THIS chat session as a transcript, prepended to the
        kickoff prompt. The scoring — which turns survive a long session and
        how far each is cut — lives in ``conversation_preamble``; this stays a
        method so the call site and its tests keep one door."""
        from src.services.chat.conversation_preamble import (
            build_conversation_preamble,
        )

        return await build_conversation_preamble(config, group_context, group_id, log)

    async def _attach_memory(self, agent: Any, turn: ChatTurn) -> Optional[Any]:
        """Build this run's unified ``Memory`` and return it. The
        engine Agent does not consult memory itself — recall/persist are done
        by the memory_hooks around kickoff — chat-mode parity with crews.

        Composes the EXISTING public ``CrewMemoryService`` building blocks (same
        backend selection, embedder, group/session scoping and crew-id rules the
        crew path uses) — it does NOT modify the crew path. Best-effort: any
        failure leaves the agent memory-less so the chat still answers.

        Memory is ON by default; the chat "No memory" toggle arrives as
        ``agent_spec['memory'] is False`` and is honored here.

        Returns the ``Memory`` instance, or ``None`` when memory is off or could
        not be built. It is RETURNED rather than read back off the agent: the
        engine's Agent is a pydantic model with no ``memory`` field, so the
        assignment in ``_attach_crew_memory_to_agents`` raises and is swallowed.
        """
        if turn.agent_spec.get("memory") is False:
            turn.log("Memory disabled for this run")
            return None
        try:
            return await build_turn_memory(agent, turn)
        except Exception as mem_err:  # noqa: BLE001
            logger.warning(f"[light_agent] memory setup skipped: {mem_err}")
            turn.log(f"Memory unavailable for this run — setup raised: {mem_err}")
        return None


async def run_light_agent(
    execution_id: str,
    config: Any,
    group_context: Optional[GroupContext] = None,
    session: Any = None,
) -> Dict[str, Any]:
    """Module-level entry point for the single-agent ("chat"/light) run.

    Mirrors ``run_crew_in_process`` (crew path) and ``run_flow_in_process``
    (flow path): the light path exposes its run entry point here, in the light
    agent module itself, alongside the :class:`LightAgentService` that holds the
    logic. The crewai-engine path refactor split the engine into
    ``paths/{crew,flow,light_agent}``; this previously lived (misplaced) in
    ``paths/crew/execution_runner`` and is now back where it belongs. Kept as a
    thin function so existing imports/tests referencing ``run_light_agent`` work.
    """
    return await LightAgentService().run_light_agent_execution(
        execution_id, config, group_context, session
    )
