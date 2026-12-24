"""Run one GEPA crew candidate to a terminal state, from GEPA's worker thread.

The crew optimizer scores a candidate by actually running it: it submits a crew
execution to the MAIN event loop through the launcher (``ExecutionService``) and
polls the run until it finishes. That makes this module a CLIENT of the launcher,
like an API route, so it lives apart from ``reflection`` — the LLM thread bridge
that the judges, MemAlign and both runners use. Keeping the launcher import here
means the judge and MLflow machinery that only needs the bridge does not import
the code that starts runs.
"""

import asyncio
import logging
from typing import Dict, Optional

from src.utils.user_context import GroupContext

logger = logging.getLogger(__name__)


def _sync_run_crew(
    loop: asyncio.AbstractEventLoop,
    agents_yaml: Dict[str, Dict[str, object]],
    tasks_yaml: Dict[str, Dict[str, object]],
    model: str,
    timeout: int,
    group_context: Optional[GroupContext] = None,
    user_token: Optional[str] = None,
) -> str:
    """Execute a crew (candidate prompt fields already applied) from a worker
    thread by submitting to the MAIN loop, then poll to a terminal state.
    Returns the final result text, or '' on failure/timeout (scored 0)."""

    async def _run() -> str:
        from src.schemas.execution import CrewConfig
        from src.services.execution.service import ExecutionService
        from src.utils.user_context import UserContext

        if group_context:
            UserContext.set_group_context(group_context)
        if user_token:
            UserContext.set_user_token(user_token)

        service = ExecutionService()
        created = await service.create_execution(
            CrewConfig(
                agents_yaml=agents_yaml,
                tasks_yaml=tasks_yaml,
                inputs={},
                model=model,
                execution_type="crew",
            ),
            None,
            group_context,
        )
        execution_id = created.get("execution_id")
        if not execution_id:
            return ""
        group_ids = group_context.group_ids if group_context else []
        deadline = asyncio.get_running_loop().time() + timeout
        while asyncio.get_running_loop().time() < deadline:
            await asyncio.sleep(10)
            # Poll via get_smart_db_session — the SAME router the crew subprocess
            # writes its status through (both decide Lakebase vs local off
            # is_lakebase_enabled(), per call). The raw async_session_factory
            # used here before is a SNAPSHOT: it points at Lakebase only if
            # activate_lakebase() ran in THIS process, which happens at BOOT
            # (main.py lifespan) or in a subprocess — never on a runtime
            # /lakebase/enable. Enable Lakebase without restarting and the poll
            # reads a DIFFERENT database than the subprocess wrote to.
            #
            # Confirmed against the live Lakebase, not inferred: crew eval
            # f394de81 shows status=COMPLETED at 19:12:16 (18s after start),
            # while its optimization run row sat at status='pending' with
            # updated_at == created_at and executions_used=0 — so every poll tick
            # read None for ~14 min, burned the full timeout, and returned an
            # empty deliverable scored 0.0 ("1 eval, then nothing").
            from src.db.database_router import get_smart_db_session

            status = None
            async for poll_session in get_smart_db_session():
                status = await ExecutionService(
                    session=poll_session
                ).get_execution_status(execution_id, group_ids)
            if not status:
                # Row may not be visible yet right after creation — keep polling.
                continue
            state = str(status.get("status", "")).upper()
            if state in ("COMPLETED", "FAILED", "CANCELLED", "ERROR", "STOPPED"):
                if state != "COMPLETED":
                    return ""
                result = status.get("result")
                if isinstance(result, dict):
                    return str(
                        result.get("result")
                        or result.get("output")
                        or result.get("text")
                        or result
                    )
                return str(result or "")
        logger.warning(
            "Crew optimization eval timed out for execution %s", execution_id
        )
        return ""

    future = asyncio.run_coroutine_threadsafe(_run(), loop)
    return future.result(timeout=timeout + 120)
