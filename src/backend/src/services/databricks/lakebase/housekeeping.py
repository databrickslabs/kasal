"""Housekeeping: delete execution data older than a cutoff, in FK-safe order.

``DatabaseManagementService.run_housekeeping`` parses the cutoff and reports the
result; this module does the purge. Every table with a FK to executionhistory is
cleared before the parent rows, and the whole purge runs on a private connection
so the deferred-FK transaction cannot be interleaved (see ``purge_older_than``).
"""

from datetime import datetime
from typing import Protocol, runtime_checkable

from sqlalchemy import Delete, delete, text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.logger import LoggerManager
from src.repositories.database_backup_repository import DatabaseBackupRepository

logger = LoggerManager.get_instance().system


@runtime_checkable
class _RowCounted(Protocol):
    """A DML statement's result: it reports the rows the statement affected."""

    rowcount: int


async def _delete_count(session: AsyncSession, statement: Delete) -> int:
    """Run ``statement``; the rows it deleted.

    ``AsyncSession.execute`` is typed as a plain ``Result``, but a DELETE returns
    a ``CursorResult``, which carries ``rowcount``.
    """
    result = await session.execute(statement)
    if not isinstance(result, _RowCounted):
        raise TypeError(f"A DELETE returned {type(result).__name__}, not a row count")
    return result.rowcount


async def _purge_execution_traces(session: AsyncSession, cutoff: datetime) -> int:
    """Delete execution_trace rows of executions older than ``cutoff``.

    execution_trace has TWO FKs to executionhistory (run_id -> .id AND job_id ->
    .job_id), and in practice rows link via job_id while run_id is NULL — so they
    MUST be deleted by both references (not just run_id) or the executionhistory
    delete fails on the job_id FK. The trace's own created_at is a backstop for
    orphaned/legacy rows.
    """
    from sqlalchemy.future import select

    from src.models.execution_history import ExecutionHistory
    from src.models.execution_trace import ExecutionTrace

    old_exec_ids = select(ExecutionHistory.id).where(
        ExecutionHistory.created_at < cutoff
    )
    old_exec_job_ids = select(ExecutionHistory.job_id).where(
        ExecutionHistory.created_at < cutoff
    )
    count = await _delete_count(
        session, delete(ExecutionTrace).where(ExecutionTrace.run_id.in_(old_exec_ids))
    )
    count += await _delete_count(
        session,
        delete(ExecutionTrace).where(ExecutionTrace.job_id.in_(old_exec_job_ids)),
    )
    count += await _delete_count(
        session, delete(ExecutionTrace).where(ExecutionTrace.created_at < cutoff)
    )
    await session.flush()
    return count


async def _purge_unlinked(
    session: AsyncSession, cutoff: datetime
) -> tuple[int, int, int]:
    """Delete LLM logs, ChatMode history and uploaded knowledge embeddings older
    than ``cutoff``: (llmlog, chat_history, knowledge_embeddings) counts.

    None has an FK to executionhistory; each is purged by its own timestamp.
    documentation_embeddings is intentionally left alone — it is seeded
    built-in reference content.
    """
    from src.models.chat_history import ChatHistory
    from src.models.documentation_embedding import KnowledgeEmbedding
    from src.models.log import LLMLog

    llm_count = await _delete_count(
        session, delete(LLMLog).where(LLMLog.created_at < cutoff)
    )
    chat_count = await _delete_count(
        session, delete(ChatHistory).where(ChatHistory.timestamp < cutoff)
    )
    knowledge_count = await _delete_count(
        session,
        delete(KnowledgeEmbedding).where(KnowledgeEmbedding.created_at < cutoff),
    )
    await session.flush()
    return llm_count, chat_count, knowledge_count


async def _purge_before(session: AsyncSession, cutoff: datetime) -> dict[str, int]:
    """Delete every row older than ``cutoff``, FK children of executionhistory
    before the parent rows; the deleted count per table."""
    from src.repositories.billing_repository import BillingRepository
    from src.repositories.execution_history_repository import (
        ExecutionHistoryRepository,
    )
    from src.repositories.execution_logs_repository import ExecutionLogsRepository
    from src.repositories.hitl_repository import HITLApprovalRepository

    # On SQLite, defer foreign-key enforcement to COMMIT time for this
    # transaction, so FKs are validated once, atomically, after children and
    # parents are consistently removed. Transaction-scoped; no-op on PostgreSQL.
    if DatabaseBackupRepository.get_database_type(session) == "sqlite":
        await session.execute(text("PRAGMA defer_foreign_keys=ON"))

    history_repo = ExecutionHistoryRepository(session=session)
    logs_repo = ExecutionLogsRepository(session=session)
    billing_repo = BillingRepository(session=session)
    hitl_repo = HITLApprovalRepository(session=session)

    # 1. Traces, 2. execution logs, 3. rows with no FK to executionhistory.
    trace_count = await _purge_execution_traces(session, cutoff)
    logs_count = await logs_repo.delete_older_than(cutoff)
    llm_count, chat_count, knowledge_count = await _purge_unlinked(session, cutoff)
    # 4. Billing usage (FK: llm_usage_billing.execution_id -> executionhistory.job_id,
    #    NO ON DELETE CASCADE) — must go before the executionhistory delete.
    billing_count = await billing_repo.delete_older_than(cutoff)
    # 5. HITL approvals (FK: hitl_approvals.execution_id -> executionhistory.job_id;
    #    CASCADE on fresh DBs, but older DBs may lack it — delete explicitly.)
    hitl_count = await hitl_repo.delete_older_than(cutoff)
    # 6. Execution history last (cascades to taskstatus + errortrace). Safe now:
    #    every FK reference to it is already gone.
    history_result = await history_repo.delete_older_than(cutoff)

    return {
        "executionhistory": history_result.get("executionhistory", 0),
        "taskstatus": history_result.get("taskstatus", 0),
        "errortrace": history_result.get("errortrace", 0),
        # Flow method state for the purged runs. flow_states has no FK
        # to executionhistory, so nothing used to reach it and it grew
        # without bound on any workspace that ran flows.
        "flow_states": history_result.get("flow_states", 0),
        "execution_trace": trace_count,
        "execution_logs": logs_count,
        "llmlog": llm_count,
        "llm_usage_billing": billing_count,
        "hitl_approvals": hitl_count,
        "chat_history": chat_count,
        "knowledge_embeddings": knowledge_count,
    }


async def _vacuum_sqlite(session: AsyncSession) -> None:
    """Reclaim disk space after bulk deletes. VACUUM cannot run inside a
    transaction, so it is issued on an AUTOCOMMIT connection after the commit."""
    try:
        raw_conn = await session.connection(
            execution_options={"isolation_level": "AUTOCOMMIT"}
        )
        await raw_conn.exec_driver_sql("VACUUM")
        logger.info("SQLite VACUUM completed — disk space reclaimed")
    except SQLAlchemyError as vacuum_err:
        logger.warning("SQLite VACUUM failed (non-fatal): %s", vacuum_err)


async def purge_older_than(cutoff: datetime) -> dict[str, int]:
    """Delete the execution data older than ``cutoff`` and commit; the count per table.

    Runs the entire purge on a PRIVATE connection (get_isolated_db_session = a
    dedicated NullPool engine on SQLite), NOT the request session. The app shares
    ONE SQLite connection (StaticPool), so when housekeeping ran on it a concurrent
    crew write/commit interleaved into this long delete transaction and reset the
    connection-scoped ``PRAGMA defer_foreign_keys=ON`` — re-enabling per-statement
    FK checks, so the ``DELETE FROM executionhistory`` tripped a "FOREIGN KEY
    constraint failed" even though every child was already cleared. A private
    connection has no concurrent writer, so the deferred-FK transaction stays
    intact and the purge is atomic. (PostgreSQL/Lakebase: each checkout is already
    private, so this just uses the normal factory.)
    """
    from src.db.session import get_isolated_db_session

    async with get_isolated_db_session() as session:
        deleted = await _purge_before(session, cutoff)
        await session.commit()
        if DatabaseBackupRepository.get_database_type(session) == "sqlite":
            await _vacuum_sqlite(session)
    return deleted
