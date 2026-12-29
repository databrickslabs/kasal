"""run_housekeeping: deleting old runs and their FK children on a private connection."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from sqlalchemy.exc import OperationalError


class TestRunHousekeeping:
    """Tests for DatabaseManagementService.run_housekeeping."""

    @pytest.fixture
    def mock_session(self):
        session = AsyncMock()
        session.bind = None
        session.execute = AsyncMock()
        session.flush = AsyncMock()
        session.commit = AsyncMock()
        return session

    @pytest.fixture
    def service(self, mock_session):
        from src.services.databricks.lakebase.management import (
            DatabaseManagementService,
        )

        return DatabaseManagementService(
            session=mock_session,
            repository=AsyncMock(),
            user_token=None,
        )

    @pytest.fixture(autouse=True)
    def patch_isolated_session(self, mock_session):
        """run_housekeeping now runs the purge on a PRIVATE connection
        (get_isolated_db_session) instead of self.session, so a concurrent crew
        write can't reset the deferred-FK transaction on the shared SQLite
        connection. Yield the same mock_session as the isolated session so the
        existing assertions on execute/commit keep applying."""
        from contextlib import asynccontextmanager

        @asynccontextmanager
        async def _iso():
            yield mock_session

        with patch(
            "src.db.session.get_isolated_db_session", side_effect=lambda: _iso()
        ):
            yield

    @pytest.mark.asyncio
    async def test_run_housekeeping_uses_isolated_connection(
        self, service, mock_session
    ):
        """Regression: the purge must run on get_isolated_db_session (a private
        NullPool connection), NOT the shared self.session. On the shared SQLite
        StaticPool connection a concurrent crew commit reset
        `PRAGMA defer_foreign_keys=ON` mid-transaction, so the
        `DELETE FROM executionhistory` tripped 'FOREIGN KEY constraint failed'
        even though every FK child had already been cleared."""
        mock_session.execute = AsyncMock(return_value=MagicMock(rowcount=0))
        with (
            patch("src.db.session.get_isolated_db_session") as mock_isolated,
            patch(
                "src.repositories.execution_history_repository.ExecutionHistoryRepository.delete_older_than",
                new_callable=AsyncMock,
                return_value={"executionhistory": 0, "taskstatus": 0, "errortrace": 0},
            ),
            patch(
                "src.repositories.execution_logs_repository.ExecutionLogsRepository.delete_older_than",
                new_callable=AsyncMock,
                return_value=0,
            ),
            patch(
                "src.repositories.billing_repository.BillingRepository.delete_older_than",
                new_callable=AsyncMock,
                return_value=0,
            ),
            patch(
                "src.repositories.hitl_repository.HITLApprovalRepository.delete_older_than",
                new_callable=AsyncMock,
                return_value=0,
            ),
            patch(
                "src.services.databricks.lakebase.housekeeping.DatabaseBackupRepository"
            ) as MockBackupRepo,
        ):
            from contextlib import asynccontextmanager

            @asynccontextmanager
            async def _iso():
                yield mock_session

            mock_isolated.side_effect = lambda: _iso()
            MockBackupRepo.get_database_type.return_value = "sqlite"

            result = await service.run_housekeeping("2025-01-01")

        assert result["success"] is True
        mock_isolated.assert_called_once()  # private connection used
        mock_session.commit.assert_awaited_once()  # commit on the isolated session

    @pytest.mark.asyncio
    async def test_run_housekeeping_success(self, service, mock_session):
        """Test successful housekeeping run deletes records from all tables."""
        from unittest.mock import patch as _patch

        # The service uses deferred imports, so we patch the class methods directly
        mock_history_result = {
            "executionhistory": 10,
            "taskstatus": 5,
            "errortrace": 2,
        }

        # SQLite path issues PRAGMA defer_foreign_keys first, then trace deletes
        # (by run_id ref, by job_id ref, by date), llm delete, chat_history delete,
        # knowledge_embeddings delete. VACUUM runs on a separate AUTOCOMMIT conn.
        mock_pragma = MagicMock()
        mock_trace_ref = MagicMock(rowcount=30)
        mock_trace_jobid = MagicMock(rowcount=40)
        mock_trace_date = MagicMock(rowcount=5)
        mock_llm = MagicMock(rowcount=8)
        mock_chat = MagicMock(rowcount=12)
        mock_knowledge = MagicMock(rowcount=6)

        mock_session.execute = AsyncMock(
            side_effect=[
                mock_pragma,
                mock_trace_ref,
                mock_trace_jobid,
                mock_trace_date,
                mock_llm,
                mock_chat,
                mock_knowledge,
            ]
        )

        with (
            _patch(
                "src.repositories.execution_history_repository.ExecutionHistoryRepository.delete_older_than",
                new_callable=AsyncMock,
                return_value=mock_history_result,
            ),
            _patch(
                "src.repositories.execution_logs_repository.ExecutionLogsRepository.delete_older_than",
                new_callable=AsyncMock,
                return_value=20,
            ),
            _patch(
                "src.repositories.billing_repository.BillingRepository.delete_older_than",
                new_callable=AsyncMock,
                return_value=7,
            ),
            _patch(
                "src.repositories.hitl_repository.HITLApprovalRepository.delete_older_than",
                new_callable=AsyncMock,
                return_value=3,
            ),
            _patch(
                "src.services.databricks.lakebase.housekeeping.DatabaseBackupRepository"
            ) as MockBackupRepo,
        ):
            MockBackupRepo.get_database_type.return_value = "sqlite"

            result = await service.run_housekeeping("2025-01-01")

        assert result["success"] is True
        assert result["cutoff_date"] == "2025-01-01"
        assert result["deleted"]["executionhistory"] == 10
        assert result["deleted"]["taskstatus"] == 5
        assert result["deleted"]["errortrace"] == 2
        assert result["deleted"]["execution_trace"] == 75  # 30 + 40 + 5
        assert result["deleted"]["execution_logs"] == 20
        assert result["deleted"]["llmlog"] == 8
        assert result["deleted"]["llm_usage_billing"] == 7
        assert result["deleted"]["hitl_approvals"] == 3
        assert result["deleted"]["chat_history"] == 12
        assert result["deleted"]["knowledge_embeddings"] == 6
        assert result["total_deleted"] == 148  # 130 + 12 chat + 6 knowledge

        mock_session.commit.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_run_housekeeping_invalid_date(self, service):
        """Test housekeeping with invalid date format returns error."""
        result = await service.run_housekeeping("not-a-date")

        assert result["success"] is False
        assert "Invalid date format" in result["error"]

    @pytest.mark.asyncio
    async def test_run_housekeeping_empty_date(self, service):
        """Test housekeeping with empty date string returns error."""
        result = await service.run_housekeeping("")

        assert result["success"] is False

    @pytest.mark.asyncio
    async def test_run_housekeeping_database_error(self, service, mock_session):
        """Test housekeeping handles database errors gracefully."""
        mock_session.execute = AsyncMock(side_effect=Exception("Connection lost"))

        with patch(
            "src.services.databricks.lakebase.housekeeping.DatabaseBackupRepository"
        ):
            result = await service.run_housekeeping("2025-01-01")

        assert result["success"] is False
        assert "Connection lost" in result["error"]

    @pytest.mark.asyncio
    async def test_run_housekeeping_zero_deletions(self, service, mock_session):
        """Test housekeeping when no records match the cutoff."""
        mock_history_repo = AsyncMock()
        mock_history_repo.delete_older_than = AsyncMock(
            return_value={
                "executionhistory": 0,
                "taskstatus": 0,
                "errortrace": 0,
            }
        )

        mock_logs_repo = AsyncMock()
        mock_logs_repo.delete_older_than = AsyncMock(return_value=0)

        mock_zero_result = MagicMock()
        mock_zero_result.rowcount = 0

        mock_session.execute = AsyncMock(return_value=mock_zero_result)

        with (
            patch(
                "src.repositories.execution_history_repository.ExecutionHistoryRepository.delete_older_than",
                new_callable=AsyncMock,
                return_value=mock_history_repo.delete_older_than.return_value,
            ),
            patch(
                "src.repositories.execution_logs_repository.ExecutionLogsRepository.delete_older_than",
                new_callable=AsyncMock,
                return_value=0,
            ),
            patch(
                "src.repositories.billing_repository.BillingRepository.delete_older_than",
                new_callable=AsyncMock,
                return_value=0,
            ),
            patch(
                "src.repositories.hitl_repository.HITLApprovalRepository.delete_older_than",
                new_callable=AsyncMock,
                return_value=0,
            ),
            patch(
                "src.services.databricks.lakebase.housekeeping.DatabaseBackupRepository"
            ) as MockBackupRepo,
        ):
            MockBackupRepo.get_database_type.return_value = "postgres"

            result = await service.run_housekeeping("2020-01-01")

        assert result["success"] is True
        assert result["total_deleted"] == 0

    @pytest.mark.asyncio
    async def test_run_housekeeping_vacuum_failure_is_non_fatal(
        self, service, mock_session
    ):
        """When SQLite VACUUM fails, housekeeping still succeeds."""
        mock_history_result = {
            "executionhistory": 1,
            "taskstatus": 0,
            "errortrace": 0,
        }

        mock_pragma = MagicMock()
        mock_trace_ref = MagicMock(rowcount=0)
        mock_trace_jobid = MagicMock(rowcount=0)
        mock_trace_date = MagicMock(rowcount=0)
        mock_llm = MagicMock(rowcount=0)

        # SQLite: PRAGMA, 3 trace deletes, llm, chat_history, knowledge_embeddings
        # (7 execute calls total).
        mock_chat = MagicMock(rowcount=0)
        mock_knowledge = MagicMock(rowcount=0)
        mock_session.execute = AsyncMock(
            side_effect=[
                mock_pragma,
                mock_trace_ref,
                mock_trace_jobid,
                mock_trace_date,
                mock_llm,
                mock_chat,
                mock_knowledge,
            ]
        )
        # VACUUM now runs on an AUTOCOMMIT connection (not session.execute) and raises.
        vacuum_conn = AsyncMock()
        vacuum_conn.exec_driver_sql = AsyncMock(
            side_effect=OperationalError("VACUUM", {}, Exception("database is locked"))
        )
        mock_session.connection = AsyncMock(return_value=vacuum_conn)

        with (
            patch(
                "src.repositories.execution_history_repository.ExecutionHistoryRepository.delete_older_than",
                new_callable=AsyncMock,
                return_value=mock_history_result,
            ),
            patch(
                "src.repositories.execution_logs_repository.ExecutionLogsRepository.delete_older_than",
                new_callable=AsyncMock,
                return_value=0,
            ),
            patch(
                "src.repositories.billing_repository.BillingRepository.delete_older_than",
                new_callable=AsyncMock,
                return_value=0,
            ),
            patch(
                "src.repositories.hitl_repository.HITLApprovalRepository.delete_older_than",
                new_callable=AsyncMock,
                return_value=0,
            ),
            patch(
                "src.services.databricks.lakebase.housekeeping.DatabaseBackupRepository"
            ) as MockBackupRepo,
        ):
            MockBackupRepo.get_database_type.return_value = "sqlite"

            result = await service.run_housekeeping("2025-01-01")

        assert result["success"] is True
        assert result["deleted"]["executionhistory"] == 1

    @pytest.mark.asyncio
    async def test_run_housekeeping_deletes_fk_children_before_executionhistory(
        self, service, mock_session
    ):
        """Regression: FK children (billing, HITL) must be deleted BEFORE the
        parent executionhistory rows, otherwise SQLite raises
        'FOREIGN KEY constraint failed' on the executionhistory delete because
        llm_usage_billing.execution_id has no ON DELETE CASCADE.
        """
        call_order = []

        async def _billing_delete(self, cutoff):
            call_order.append("billing")
            return 4

        async def _hitl_delete(self, cutoff):
            call_order.append("hitl")
            return 2

        async def _history_delete(self, cutoff):
            call_order.append("history")
            return {"executionhistory": 6, "taskstatus": 1, "errortrace": 1}

        mock_session.execute = AsyncMock(return_value=MagicMock(rowcount=0))

        with (
            patch(
                "src.repositories.execution_history_repository.ExecutionHistoryRepository.delete_older_than",
                new=_history_delete,
            ),
            patch(
                "src.repositories.execution_logs_repository.ExecutionLogsRepository.delete_older_than",
                new_callable=AsyncMock,
                return_value=0,
            ),
            patch(
                "src.repositories.billing_repository.BillingRepository.delete_older_than",
                new=_billing_delete,
            ),
            patch(
                "src.repositories.hitl_repository.HITLApprovalRepository.delete_older_than",
                new=_hitl_delete,
            ),
            patch(
                "src.services.databricks.lakebase.housekeeping.DatabaseBackupRepository"
            ) as MockBackupRepo,
        ):
            MockBackupRepo.get_database_type.return_value = "postgres"

            result = await service.run_housekeeping("2025-01-01")

        assert result["success"] is True
        assert result["deleted"]["llm_usage_billing"] == 4
        assert result["deleted"]["hitl_approvals"] == 2
        # Both FK children must be cleared before the executionhistory delete
        assert call_order.index("billing") < call_order.index("history")
        assert call_order.index("hitl") < call_order.index("history")

    @pytest.mark.asyncio
    async def test_run_housekeeping_deletes_traces_by_job_id(
        self, service, mock_session
    ):
        """Regression: execution_trace links to executionhistory by BOTH run_id
        and job_id. Real data has run_id NULL with job_id set, so housekeeping
        MUST issue a DELETE on execution_trace filtered by job_id — otherwise
        those traces survive and the executionhistory delete fails the
        execution_trace.job_id FK.
        """
        executed_sql = []

        async def _capture(stmt, *args, **kwargs):
            executed_sql.append(str(stmt))
            return MagicMock(rowcount=0)

        mock_session.execute = AsyncMock(side_effect=_capture)

        with (
            patch(
                "src.repositories.execution_history_repository.ExecutionHistoryRepository.delete_older_than",
                new_callable=AsyncMock,
                return_value={"executionhistory": 0, "taskstatus": 0, "errortrace": 0},
            ),
            patch(
                "src.repositories.execution_logs_repository.ExecutionLogsRepository.delete_older_than",
                new_callable=AsyncMock,
                return_value=0,
            ),
            patch(
                "src.repositories.billing_repository.BillingRepository.delete_older_than",
                new_callable=AsyncMock,
                return_value=0,
            ),
            patch(
                "src.repositories.hitl_repository.HITLApprovalRepository.delete_older_than",
                new_callable=AsyncMock,
                return_value=0,
            ),
            patch(
                "src.services.databricks.lakebase.housekeeping.DatabaseBackupRepository"
            ) as MockBackupRepo,
        ):
            MockBackupRepo.get_database_type.return_value = "postgres"

            result = await service.run_housekeeping("2025-01-01")

        assert result["success"] is True
        # A DELETE against execution_trace keyed on job_id must have been issued
        trace_deletes = [s for s in executed_sql if "DELETE FROM execution_trace" in s]
        assert any(
            "job_id" in s for s in trace_deletes
        ), f"expected an execution_trace delete filtered by job_id, got: {trace_deletes}"

    @pytest.mark.asyncio
    async def test_run_housekeeping_purges_chat_history_and_knowledge(
        self, service, mock_session
    ):
        """Regression: housekeeping must also purge chat_history and
        knowledge_embeddings (both grew unbounded — chat_history was the largest
        table on disk). documentation_embeddings is intentionally NOT purged.
        """
        executed_sql = []

        async def _capture(stmt, *args, **kwargs):
            executed_sql.append(str(stmt))
            return MagicMock(rowcount=0)

        mock_session.execute = AsyncMock(side_effect=_capture)

        with (
            patch(
                "src.repositories.execution_history_repository.ExecutionHistoryRepository.delete_older_than",
                new_callable=AsyncMock,
                return_value={"executionhistory": 0, "taskstatus": 0, "errortrace": 0},
            ),
            patch(
                "src.repositories.execution_logs_repository.ExecutionLogsRepository.delete_older_than",
                new_callable=AsyncMock,
                return_value=0,
            ),
            patch(
                "src.repositories.billing_repository.BillingRepository.delete_older_than",
                new_callable=AsyncMock,
                return_value=0,
            ),
            patch(
                "src.repositories.hitl_repository.HITLApprovalRepository.delete_older_than",
                new_callable=AsyncMock,
                return_value=0,
            ),
            patch(
                "src.services.databricks.lakebase.housekeeping.DatabaseBackupRepository"
            ) as MockBackupRepo,
        ):
            MockBackupRepo.get_database_type.return_value = "postgres"

            result = await service.run_housekeeping("2025-01-01")

        assert result["success"] is True
        assert "chat_history" in result["deleted"]
        assert "knowledge_embeddings" in result["deleted"]
        assert any(
            "DELETE FROM chat_history" in s for s in executed_sql
        ), f"expected a chat_history delete, got: {executed_sql}"
        assert any(
            "DELETE FROM knowledge_embeddings" in s for s in executed_sql
        ), f"expected a knowledge_embeddings delete, got: {executed_sql}"
        # documentation_embeddings must NOT be touched (seeded built-in content)
        assert not any(
            "DELETE FROM documentation_embeddings" in s for s in executed_sql
        ), "documentation_embeddings must not be purged by housekeeping"

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "db_type,expect_pragma", [("sqlite", True), ("postgres", False)]
    )
    async def test_run_housekeeping_defers_foreign_keys_on_sqlite(
        self, service, mock_session, db_type, expect_pragma
    ):
        """The shared single SQLite connection (StaticPool) plus a long, ~1M-row
        purge lets a concurrent writer trip an immediate per-statement FK check.
        Housekeeping must issue PRAGMA defer_foreign_keys=ON on SQLite so FK
        constraints are validated once at commit, after children and parents are
        consistently removed. Must NOT run on PostgreSQL.
        """
        executed_sql = []

        async def _capture(stmt, *args, **kwargs):
            executed_sql.append(str(stmt))
            return MagicMock(rowcount=0)

        mock_session.execute = AsyncMock(side_effect=_capture)

        with (
            patch(
                "src.repositories.execution_history_repository.ExecutionHistoryRepository.delete_older_than",
                new_callable=AsyncMock,
                return_value={"executionhistory": 0, "taskstatus": 0, "errortrace": 0},
            ),
            patch(
                "src.repositories.execution_logs_repository.ExecutionLogsRepository.delete_older_than",
                new_callable=AsyncMock,
                return_value=0,
            ),
            patch(
                "src.repositories.billing_repository.BillingRepository.delete_older_than",
                new_callable=AsyncMock,
                return_value=0,
            ),
            patch(
                "src.repositories.hitl_repository.HITLApprovalRepository.delete_older_than",
                new_callable=AsyncMock,
                return_value=0,
            ),
            patch(
                "src.services.databricks.lakebase.housekeeping.DatabaseBackupRepository"
            ) as MockBackupRepo,
        ):
            MockBackupRepo.get_database_type.return_value = db_type

            result = await service.run_housekeeping("2025-01-01")

        assert result["success"] is True
        issued = any("defer_foreign_keys" in s.lower() for s in executed_sql)
        assert (
            issued is expect_pragma
        ), f"db_type={db_type}: expected defer_foreign_keys={expect_pragma}, got {issued}"
