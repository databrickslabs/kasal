"""ExecutionLogsService: construction, create, read, count and delete."""

from datetime import datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

from src.schemas.execution_logs import ExecutionLogResponse
from src.services.execution.logs.writer import ExecutionLogsService
from src.utils.user_context import GroupContext

from .support import HIST_REPO_PATCH, make_group_context, make_log


class TestExecutionLogsServiceInit:
    """Tests for __init__ wiring."""

    @patch("src.services.execution.logs.writer.ExecutionLogsRepository")
    def test_init_creates_repository(self, mock_repo_cls):
        mock_session = AsyncMock()
        service = ExecutionLogsService(mock_session)

        assert service.session is mock_session
        mock_repo_cls.assert_called_once_with(mock_session)
        assert service.repository is mock_repo_cls.return_value


class TestCreateExecutionLog:
    """Tests for ExecutionLogsService.create_execution_log."""

    @pytest.fixture(autouse=True)
    def _setup(self):
        self.mock_session = AsyncMock()
        with patch(
            "src.services.execution.logs.writer.ExecutionLogsRepository"
        ) as repo_cls:
            self.mock_repo = repo_cls.return_value
            self.mock_repo.create_log = AsyncMock(return_value=SimpleNamespace(id=1))
            self.service = ExecutionLogsService(self.mock_session)

    @pytest.mark.asyncio
    async def test_create_success_without_group(self):
        result = await self.service.create_execution_log("exec-1", "hello")

        assert result is True
        self.mock_repo.create_log.assert_awaited_once()
        call_kwargs = self.mock_repo.create_log.call_args.kwargs
        assert call_kwargs["execution_id"] == "exec-1"
        assert call_kwargs["content"] == "hello"
        assert call_kwargs["group_id"] is None
        assert call_kwargs["group_email"] is None

    @pytest.mark.asyncio
    async def test_create_success_with_group_context(self):
        gc = make_group_context()
        result = await self.service.create_execution_log(
            "exec-2", "msg", group_context=gc
        )

        assert result is True
        call_kwargs = self.mock_repo.create_log.call_args.kwargs
        assert call_kwargs["group_id"] == "group-abc"
        assert call_kwargs["group_email"] == "user@example.com"

    @pytest.mark.asyncio
    async def test_create_success_with_explicit_timestamp(self):
        ts = datetime(2025, 6, 1, 12, 0, 0)
        await self.service.create_execution_log("exec-3", "msg", timestamp=ts)

        call_kwargs = self.mock_repo.create_log.call_args.kwargs
        assert call_kwargs["timestamp"] == ts

    @pytest.mark.asyncio
    async def test_create_uses_now_when_no_timestamp(self):
        await self.service.create_execution_log("exec-4", "msg", timestamp=None)

        call_kwargs = self.mock_repo.create_log.call_args.kwargs
        # Should be a datetime that was just created (not None)
        assert isinstance(call_kwargs["timestamp"], datetime)

    @pytest.mark.asyncio
    async def test_create_returns_false_on_exception(self):
        self.mock_repo.create_log.side_effect = RuntimeError("db down")
        result = await self.service.create_execution_log("exec-err", "oops")

        assert result is False

    @pytest.mark.asyncio
    async def test_create_returns_false_on_generic_exception(self):
        self.mock_repo.create_log.side_effect = Exception("unexpected")
        result = await self.service.create_execution_log("exec-x", "bad")

        assert result is False


class TestGetExecutionLogs:
    """Tests for ExecutionLogsService.get_execution_logs."""

    @pytest.fixture(autouse=True)
    def _setup(self):
        self.mock_session = AsyncMock()
        with patch(
            "src.services.execution.logs.writer.ExecutionLogsRepository"
        ) as repo_cls:
            self.mock_repo = repo_cls.return_value
            self.mock_repo.get_logs_by_execution_id = AsyncMock(return_value=[])
            self.service = ExecutionLogsService(self.mock_session)

    @pytest.mark.asyncio
    async def test_returns_empty_list_when_no_logs(self):
        result = await self.service.get_execution_logs("exec-1")

        assert result == []
        self.mock_repo.get_logs_by_execution_id.assert_awaited_once_with(
            execution_id="exec-1", limit=1000, offset=0
        )

    @pytest.mark.asyncio
    async def test_returns_mapped_responses(self):
        logs = [
            make_log("first", datetime(2024, 1, 1, 0, 0, 0)),
            make_log("second", datetime(2024, 1, 2, 0, 0, 0)),
        ]
        self.mock_repo.get_logs_by_execution_id.return_value = logs

        result = await self.service.get_execution_logs("exec-1")

        assert len(result) == 2
        assert isinstance(result[0], ExecutionLogResponse)
        assert result[0].content == "first"
        assert result[0].timestamp == "2024-01-01T00:00:00"
        assert result[1].content == "second"
        assert result[1].timestamp == "2024-01-02T00:00:00"

    @pytest.mark.asyncio
    async def test_custom_limit_and_offset(self):
        self.mock_repo.get_logs_by_execution_id.return_value = []

        await self.service.get_execution_logs("exec-1", limit=50, offset=10)

        self.mock_repo.get_logs_by_execution_id.assert_awaited_once_with(
            execution_id="exec-1", limit=50, offset=10
        )


class TestGetExecutionLogsByGroup:
    """Tests for ExecutionLogsService.get_execution_logs_by_group."""

    @pytest.fixture(autouse=True)
    def _setup(self):
        self.mock_session = AsyncMock()
        with patch(
            "src.services.execution.logs.writer.ExecutionLogsRepository"
        ) as repo_cls:
            self.mock_repo = repo_cls.return_value
            self.mock_repo.get_logs_by_execution_id = AsyncMock(return_value=[])
            self.service = ExecutionLogsService(self.mock_session)

    @pytest.mark.asyncio
    async def test_returns_empty_when_execution_not_found(self):
        gc = make_group_context()
        with patch(HIST_REPO_PATCH) as hist_cls:
            hist_cls.return_value.get_execution_by_job_id = AsyncMock(return_value=None)
            result = await self.service.get_execution_logs_by_group("exec-1", gc)

        assert result == []
        self.mock_repo.get_logs_by_execution_id.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_returns_empty_when_no_primary_group_id(self):
        gc = GroupContext(
            group_ids=[], group_email="u@example.com", email_domain="example.com"
        )
        execution_mock = SimpleNamespace(id=1, job_id="exec-1")
        with patch(HIST_REPO_PATCH) as hist_cls:
            hist_cls.return_value.get_execution_by_job_id = AsyncMock(
                return_value=execution_mock
            )
            result = await self.service.get_execution_logs_by_group("exec-1", gc)

        assert result == []

    @pytest.mark.asyncio
    async def test_returns_logs_with_valid_group_context(self):
        gc = make_group_context(group_ids=["grp-1", "grp-2"])
        execution_mock = SimpleNamespace(id=1, job_id="exec-1")
        logs = [make_log("line1"), make_log("line2")]
        self.mock_repo.get_logs_by_execution_id.return_value = logs

        with patch(HIST_REPO_PATCH) as hist_cls:
            hist_cls.return_value.get_execution_by_job_id = AsyncMock(
                return_value=execution_mock
            )
            result = await self.service.get_execution_logs_by_group("exec-1", gc)

        assert len(result) == 2
        assert isinstance(result[0], ExecutionLogResponse)
        self.mock_repo.get_logs_by_execution_id.assert_awaited_once_with(
            execution_id="exec-1",
            limit=1000,
            offset=0,
            newest_first=True,
            group_ids=["grp-1", "grp-2"],
        )

    @pytest.mark.asyncio
    async def test_custom_limit_and_offset(self):
        gc = make_group_context()
        execution_mock = SimpleNamespace(id=1, job_id="exec-1")
        self.mock_repo.get_logs_by_execution_id.return_value = []

        with patch(HIST_REPO_PATCH) as hist_cls:
            hist_cls.return_value.get_execution_by_job_id = AsyncMock(
                return_value=execution_mock
            )
            await self.service.get_execution_logs_by_group(
                "exec-1", gc, limit=25, offset=5
            )

        call_kwargs = self.mock_repo.get_logs_by_execution_id.call_args.kwargs
        assert call_kwargs["limit"] == 25
        assert call_kwargs["offset"] == 5

    @pytest.mark.asyncio
    async def test_group_ids_derived_from_context(self):
        """Verify that group_ids passed to execution history repo come from context."""
        gc = make_group_context(group_ids=["grp-x", "grp-y"])
        with patch(HIST_REPO_PATCH) as hist_cls:
            hist_cls.return_value.get_execution_by_job_id = AsyncMock(return_value=None)
            await self.service.get_execution_logs_by_group("exec-1", gc)

        hist_cls.return_value.get_execution_by_job_id.assert_awaited_once_with(
            "exec-1", group_ids=["grp-x", "grp-y"]
        )

    @pytest.mark.asyncio
    async def test_group_ids_none_when_no_primary_group(self):
        """When primary_group_id is falsy, group_ids should be None for the query."""
        gc = GroupContext(
            group_ids=None, group_email="u@example.com", email_domain="example.com"
        )
        with patch(HIST_REPO_PATCH) as hist_cls:
            hist_cls.return_value.get_execution_by_job_id = AsyncMock(return_value=None)
            await self.service.get_execution_logs_by_group("exec-1", gc)

        hist_cls.return_value.get_execution_by_job_id.assert_awaited_once_with(
            "exec-1", group_ids=None
        )

    @pytest.mark.asyncio
    async def test_returns_correct_timestamps_in_response(self):
        """Verify timestamps are correctly serialized to ISO format."""
        gc = make_group_context()
        execution_mock = SimpleNamespace(id=1, job_id="exec-1")
        ts = datetime(2024, 3, 15, 8, 30, 45)
        self.mock_repo.get_logs_by_execution_id.return_value = [make_log("ts test", ts)]

        with patch(HIST_REPO_PATCH) as hist_cls:
            hist_cls.return_value.get_execution_by_job_id = AsyncMock(
                return_value=execution_mock
            )
            result = await self.service.get_execution_logs_by_group("exec-1", gc)

        assert result[0].timestamp == "2024-03-15T08:30:45"


class TestCountLogs:
    """Tests for ExecutionLogsService.count_logs."""

    @pytest.fixture(autouse=True)
    def _setup(self):
        self.mock_session = AsyncMock()
        with patch(
            "src.services.execution.logs.writer.ExecutionLogsRepository"
        ) as repo_cls:
            self.mock_repo = repo_cls.return_value
            self.mock_repo.count_by_execution_id = AsyncMock(return_value=42)
            self.service = ExecutionLogsService(self.mock_session)

    @pytest.mark.asyncio
    async def test_count_delegates_to_repository(self):
        result = await self.service.count_logs("exec-1")

        assert result == 42
        self.mock_repo.count_by_execution_id.assert_awaited_once_with("exec-1")


class TestDeleteLogs:
    """Tests for deletion methods."""

    @pytest.fixture(autouse=True)
    def _setup(self):
        self.mock_session = AsyncMock()
        with patch(
            "src.services.execution.logs.writer.ExecutionLogsRepository"
        ) as repo_cls:
            self.mock_repo = repo_cls.return_value
            self.mock_repo.delete_by_execution_id = AsyncMock(return_value=5)
            self.mock_repo.delete_all = AsyncMock(return_value=100)
            self.service = ExecutionLogsService(self.mock_session)

    @pytest.mark.asyncio
    async def test_delete_logs_delegates_to_repository(self):
        result = await self.service.delete_logs("exec-1")

        assert result == 5
        self.mock_repo.delete_by_execution_id.assert_awaited_once_with("exec-1")

    @pytest.mark.asyncio
    async def test_delete_by_execution_id_is_alias_for_delete_logs(self):
        result = await self.service.delete_by_execution_id("exec-2")

        assert result == 5
        self.mock_repo.delete_by_execution_id.assert_awaited_once_with("exec-2")

    @pytest.mark.asyncio
    async def test_delete_all_logs_delegates_to_repository(self):
        result = await self.service.delete_all_logs()

        assert result == 100
        self.mock_repo.delete_all.assert_awaited_once()
