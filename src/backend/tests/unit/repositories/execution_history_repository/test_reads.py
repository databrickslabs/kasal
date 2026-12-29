"""ExecutionHistoryRepository: construction, listing and lookups (group-scoped)."""

from unittest.mock import AsyncMock, MagicMock

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from src.repositories.execution_history_repository import ExecutionHistoryRepository


class TestExecutionHistoryRepositoryInit:
    """Tests for repository initialization."""

    def test_init_with_session(self):
        """Test initialization with session."""
        mock_session = MagicMock(spec=AsyncSession)
        repo = ExecutionHistoryRepository(mock_session)
        assert repo.session == mock_session

    def test_init_stores_session(self):
        """Test that session is stored correctly."""
        mock_session = MagicMock(spec=AsyncSession)
        repo = ExecutionHistoryRepository(mock_session)
        assert repo.session is mock_session


class TestGetExecutionHistory:
    """Tests for get_execution_history method."""

    @pytest.fixture
    def mock_session(self):
        """Create mock async session."""
        session = MagicMock(spec=AsyncSession)
        session.execute = AsyncMock()
        return session

    @pytest.fixture
    def repository(self, mock_session):
        """Create repository with mock session."""
        return ExecutionHistoryRepository(mock_session)

    @pytest.mark.asyncio
    async def test_get_execution_history_with_group_filtering(
        self, repository, mock_session
    ):
        """Test getting execution history with group filtering."""
        mock_executions = [
            MagicMock(id=1, job_id="job-1", group_id="group-1"),
            MagicMock(id=2, job_id="job-2", group_id="group-1"),
        ]

        # Mock count result
        mock_count_result = MagicMock()
        mock_count_result.scalar.return_value = 2

        # Mock executions result
        mock_exec_result = MagicMock()
        mock_exec_result.scalars.return_value.all.return_value = mock_executions

        mock_session.execute = AsyncMock(
            side_effect=[mock_count_result, mock_exec_result]
        )

        runs, total = await repository.get_execution_history(
            limit=50, offset=0, group_ids=["group-1"], full=True
        )

        assert len(runs) == 2
        assert total == 2
        assert mock_session.execute.call_count == 2

    @pytest.mark.asyncio
    async def test_get_execution_history_without_groups_is_denied(
        self, repository, mock_session
    ):
        """No group scope returns nothing and never queries (audit V2)."""
        mock_session.execute = AsyncMock()

        runs, total = await repository.get_execution_history(
            limit=50, offset=0, full=True
        )

        assert runs == [] and total == 0
        mock_session.execute.assert_not_called()

    @pytest.mark.asyncio
    async def test_get_execution_history_pagination(self, repository, mock_session):
        """Test pagination in get_execution_history."""
        mock_executions = [MagicMock(id=3, job_id="job-3")]

        mock_count_result = MagicMock()
        mock_count_result.scalar.return_value = 10

        mock_exec_result = MagicMock()
        mock_exec_result.scalars.return_value.all.return_value = mock_executions

        mock_session.execute = AsyncMock(
            side_effect=[mock_count_result, mock_exec_result]
        )

        runs, total = await repository.get_execution_history(
            limit=1, offset=2, group_ids=["group-1"], full=True
        )

        assert len(runs) == 1
        assert total == 10

    @pytest.mark.asyncio
    async def test_get_execution_history_no_session_raises(self):
        """Test that missing session raises RuntimeError."""
        repo = ExecutionHistoryRepository(None)

        with pytest.raises(RuntimeError, match="requires a session"):
            await repo.get_execution_history()

    @pytest.mark.asyncio
    async def test_get_execution_history_empty_group_ids(
        self, repository, mock_session
    ):
        """An empty group list is no access, not "all tenants" (audit V2)."""
        mock_session.execute = AsyncMock()

        runs, total = await repository.get_execution_history(group_ids=[], full=True)

        assert runs == [] and total == 0
        mock_session.execute.assert_not_called()

    @pytest.mark.asyncio
    async def test_get_execution_by_id_found(self, repository, mock_session):
        """Test getting execution by ID when found."""
        mock_execution = MagicMock(id=1, job_id="job-1")
        mock_result = MagicMock()
        mock_result.scalars.return_value.first.return_value = mock_execution
        mock_session.execute = AsyncMock(return_value=mock_result)

        result = await repository.get_execution_by_id(1)

        assert result == mock_execution
        assert result.id == 1

    @pytest.mark.asyncio
    async def test_get_execution_by_id_not_found(self, repository, mock_session):
        """Test getting execution by ID when not found."""
        mock_result = MagicMock()
        mock_result.scalars.return_value.first.return_value = None
        mock_session.execute = AsyncMock(return_value=mock_result)

        result = await repository.get_execution_by_id(999)

        assert result is None

    @pytest.mark.asyncio
    async def test_get_execution_by_id_with_group_filter(
        self, repository, mock_session
    ):
        """Test getting execution by ID with group filtering."""
        mock_execution = MagicMock(id=1, job_id="job-1", group_id="group-1")
        mock_result = MagicMock()
        mock_result.scalars.return_value.first.return_value = mock_execution
        mock_session.execute = AsyncMock(return_value=mock_result)

        result = await repository.get_execution_by_id(1, group_ids=["group-1"])

        assert result == mock_execution

    @pytest.mark.asyncio
    async def test_get_execution_by_id_no_session(self):
        """Test that missing session raises RuntimeError."""
        repo = ExecutionHistoryRepository(None)

        with pytest.raises(RuntimeError, match="requires a session"):
            await repo.get_execution_by_id(1)


class TestGetExecutionByJobId:
    """Tests for get_execution_by_job_id method."""

    @pytest.fixture
    def mock_session(self):
        """Create mock async session."""
        session = MagicMock(spec=AsyncSession)
        session.execute = AsyncMock()
        return session

    @pytest.fixture
    def repository(self, mock_session):
        """Create repository with mock session."""
        return ExecutionHistoryRepository(mock_session)

    @pytest.mark.asyncio
    async def test_get_execution_by_job_id_found(self, repository, mock_session):
        """Test getting execution by job_id when found."""
        mock_execution = MagicMock(id=1, job_id="job-123")
        mock_result = MagicMock()
        mock_result.scalars.return_value.first.return_value = mock_execution
        mock_session.execute = AsyncMock(return_value=mock_result)

        result = await repository.get_execution_by_job_id("job-123")

        assert result == mock_execution
        assert result.job_id == "job-123"

    @pytest.mark.asyncio
    async def test_get_execution_by_job_id_with_group_filter(
        self, repository, mock_session
    ):
        """Test getting execution by job_id with group filtering."""
        mock_execution = MagicMock(id=1, job_id="job-123", group_id="group-1")
        mock_result = MagicMock()
        mock_result.scalars.return_value.first.return_value = mock_execution
        mock_session.execute = AsyncMock(return_value=mock_result)

        result = await repository.get_execution_by_job_id(
            "job-123", group_ids=["group-1"]
        )

        assert result == mock_execution

    @pytest.mark.asyncio
    async def test_get_execution_summary_excludes_blob_columns(
        self, repository, mock_session
    ):
        """Perf regression (W2.2): the polling-path summary lookup must select
        only scalar columns — never the result/inputs/partial_results/
        checkpoint_data JSON blobs the full-row variant drags per poll."""
        mock_row = MagicMock(
            id=1, job_id="job-123", group_id="group-1", status="RUNNING"
        )
        mock_result = MagicMock()
        mock_result.first.return_value = mock_row
        mock_session.execute = AsyncMock(return_value=mock_result)

        result = await repository.get_execution_summary_by_job_id(
            "job-123", group_ids=["group-1"]
        )

        assert result == mock_row
        stmt = mock_session.execute.call_args[0][0]
        selected = str(stmt).upper().split(" FROM ", 1)[0]
        assert "STATUS" in selected and "RUN_NAME" in selected
        for blob in ("RESULT", "INPUTS", "PARTIAL_RESULTS", "CHECKPOINT_DATA"):
            assert blob not in selected


class TestFindById:
    """Tests for find_by_id method."""

    @pytest.fixture
    def mock_session(self):
        """Create mock async session."""
        session = MagicMock(spec=AsyncSession)
        session.execute = AsyncMock()
        return session

    @pytest.fixture
    def repository(self, mock_session):
        """Create repository with mock session."""
        return ExecutionHistoryRepository(mock_session)

    @pytest.mark.asyncio
    async def test_find_by_id_found(self, repository, mock_session):
        """Test finding execution by ID."""
        mock_execution = MagicMock(id=1)
        mock_result = MagicMock()
        mock_result.scalars.return_value.first.return_value = mock_execution
        mock_session.execute = AsyncMock(return_value=mock_result)

        result = await repository.find_by_id(1)

        assert result == mock_execution


class TestCheckExecutionExists:
    """Tests for check_execution_exists method."""

    @pytest.fixture
    def mock_session(self):
        """Create mock async session."""
        session = MagicMock(spec=AsyncSession)
        session.execute = AsyncMock()
        return session

    @pytest.fixture
    def repository(self, mock_session):
        """Create repository with mock session."""
        return ExecutionHistoryRepository(mock_session)

    @pytest.mark.asyncio
    async def test_check_execution_exists_true(self, repository, mock_session):
        """Test checking when execution exists."""
        mock_result = MagicMock()
        mock_result.scalar.return_value = 1
        mock_session.execute = AsyncMock(return_value=mock_result)

        result = await repository.check_execution_exists(1)

        assert result is True

    @pytest.mark.asyncio
    async def test_check_execution_exists_false(self, repository, mock_session):
        """Test checking when execution does not exist."""
        mock_result = MagicMock()
        mock_result.scalar.return_value = 0
        mock_session.execute = AsyncMock(return_value=mock_result)

        result = await repository.check_execution_exists(999)

        assert result is False

    @pytest.mark.asyncio
    async def test_check_execution_exists_applies_group_filter(
        self, repository, mock_session
    ):
        """With group_ids the existence query filters by group_id (tenant isolation)."""
        mock_result = MagicMock()
        mock_result.scalar.return_value = 0
        mock_session.execute = AsyncMock(return_value=mock_result)

        result = await repository.check_execution_exists(1, group_ids=["group-1"])

        assert result is False
        stmt = mock_session.execute.call_args.args[0]
        assert "group_id" in str(stmt), "existence check must be scoped by group_id"

    @pytest.mark.asyncio
    async def test_check_execution_exists_no_group_filter_when_none(
        self, repository, mock_session
    ):
        """Without group_ids the query is unfiltered (system/back-compat path)."""
        mock_result = MagicMock()
        mock_result.scalar.return_value = 1
        mock_session.execute = AsyncMock(return_value=mock_result)

        result = await repository.check_execution_exists(1)

        assert result is True
        stmt = mock_session.execute.call_args.args[0]
        assert "group_id" not in str(stmt)
