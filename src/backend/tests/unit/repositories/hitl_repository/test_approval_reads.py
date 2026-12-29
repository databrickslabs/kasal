"""HITLApprovalRepository: construction, create and the read queries."""

import pytest

from src.models.hitl_approval import HITLApprovalStatus, HITLTimeoutAction
from src.repositories.hitl_repository import HITLApprovalRepository

from .support import MockCountResult, MockHITLApproval, MockResult


class TestHITLApprovalRepositoryInit:
    """Test cases for HITLApprovalRepository initialization."""

    def test_init_success(self, mock_async_session):
        """Test successful initialization with session."""
        repository = HITLApprovalRepository(session=mock_async_session)
        assert repository.session == mock_async_session

    def test_init_with_none_session(self):
        """Test initialization with None session."""
        repository = HITLApprovalRepository(session=None)
        assert repository.session is None


class TestHITLApprovalRepositoryCreate:
    """Test cases for create method."""

    @pytest.mark.asyncio
    async def test_create_success(
        self, hitl_approval_repository, mock_async_session, sample_approval
    ):
        """Test successful creation of HITL approval."""
        result = await hitl_approval_repository.create(sample_approval)

        assert result == sample_approval
        mock_async_session.add.assert_called_once_with(sample_approval)
        mock_async_session.flush.assert_called_once()
        mock_async_session.refresh.assert_called_once_with(sample_approval)

    @pytest.mark.asyncio
    async def test_create_without_session_raises_error(self, sample_approval):
        """Test create raises RuntimeError without session."""
        repository = HITLApprovalRepository(session=None)

        with pytest.raises(
            RuntimeError, match="HITLApprovalRepository requires a session"
        ):
            await repository.create(sample_approval)

    @pytest.mark.asyncio
    async def test_create_with_full_approval_data(
        self, hitl_approval_repository, mock_async_session
    ):
        """Test creation with complete approval data."""
        approval = MockHITLApproval(
            execution_id="exec-full",
            flow_id="flow-full",
            gate_node_id="gate-full",
            crew_sequence=3,
            gate_config={
                "message": "Full review required",
                "timeout_seconds": 7200,
                "timeout_action": HITLTimeoutAction.FAIL,
                "require_comment": True,
                "allowed_approvers": ["admin@example.com"],
            },
            previous_crew_name="Analysis Crew",
            previous_crew_output="Complete analysis...",
            flow_state_snapshot={"state": "paused", "completed_crews": 2},
            group_id="production-group",
        )

        result = await hitl_approval_repository.create(approval)

        assert result.execution_id == "exec-full"
        assert result.gate_config["timeout_seconds"] == 7200
        mock_async_session.add.assert_called_once()


class TestHITLApprovalRepositoryGetById:
    """Test cases for get_by_id method."""

    @pytest.mark.asyncio
    async def test_get_by_id_success(
        self, hitl_approval_repository, mock_async_session, sample_approval
    ):
        """Test successful retrieval by ID."""
        mock_result = MockResult([sample_approval])
        mock_async_session.execute.return_value = mock_result

        result = await hitl_approval_repository.get_by_id(1)

        assert result == sample_approval
        mock_async_session.execute.assert_called_once()

    @pytest.mark.asyncio
    async def test_get_by_id_not_found(
        self, hitl_approval_repository, mock_async_session
    ):
        """Test retrieval when ID not found."""
        mock_result = MockResult([])
        mock_async_session.execute.return_value = mock_result

        result = await hitl_approval_repository.get_by_id(999)

        assert result is None
        mock_async_session.execute.assert_called_once()

    @pytest.mark.asyncio
    async def test_get_by_id_with_group_filter(
        self, hitl_approval_repository, mock_async_session, sample_approval
    ):
        """Test retrieval with group_id filtering."""
        mock_result = MockResult([sample_approval])
        mock_async_session.execute.return_value = mock_result

        result = await hitl_approval_repository.get_by_id(1, group_id="test-group")

        assert result == sample_approval
        mock_async_session.execute.assert_called_once()

    @pytest.mark.asyncio
    async def test_get_by_id_with_wrong_group_returns_none(
        self, hitl_approval_repository, mock_async_session
    ):
        """Test retrieval with mismatched group_id returns None."""
        mock_result = MockResult([])
        mock_async_session.execute.return_value = mock_result

        result = await hitl_approval_repository.get_by_id(1, group_id="wrong-group")

        assert result is None

    @pytest.mark.asyncio
    async def test_get_by_id_without_session_raises_error(self):
        """Test get_by_id raises RuntimeError without session."""
        repository = HITLApprovalRepository(session=None)

        with pytest.raises(
            RuntimeError, match="HITLApprovalRepository requires a session"
        ):
            await repository.get_by_id(1)


class TestHITLApprovalRepositoryGetPendingForGroup:
    """Test cases for get_pending_for_group method."""

    @pytest.mark.asyncio
    async def test_get_pending_for_group_success(
        self, hitl_approval_repository, mock_async_session, sample_approvals
    ):
        """Test successful retrieval of pending approvals for group."""
        pending_approvals = [
            a for a in sample_approvals if a.status == HITLApprovalStatus.PENDING
        ]

        # First call returns count, second returns results
        mock_async_session.execute.side_effect = [
            MockCountResult(len(pending_approvals)),
            MockResult(pending_approvals),
        ]

        approvals, total = await hitl_approval_repository.get_pending_for_group(
            "test-group"
        )

        assert len(approvals) == len(pending_approvals)
        assert total == len(pending_approvals)
        assert mock_async_session.execute.call_count == 2

    @pytest.mark.asyncio
    async def test_get_pending_for_group_empty(
        self, hitl_approval_repository, mock_async_session
    ):
        """Test retrieval when no pending approvals exist."""
        mock_async_session.execute.side_effect = [MockCountResult(0), MockResult([])]

        approvals, total = await hitl_approval_repository.get_pending_for_group(
            "empty-group"
        )

        assert approvals == []
        assert total == 0

    @pytest.mark.asyncio
    async def test_get_pending_for_group_with_pagination(
        self, hitl_approval_repository, mock_async_session
    ):
        """Test pagination parameters are applied."""
        pending_approval = MockHITLApproval()
        mock_async_session.execute.side_effect = [
            MockCountResult(10),
            MockResult([pending_approval]),
        ]

        approvals, total = await hitl_approval_repository.get_pending_for_group(
            "test-group", limit=5, offset=5
        )

        assert len(approvals) == 1
        assert total == 10

    @pytest.mark.asyncio
    async def test_get_pending_for_group_without_session_raises_error(self):
        """Test get_pending_for_group raises RuntimeError without session."""
        repository = HITLApprovalRepository(session=None)

        with pytest.raises(
            RuntimeError, match="HITLApprovalRepository requires a session"
        ):
            await repository.get_pending_for_group("test-group")


class TestHITLApprovalRepositoryGetAllForExecution:
    """Test cases for get_all_for_execution method."""

    @pytest.mark.asyncio
    async def test_get_all_for_execution_success(
        self, hitl_approval_repository, mock_async_session
    ):
        """Test successful retrieval of all approvals for execution."""
        approvals = [
            MockHITLApproval(id=1, execution_id="exec-1", crew_sequence=1),
            MockHITLApproval(id=2, execution_id="exec-1", crew_sequence=2),
        ]
        mock_result = MockResult(approvals)
        mock_async_session.execute.return_value = mock_result

        result = await hitl_approval_repository.get_all_for_execution("exec-1")

        assert len(result) == 2
        assert all(a.execution_id == "exec-1" for a in result)

    @pytest.mark.asyncio
    async def test_get_all_for_execution_empty(
        self, hitl_approval_repository, mock_async_session
    ):
        """Test retrieval when no approvals exist for execution."""
        mock_result = MockResult([])
        mock_async_session.execute.return_value = mock_result

        result = await hitl_approval_repository.get_all_for_execution(
            "exec-nonexistent"
        )

        assert result == []

    @pytest.mark.asyncio
    async def test_get_all_for_execution_with_group_filter(
        self, hitl_approval_repository, mock_async_session
    ):
        """Test retrieval with group_id filtering."""
        approval = MockHITLApproval(group_id="specific-group")
        mock_result = MockResult([approval])
        mock_async_session.execute.return_value = mock_result

        result = await hitl_approval_repository.get_all_for_execution(
            "exec-123", group_id="specific-group"
        )

        assert len(result) == 1
        assert result[0].group_id == "specific-group"

    @pytest.mark.asyncio
    async def test_get_all_for_execution_ordered_by_sequence(
        self, hitl_approval_repository, mock_async_session
    ):
        """Test results are ordered by crew_sequence."""
        approvals = [
            MockHITLApproval(id=1, crew_sequence=1),
            MockHITLApproval(id=2, crew_sequence=2),
            MockHITLApproval(id=3, crew_sequence=3),
        ]
        mock_result = MockResult(approvals)
        mock_async_session.execute.return_value = mock_result

        result = await hitl_approval_repository.get_all_for_execution("exec-1")

        assert result[0].crew_sequence == 1
        assert result[1].crew_sequence == 2
        assert result[2].crew_sequence == 3

    @pytest.mark.asyncio
    async def test_get_all_for_execution_without_session_raises_error(self):
        """Test get_all_for_execution raises RuntimeError without session."""
        repository = HITLApprovalRepository(session=None)

        with pytest.raises(
            RuntimeError, match="HITLApprovalRepository requires a session"
        ):
            await repository.get_all_for_execution("exec-1")
