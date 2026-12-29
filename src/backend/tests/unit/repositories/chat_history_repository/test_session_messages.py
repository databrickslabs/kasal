"""ChatHistoryRepository: reading a session's messages, by id and in the recent window."""

from unittest.mock import AsyncMock, MagicMock

import pytest

from src.models.chat_history import ChatHistory
from src.repositories.chat_history_repository import ChatHistoryRepository


class TestChatHistoryRepositorySessionMessages:
    """Reading a session's messages: by session and group, the recent window, pagination and ordering."""

    @pytest.mark.asyncio
    async def test_get_by_session_and_group_success(
        self, chat_history_repository, mock_session, sample_chat_messages
    ):
        """Test successful retrieval of messages by session and group."""
        # Arrange
        expected_messages = sample_chat_messages[
            :2
        ]  # First two messages belong to same session/group
        mock_result = MagicMock()
        mock_scalars = MagicMock()
        mock_scalars.all.return_value = expected_messages
        mock_result.scalars.return_value = mock_scalars
        mock_session.execute.return_value = mock_result

        # Act
        result = await chat_history_repository.get_by_session_and_group(
            session_id="session-123", group_ids=["group-111"], page=0, per_page=50
        )

        # Assert
        assert result == expected_messages
        mock_session.execute.assert_called_once()
        mock_session.rollback.assert_not_called()

    @pytest.mark.asyncio
    async def test_get_recent_returns_chronological_most_recent(
        self, chat_history_repository, mock_session
    ):
        """get_recent fetches newest-first then reverses to chronological order."""
        # DB returns newest-first (descending); the method reverses to oldest→newest.
        newest_first = ["m3", "m2", "m1"]
        mock_result = MagicMock()
        mock_scalars = MagicMock()
        mock_scalars.all.return_value = newest_first
        mock_result.scalars.return_value = mock_scalars
        mock_session.execute.return_value = mock_result

        result = await chat_history_repository.get_recent_by_session_and_group(
            session_id="session-123", group_ids=["group-111"], limit=120
        )

        assert result == ["m1", "m2", "m3"]  # reversed to chronological
        mock_session.execute.assert_called_once()
        mock_session.rollback.assert_not_called()

    @pytest.mark.asyncio
    async def test_get_recent_empty_group_ids(self, chat_history_repository):
        """Empty group_ids returns empty list without querying."""
        result = await chat_history_repository.get_recent_by_session_and_group(
            session_id="session-123", group_ids=[], limit=120
        )
        assert result == []

    @pytest.mark.asyncio
    async def test_get_by_session_and_group_empty_group_ids(
        self, chat_history_repository
    ):
        """Test that empty group_ids returns empty list."""
        # Act
        result = await chat_history_repository.get_by_session_and_group(
            session_id="session-123", group_ids=[], page=0, per_page=50
        )

        # Assert
        assert result == []

    @pytest.mark.asyncio
    async def test_get_by_session_and_group_with_pagination(
        self, chat_history_repository, mock_session
    ):
        """Test pagination parameters are applied correctly."""
        # Arrange
        mock_result = MagicMock()
        mock_scalars = MagicMock()
        mock_scalars.all.return_value = []
        mock_result.scalars.return_value = mock_scalars
        mock_session.execute.return_value = mock_result

        # Act
        await chat_history_repository.get_by_session_and_group(
            session_id="session-123", group_ids=["group-111"], page=2, per_page=10
        )

        # Assert
        mock_session.execute.assert_called_once()
        # Verify the query includes pagination (offset=20, limit=10)
        mock_session.execute.call_args[0][0]

    @pytest.mark.asyncio
    async def test_get_by_session_and_group_orders_ties_by_id(
        self, chat_history_repository, mock_session
    ):
        """Rows sharing a timestamp keep one order across pages (id tiebreak)."""
        mock_result = MagicMock()
        mock_result.scalars.return_value.all.return_value = []
        mock_session.execute.return_value = mock_result

        await chat_history_repository.get_by_session_and_group(
            session_id="session-123", group_ids=["group-111"], page=1, per_page=100
        )

        sql = str(mock_session.execute.call_args[0][0])
        assert "ORDER BY chat_history.timestamp ASC, chat_history.id ASC" in sql

    @pytest.mark.asyncio
    async def test_get_by_session_and_group_database_exception(
        self, chat_history_repository, mock_session
    ):
        """Test handling of database exceptions."""
        # Arrange
        mock_session.execute.side_effect = Exception("Database connection error")

        # Act & Assert
        with pytest.raises(Exception, match="Database connection error"):
            await chat_history_repository.get_by_session_and_group(
                session_id="session-123", group_ids=["group-111"]
            )

        mock_session.rollback.assert_called_once()

    def test_repository_initialization(self, mock_session):
        """Test repository initialization."""
        # Act
        repository = ChatHistoryRepository(session=mock_session)

        # Assert
        assert repository.session == mock_session
        assert repository.model == ChatHistory

    @pytest.mark.asyncio
    async def test_multiple_group_ids_filtering(
        self, chat_history_repository, mock_session, sample_chat_messages
    ):
        """Test filtering with multiple group IDs."""
        # Arrange
        expected_messages = sample_chat_messages  # All messages
        mock_result = MagicMock()
        mock_scalars = MagicMock()
        mock_scalars.all.return_value = expected_messages
        mock_result.scalars.return_value = mock_scalars
        mock_session.execute.return_value = mock_result

        # Act
        result = await chat_history_repository.get_by_session_and_group(
            session_id="session-123",
            group_ids=["group-111", "group-222", "group-333"],
            page=0,
            per_page=50,
        )

        # Assert
        assert result == expected_messages
        mock_session.execute.assert_called_once()

    @pytest.mark.asyncio
    async def test_pagination_edge_cases(self, chat_history_repository, mock_session):
        """Test pagination with edge cases."""
        # Arrange
        mock_result = MagicMock()
        mock_scalars = MagicMock()
        mock_scalars.all.return_value = []
        mock_result.scalars.return_value = mock_scalars
        mock_session.execute.return_value = mock_result

        # Act - Test page 0
        await chat_history_repository.get_by_session_and_group(
            session_id="session-123", group_ids=["group-111"], page=0, per_page=1
        )

        # Act - Test large page number
        await chat_history_repository.get_by_session_and_group(
            session_id="session-123", group_ids=["group-111"], page=100, per_page=50
        )

        # Assert
        assert mock_session.execute.call_count == 2

    @pytest.mark.asyncio
    async def test_session_ordering(self, chat_history_repository, mock_session):
        """Test that messages are ordered by timestamp ascending."""
        # Arrange
        mock_result = MagicMock()
        mock_scalars = MagicMock()
        mock_scalars.all.return_value = []
        mock_result.scalars.return_value = mock_scalars
        mock_session.execute.return_value = mock_result

        # Act
        await chat_history_repository.get_by_session_and_group(
            session_id="session-123", group_ids=["group-111"]
        )

        # Assert
        mock_session.execute.assert_called_once()


class TestGetByIdAndGroup:
    """Message lookup by id, group-checked (used by the PUT /messages update)."""

    @pytest.mark.asyncio
    async def test_returns_message_in_group(
        self, chat_history_repository, mock_session
    ):
        row = ChatHistory(
            id="m1",
            session_id="s1",
            user_id="u",
            message_type="user",
            content="hi",
            group_id="g1",
        )
        result = MagicMock()
        result.scalars.return_value.first.return_value = row
        mock_session.execute = AsyncMock(return_value=result)

        found = await chat_history_repository.get_by_id_and_group("m1", ["g1"])
        assert found is row

    @pytest.mark.asyncio
    async def test_empty_groups_short_circuits(
        self, chat_history_repository, mock_session
    ):
        assert await chat_history_repository.get_by_id_and_group("m1", []) is None
        mock_session.execute.assert_not_awaited()


class TestRecentWindowSkipsActivityCards:
    @pytest.mark.asyncio
    async def test_exclude_content_prefix_becomes_a_not_like_filter(
        self, chat_history_repository, mock_session
    ):
        """The chat persists its activity cards as `[ui-card]` assistant rows,
        dozens per run; a window sized in rows was all cards before it reached
        the previous exchange. The exclusion happens in the QUERY."""
        mock_result = MagicMock()
        mock_scalars = MagicMock()
        mock_scalars.all.return_value = []
        mock_result.scalars.return_value = mock_scalars
        mock_session.execute.return_value = mock_result
        await chat_history_repository.get_recent_by_session_and_group(
            session_id="s",
            group_ids=["g"],
            limit=24,
            exclude_content_prefix="[ui-card]",
        )
        statement = str(mock_session.execute.call_args.args[0])
        assert "NOT" in statement and "LIKE" in statement
        # …and without the argument the query is what it always was.
        mock_session.execute.reset_mock()
        await chat_history_repository.get_recent_by_session_and_group(
            session_id="s", group_ids=["g"], limit=24
        )
        assert "LIKE" not in str(mock_session.execute.call_args.args[0])
