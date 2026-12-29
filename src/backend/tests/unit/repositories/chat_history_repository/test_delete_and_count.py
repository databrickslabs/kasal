"""ChatHistoryRepository: deleting a session and counting its messages."""

from unittest.mock import MagicMock, patch

import pytest


class TestChatHistoryRepositoryDeleteAndCount:
    """Deleting a session and counting its messages."""

    @pytest.mark.asyncio
    async def test_delete_session_success(self, chat_history_repository, mock_session):
        """Test successful session deletion via a single bulk DELETE."""
        # Arrange
        mock_result = MagicMock()
        mock_result.rowcount = 2
        mock_session.execute.return_value = mock_result

        # Act
        result = await chat_history_repository.delete_session(
            session_id="session-123", group_ids=["group-111"]
        )

        # Assert — one bulk DELETE statement, never per-row ORM deletes
        assert result is True
        mock_session.execute.assert_called_once()
        mock_session.delete.assert_not_called()
        mock_session.flush.assert_called_once()

    @pytest.mark.asyncio
    async def test_delete_session_removes_all_pages(
        self, chat_history_repository, mock_session
    ):
        """Regression: sessions longer than one page (50) must be fully deleted.

        The old implementation loaded get_by_session_and_group (per_page=50)
        and deleted row-by-row, silently orphaning messages 51+. The bulk
        DELETE must not page-limit: no get_by_session_and_group call, and the
        emitted statement is a DELETE with no LIMIT.
        """
        # Arrange
        mock_result = MagicMock()
        mock_result.rowcount = 137  # more than one page of messages
        mock_session.execute.return_value = mock_result

        with patch.object(
            chat_history_repository, "get_by_session_and_group"
        ) as mock_get:
            # Act
            result = await chat_history_repository.delete_session(
                session_id="session-123", group_ids=["group-111"]
            )

        # Assert
        assert result is True
        mock_get.assert_not_called()
        stmt = mock_session.execute.call_args[0][0]
        sql = str(stmt).upper()
        assert sql.startswith("DELETE")
        assert "LIMIT" not in sql
        assert "SESSION_ID" in sql and "GROUP_ID" in sql

    @pytest.mark.asyncio
    async def test_delete_session_no_messages_found(
        self, chat_history_repository, mock_session
    ):
        """Test session deletion when no messages found."""
        # Arrange
        mock_result = MagicMock()
        mock_result.rowcount = 0
        mock_session.execute.return_value = mock_result

        # Act
        result = await chat_history_repository.delete_session(
            session_id="nonexistent-session", group_ids=["group-111"]
        )

        # Assert
        assert result is False
        mock_session.delete.assert_not_called()
        mock_session.commit.assert_not_called()

    @pytest.mark.asyncio
    async def test_delete_session_empty_group_ids(self, chat_history_repository):
        """Test that empty group_ids returns False."""
        # Act
        result = await chat_history_repository.delete_session(
            session_id="session-123", group_ids=[]
        )

        # Assert
        assert result is False

    @pytest.mark.asyncio
    async def test_delete_session_database_exception(
        self, chat_history_repository, mock_session
    ):
        """Test handling of database exceptions during deletion."""
        # Arrange
        mock_session.execute.side_effect = Exception("Delete constraint violation")

        # Act & Assert
        with pytest.raises(Exception, match="Delete constraint violation"):
            await chat_history_repository.delete_session(
                session_id="session-123", group_ids=["group-111"]
            )

        mock_session.rollback.assert_called_once()

    @pytest.mark.asyncio
    async def test_count_messages_by_session_success(
        self, chat_history_repository, mock_session
    ):
        """Test successful message count via SQL COUNT (not row fetching)."""
        # Arrange
        mock_result = MagicMock()
        mock_result.scalar.return_value = 3
        mock_session.execute.return_value = mock_result

        # Act
        result = await chat_history_repository.count_messages_by_session(
            session_id="session-123", group_ids=["group-111"]
        )

        # Assert
        assert result == 3
        mock_session.execute.assert_called_once()
        # Regression: must be a scalar COUNT query, not a fetch of all row ids
        stmt = mock_session.execute.call_args[0][0]
        assert "COUNT" in str(stmt).upper()

    @pytest.mark.asyncio
    async def test_count_messages_by_session_no_messages(
        self, chat_history_repository, mock_session
    ):
        """Test message count when no messages exist."""
        # Arrange
        mock_result = MagicMock()
        mock_result.scalar.return_value = 0
        mock_session.execute.return_value = mock_result

        # Act
        result = await chat_history_repository.count_messages_by_session(
            session_id="empty-session", group_ids=["group-111"]
        )

        # Assert
        assert result == 0

    @pytest.mark.asyncio
    async def test_count_messages_by_session_empty_group_ids(
        self, chat_history_repository
    ):
        """Test that empty group_ids returns 0."""
        # Act
        result = await chat_history_repository.count_messages_by_session(
            session_id="session-123", group_ids=[]
        )

        # Assert
        assert result == 0

    @pytest.mark.asyncio
    async def test_count_messages_by_session_database_exception(
        self, chat_history_repository, mock_session
    ):
        """Test handling of database exceptions in count_messages_by_session."""
        # Arrange
        mock_session.execute.side_effect = Exception("Query timeout")

        # Act & Assert
        with pytest.raises(Exception, match="Query timeout"):
            await chat_history_repository.count_messages_by_session(
                session_id="session-123", group_ids=["group-111"]
            )

        mock_session.rollback.assert_called_once()
