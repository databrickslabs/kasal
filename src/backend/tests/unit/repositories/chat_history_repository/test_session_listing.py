"""ChatHistoryRepository: listing sessions for a group and for a user."""

from datetime import datetime
from unittest.mock import MagicMock

import pytest


class TestChatHistoryRepositorySessionListing:
    """Listing sessions for a group and for a user."""

    @pytest.mark.asyncio
    async def test_get_sessions_by_group_success(
        self, chat_history_repository, mock_session
    ):
        """Test successful retrieval of sessions by group."""
        # Arrange
        mock_rows = [
            MagicMock(
                session_id="session-1",
                user_id="user1@company.com",
                latest_timestamp=datetime.utcnow(),
                message_count=5,
            ),
            MagicMock(
                session_id="session-2",
                user_id="user2@company.com",
                latest_timestamp=datetime.utcnow(),
                message_count=3,
            ),
        ]
        mock_result = MagicMock()
        mock_result.fetchall.return_value = mock_rows
        mock_session.execute.return_value = mock_result

        # Act
        result = await chat_history_repository.get_sessions_by_group(
            group_ids=["group-111"], page=0, per_page=20
        )

        # Assert
        assert len(result) == 2
        assert result[0]["session_id"] == "session-1"
        assert result[0]["user_id"] == "user1@company.com"
        assert result[0]["message_count"] == 5
        assert result[1]["session_id"] == "session-2"
        mock_session.execute.assert_called_once()

    @pytest.mark.asyncio
    async def test_get_sessions_by_group_with_user_filter(
        self, chat_history_repository, mock_session
    ):
        """Test session retrieval with user ID filter."""
        # Arrange
        mock_rows = [
            MagicMock(
                session_id="session-1",
                user_id="user1@company.com",
                latest_timestamp=datetime.utcnow(),
                message_count=5,
            )
        ]
        mock_result = MagicMock()
        mock_result.fetchall.return_value = mock_rows
        mock_session.execute.return_value = mock_result

        # Act
        result = await chat_history_repository.get_sessions_by_group(
            group_ids=["group-111"], user_id="user1@company.com", page=0, per_page=20
        )

        # Assert
        assert len(result) == 1
        assert result[0]["user_id"] == "user1@company.com"

    @pytest.mark.asyncio
    async def test_get_sessions_by_group_empty_group_ids(self, chat_history_repository):
        """Test that empty group_ids returns empty list."""
        # Act
        result = await chat_history_repository.get_sessions_by_group(
            group_ids=[], page=0, per_page=20
        )

        # Assert
        assert result == []

    @pytest.mark.asyncio
    async def test_get_sessions_by_group_database_exception(
        self, chat_history_repository, mock_session
    ):
        """Test handling of database exceptions in get_sessions_by_group."""
        # Arrange
        mock_session.execute.side_effect = Exception("Database error")

        # Act & Assert
        with pytest.raises(Exception, match="Database error"):
            await chat_history_repository.get_sessions_by_group(group_ids=["group-111"])

        mock_session.rollback.assert_called_once()

    @pytest.mark.asyncio
    async def test_get_user_sessions_success(
        self, chat_history_repository, mock_session, sample_chat_messages
    ):
        """Test successful retrieval of user sessions (slim Row projection)."""
        # Arrange
        user_sessions = [
            sample_chat_messages[0],
            sample_chat_messages[1],
        ]  # Two sessions for user1
        mock_result = MagicMock()
        mock_result.all.return_value = user_sessions
        mock_session.execute.return_value = mock_result

        # Act
        result = await chat_history_repository.get_user_sessions(
            user_id="user1@company.com", group_ids=["group-111"], page=0, per_page=20
        )

        # Assert
        assert result == user_sessions
        mock_session.execute.assert_called_once()

    @pytest.mark.asyncio
    async def test_get_user_sessions_excludes_generation_result_blob(
        self, chat_history_repository, mock_session
    ):
        """Perf regression (W4.5): the sidebar listing must never select the
        generation_result JSON column — 20 sessions were shipping megabytes of
        crew plans / A2UI payloads to render one-line titles."""
        mock_result = MagicMock()
        mock_result.all.return_value = []
        mock_session.execute.return_value = mock_result

        await chat_history_repository.get_user_sessions(
            user_id="user1@company.com", group_ids=["group-111"]
        )

        stmt = mock_session.execute.call_args[0][0]
        selected = str(stmt).upper().split(" FROM ", 1)[0]
        assert "CONTENT" in selected and "SESSION_ID" in selected
        assert "GENERATION_RESULT" not in selected

    @pytest.mark.asyncio
    async def test_get_user_sessions_empty_group_ids(self, chat_history_repository):
        """Test that empty group_ids returns empty list."""
        # Act
        result = await chat_history_repository.get_user_sessions(
            user_id="user1@company.com", group_ids=[], page=0, per_page=20
        )

        # Assert
        assert result == []

    @pytest.mark.asyncio
    async def test_get_user_sessions_with_pagination(
        self, chat_history_repository, mock_session
    ):
        """Test user sessions with pagination."""
        # Arrange
        mock_result = MagicMock()
        mock_scalars = MagicMock()
        mock_scalars.all.return_value = []
        mock_result.scalars.return_value = mock_scalars
        mock_session.execute.return_value = mock_result

        # Act
        await chat_history_repository.get_user_sessions(
            user_id="user1@company.com", group_ids=["group-111"], page=1, per_page=5
        )

        # Assert
        mock_session.execute.assert_called_once()

    @pytest.mark.asyncio
    async def test_get_user_sessions_database_exception(
        self, chat_history_repository, mock_session
    ):
        """Test handling of database exceptions in get_user_sessions."""
        # Arrange
        mock_session.execute.side_effect = Exception("Connection timeout")

        # Act & Assert
        with pytest.raises(Exception, match="Connection timeout"):
            await chat_history_repository.get_user_sessions(
                user_id="user1@company.com", group_ids=["group-111"]
            )

        mock_session.rollback.assert_called_once()
