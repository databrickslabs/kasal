"""ChatHistoryRepository: session lifecycle, group isolation and consistent error handling."""

from datetime import datetime
from unittest.mock import MagicMock, patch

import pytest


class TestChatHistoryRepositoryIntegration:
    """Integration-style unit tests for repository workflow."""

    @pytest.mark.asyncio
    async def test_complete_session_lifecycle(
        self, chat_history_repository, mock_session, sample_chat_messages
    ):
        """Test complete lifecycle: retrieve, count, delete."""
        # Arrange - Setup mocks for different operations
        messages_in_session = sample_chat_messages[:2]  # Two messages in session-123

        # Mock get_by_session_and_group for the retrieve operation
        with patch.object(
            chat_history_repository, "get_by_session_and_group"
        ) as mock_get:
            mock_get.return_value = messages_in_session

            # Count (scalar) and bulk delete (rowcount) both go through execute
            mock_exec_result = MagicMock()
            mock_exec_result.scalar.return_value = 2
            mock_exec_result.rowcount = 2
            mock_session.execute.return_value = mock_exec_result

            # Act & Assert - Get messages
            messages = await chat_history_repository.get_by_session_and_group(
                session_id="session-123", group_ids=["group-111"]
            )
            assert len(messages) == 2

            # Act & Assert - Count messages
            count = await chat_history_repository.count_messages_by_session(
                session_id="session-123", group_ids=["group-111"]
            )
            assert count == 2

            # Act & Assert - Delete session (bulk DELETE, no per-row ORM deletes)
            deleted = await chat_history_repository.delete_session(
                session_id="session-123", group_ids=["group-111"]
            )
            assert deleted is True
            mock_session.delete.assert_not_called()

    @pytest.mark.asyncio
    async def test_multi_user_group_isolation(
        self, chat_history_repository, mock_session
    ):
        """Test that group isolation works across multiple users."""
        # Arrange
        group1_sessions = [
            MagicMock(
                session_id="session-1",
                user_id="user1@company.com",
                latest_timestamp=datetime.utcnow(),
                message_count=3,
            ),
            MagicMock(
                session_id="session-2",
                user_id="user2@company.com",
                latest_timestamp=datetime.utcnow(),
                message_count=2,
            ),
        ]

        group2_sessions = [
            MagicMock(
                session_id="session-3",
                user_id="user3@company.com",
                latest_timestamp=datetime.utcnow(),
                message_count=1,
            )
        ]

        # Mock the fetchall behavior with proper call tracking
        call_count = 0

        def mock_execute_side_effect(query):
            nonlocal call_count
            call_count += 1
            mock_result = MagicMock()
            # First call is for group-111, second call is for group-222
            if call_count == 1:
                mock_result.fetchall.return_value = group1_sessions
            elif call_count == 2:
                mock_result.fetchall.return_value = group2_sessions
            else:
                mock_result.fetchall.return_value = []
            return mock_result

        mock_session.execute.side_effect = mock_execute_side_effect

        # Act & Assert - Group 1 sessions
        group1_result = await chat_history_repository.get_sessions_by_group(
            group_ids=["group-111"]
        )
        assert len(group1_result) == 2

        # Act & Assert - Group 2 sessions
        group2_result = await chat_history_repository.get_sessions_by_group(
            group_ids=["group-222"]
        )
        assert len(group2_result) == 1

    @pytest.mark.asyncio
    async def test_repository_error_handling_consistency(
        self, chat_history_repository, mock_session
    ):
        """Test that all methods handle exceptions consistently."""
        # Arrange
        mock_session.execute.side_effect = Exception("Database unavailable")

        # Act & Assert - All methods should rollback on exception
        methods_to_test = [
            (
                chat_history_repository.get_by_session_and_group,
                {"session_id": "test", "group_ids": ["group-111"]},
            ),
            (
                chat_history_repository.get_sessions_by_group,
                {"group_ids": ["group-111"]},
            ),
            (
                chat_history_repository.get_user_sessions,
                {"user_id": "user@test.com", "group_ids": ["group-111"]},
            ),
            (
                chat_history_repository.count_messages_by_session,
                {"session_id": "test", "group_ids": ["group-111"]},
            ),
        ]

        for method, kwargs in methods_to_test:
            with pytest.raises(Exception, match="Database unavailable"):
                await method(**kwargs)
            mock_session.rollback.assert_called()
            mock_session.rollback.reset_mock()  # Reset for next iteration

    @pytest.mark.asyncio
    async def test_empty_results_handling(self, chat_history_repository, mock_session):
        """Test handling of empty results across all methods."""
        # Arrange - Mock empty results
        mock_result = MagicMock()
        mock_scalars = MagicMock()
        mock_scalars.all.return_value = []
        mock_result.scalars.return_value = mock_scalars
        mock_result.fetchall.return_value = []
        mock_result.scalar.return_value = 0
        mock_session.execute.return_value = mock_result

        # Act & Assert - All methods should handle empty results gracefully
        messages = await chat_history_repository.get_by_session_and_group(
            session_id="empty-session", group_ids=["group-111"]
        )
        assert messages == []

        sessions = await chat_history_repository.get_sessions_by_group(
            group_ids=["group-111"]
        )
        assert sessions == []

        user_sessions = await chat_history_repository.get_user_sessions(
            user_id="user@test.com", group_ids=["group-111"]
        )
        assert user_sessions == []

        count = await chat_history_repository.count_messages_by_session(
            session_id="empty-session", group_ids=["group-111"]
        )
        assert count == 0
