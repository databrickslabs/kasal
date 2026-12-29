"""Chat history isolation across groups, users and sessions."""

import pytest

pytestmark = pytest.mark.usefixtures("allocated_test_identities")


class TestChatHistoryIsolation:
    """Chat history stays inside its group, user and session."""

    @pytest.mark.asyncio
    async def test_group_isolation(self, client, sample_chat_message):
        """Test that chat messages are properly isolated by group."""
        # Create messages with different group headers
        group1_headers = {
            "X-Auth-Request-Email": "user1@company.com",
            "X-Auth-Request-Access-Token": "test-access-token-1",
        }

        group2_headers = {
            "X-Auth-Request-Email": "user2@company.com",
            "X-Auth-Request-Access-Token": "test-access-token-2",
        }

        # Create session for group 1
        response = client.post(
            "/api/v1/chat-history/sessions/new", headers=group1_headers
        )
        assert response.status_code == 201
        session1_id = response.json()["session_id"]

        # Create session for group 2
        response = client.post(
            "/api/v1/chat-history/sessions/new", headers=group2_headers
        )
        assert response.status_code == 201
        session2_id = response.json()["session_id"]

        # Save message in group 1
        message1 = {
            **sample_chat_message,
            "session_id": session1_id,
            "content": "Group 1 message",
        }
        response = client.post(
            "/api/v1/chat-history/messages", json=message1, headers=group1_headers
        )
        assert response.status_code == 201

        # Save message in group 2
        message2 = {
            **sample_chat_message,
            "session_id": session2_id,
            "content": "Group 2 message",
        }
        response = client.post(
            "/api/v1/chat-history/messages", json=message2, headers=group2_headers
        )
        assert response.status_code == 201

        # Group 1 should only see their messages
        response = client.get(
            f"/api/v1/chat-history/sessions/{session1_id}/messages",
            headers=group1_headers,
        )
        assert response.status_code == 200
        group1_messages = response.json()["messages"]
        assert len(group1_messages) == 1
        assert group1_messages[0]["content"] == "Group 1 message"

        # Group 2 should only see their messages
        response = client.get(
            f"/api/v1/chat-history/sessions/{session2_id}/messages",
            headers=group2_headers,
        )
        assert response.status_code == 200
        group2_messages = response.json()["messages"]
        assert len(group2_messages) == 1
        assert group2_messages[0]["content"] == "Group 2 message"

        # Group 1 should not see group 2's session
        response = client.get(
            f"/api/v1/chat-history/sessions/{session2_id}/messages",
            headers=group1_headers,
        )
        assert response.status_code == 200
        cross_group_messages = response.json()["messages"]
        assert len(cross_group_messages) == 0  # Should be empty due to group isolation

    @pytest.mark.asyncio
    async def test_user_session_filtering_workflow(self, client):
        """Test user-based session filtering."""
        # Create sessions for different users
        user1_headers = {
            "X-Auth-Request-Email": "user1@company.com",
            "X-Auth-Request-Access-Token": "test-access-token-1",
        }

        user2_headers = {
            "X-Auth-Request-Email": "user2@company.com",
            "X-Auth-Request-Access-Token": "test-access-token-2",
        }

        # Create sessions for each user
        sessions_user1 = []
        sessions_user2 = []

        for _ in range(2):
            # User 1 sessions
            response = client.post(
                "/api/v1/chat-history/sessions/new", headers=user1_headers
            )
            sessions_user1.append(response.json()["session_id"])

            # User 2 sessions
            response = client.post(
                "/api/v1/chat-history/sessions/new", headers=user2_headers
            )
            sessions_user2.append(response.json()["session_id"])

        # Add messages to each session
        for session_id in sessions_user1:
            response = client.post(
                "/api/v1/chat-history/messages",
                json={
                    "session_id": session_id,
                    "message_type": "user",
                    "content": "User 1 message",
                },
                headers=user1_headers,
            )
            assert response.status_code == 201

        for session_id in sessions_user2:
            response = client.post(
                "/api/v1/chat-history/messages",
                json={
                    "session_id": session_id,
                    "message_type": "user",
                    "content": "User 2 message",
                },
                headers=user2_headers,
            )
            assert response.status_code == 201

        # Get user 1's sessions
        response = client.get(
            "/api/v1/chat-history/users/sessions", headers=user1_headers
        )
        assert response.status_code == 200
        user1_sessions = response.json()
        assert len(user1_sessions) >= 2  # Allow for data from other tests

        # Get user 2's sessions
        response = client.get(
            "/api/v1/chat-history/users/sessions", headers=user2_headers
        )
        assert response.status_code == 200
        user2_sessions = response.json()
        assert len(user2_sessions) >= 2  # Allow for data from other tests

        # Get group sessions with user filter
        response = client.get(
            "/api/v1/chat-history/sessions",
            headers=user1_headers,
            params={"user_id": "user1@company.com"},
        )
        assert response.status_code == 200
        response.json()["sessions"]

    @pytest.mark.asyncio
    async def test_missing_group_context_scenarios(self, client):
        """Test scenarios with missing or invalid group context."""
        # Test with completely missing headers
        response = client.post("/api/v1/chat-history/sessions/new")
        # No identity: get_group_context fails closed.
        assert response.status_code == 401
        assert response.json()["detail"] == "Authentication required"

        # Test with partial headers (email only - this should work as it creates individual group)
        partial_headers = {"X-Auth-Request-Email": "user@company.com"}
        response = client.post(
            "/api/v1/chat-history/sessions/new", headers=partial_headers
        )
        assert response.status_code == 201  # Individual group fallback should work

        # Test get operations with valid individual context
        response = client.get(
            "/api/v1/chat-history/sessions/test-session/messages",
            headers=partial_headers,
        )
        assert response.status_code == 200  # Should work with individual group

        response = client.get(
            "/api/v1/chat-history/users/sessions", headers=partial_headers
        )
        assert response.status_code == 200  # Should work with individual group

        response = client.get("/api/v1/chat-history/sessions", headers=partial_headers)
        assert response.status_code == 200  # Should work with individual group

    @pytest.mark.asyncio
    async def test_multiple_group_ids_workflow(self, client):
        """Test scenarios with multiple group IDs in context."""
        # Create headers with multi-group context
        multi_group_headers = {
            "X-Auth-Request-Email": "multiuser@company.com",
            "X-Auth-Request-Access-Token": "test-multi-access-token",
        }

        # Create session with multi-group context
        response = client.post(
            "/api/v1/chat-history/sessions/new", headers=multi_group_headers
        )
        assert response.status_code == 201
        session_id = response.json()["session_id"]

        # Save message with multi-group context
        message = {
            "session_id": session_id,
            "message_type": "user",
            "content": "Multi-group message",
        }

        response = client.post(
            "/api/v1/chat-history/messages", json=message, headers=multi_group_headers
        )
        assert response.status_code == 201

        # Retrieve messages should work with multi-group context
        response = client.get(
            f"/api/v1/chat-history/sessions/{session_id}/messages",
            headers=multi_group_headers,
        )
        assert response.status_code == 200
        messages = response.json()["messages"]
        assert len(messages) == 1
        assert messages[0]["content"] == "Multi-group message"

    @pytest.mark.asyncio
    async def test_cross_session_isolation_workflow(self, client, mock_group_headers):
        """Test that messages are properly isolated between sessions."""
        # Create two separate sessions
        response1 = client.post(
            "/api/v1/chat-history/sessions/new", headers=mock_group_headers
        )
        session1_id = response1.json()["session_id"]

        response2 = client.post(
            "/api/v1/chat-history/sessions/new", headers=mock_group_headers
        )
        session2_id = response2.json()["session_id"]

        # Add messages to each session
        for i in range(3):
            # Session 1 messages
            message1 = {
                "session_id": session1_id,
                "message_type": "user",
                "content": f"Session 1 message {i}",
            }
            response = client.post(
                "/api/v1/chat-history/messages",
                json=message1,
                headers=mock_group_headers,
            )
            assert response.status_code == 201

            # Session 2 messages
            message2 = {
                "session_id": session2_id,
                "message_type": "user",
                "content": f"Session 2 message {i}",
            }
            response = client.post(
                "/api/v1/chat-history/messages",
                json=message2,
                headers=mock_group_headers,
            )
            assert response.status_code == 201

        # Verify session 1 isolation
        response = client.get(
            f"/api/v1/chat-history/sessions/{session1_id}/messages",
            headers=mock_group_headers,
        )
        assert response.status_code == 200
        session1_messages = response.json()["messages"]
        assert len(session1_messages) == 3
        for msg in session1_messages:
            assert "Session 1 message" in msg["content"]
            assert msg["session_id"] == session1_id

        # Verify session 2 isolation
        response = client.get(
            f"/api/v1/chat-history/sessions/{session2_id}/messages",
            headers=mock_group_headers,
        )
        assert response.status_code == 200
        session2_messages = response.json()["messages"]
        assert len(session2_messages) == 3
        for msg in session2_messages:
            assert "Session 2 message" in msg["content"]
            assert msg["session_id"] == session2_id
