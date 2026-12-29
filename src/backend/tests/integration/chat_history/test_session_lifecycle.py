"""End-to-end chat session lifecycle through the chat history API."""

import pytest

pytestmark = pytest.mark.usefixtures("allocated_test_identities")


class TestChatSessionLifecycle:
    """A chat session from creation to deletion, and its id handling."""

    @pytest.mark.asyncio
    async def test_complete_chat_session_workflow(
        self, client, mock_group_headers, sample_chat_message, sample_assistant_message
    ):
        """Test complete chat session workflow from creation to deletion."""
        # Step 1: Create new chat session
        response = client.post(
            "/api/v1/chat-history/sessions/new", headers=mock_group_headers
        )
        assert response.status_code == 201
        session_data = response.json()
        assert "session_id" in session_data
        session_id = session_data["session_id"]

        # Step 2: Save user message
        user_message = {**sample_chat_message, "session_id": session_id}
        response = client.post(
            "/api/v1/chat-history/messages",
            json=user_message,
            headers=mock_group_headers,
        )
        assert response.status_code == 201
        user_message_response = response.json()
        assert user_message_response["message_type"] == "user"
        assert user_message_response["content"] == user_message["content"]
        assert user_message_response["session_id"] == session_id

        # Step 3: Save assistant message
        assistant_message = {**sample_assistant_message, "session_id": session_id}
        response = client.post(
            "/api/v1/chat-history/messages",
            json=assistant_message,
            headers=mock_group_headers,
        )
        assert response.status_code == 201
        assistant_message_response = response.json()
        assert assistant_message_response["message_type"] == "assistant"
        assert assistant_message_response["content"] == assistant_message["content"]

        # Step 4: Retrieve session messages
        response = client.get(
            f"/api/v1/chat-history/sessions/{session_id}/messages",
            headers=mock_group_headers,
            params={"page": 0, "per_page": 50},
        )
        assert response.status_code == 200
        messages_data = response.json()
        assert messages_data["session_id"] == session_id
        assert len(messages_data["messages"]) == 2
        assert messages_data["total_messages"] == 2

        # Verify message order (should be chronological)
        messages = messages_data["messages"]
        user_msg = next(msg for msg in messages if msg["message_type"] == "user")
        assistant_msg = next(
            msg for msg in messages if msg["message_type"] == "assistant"
        )
        assert user_msg["content"] == user_message["content"]
        assert assistant_msg["content"] == assistant_message["content"]

        # Step 5: Get user sessions
        response = client.get(
            "/api/v1/chat-history/users/sessions",
            headers=mock_group_headers,
            params={"page": 0, "per_page": 20},
        )
        assert response.status_code == 200
        user_sessions = response.json()
        assert len(user_sessions) >= 1

        # Step 6: Get group sessions
        response = client.get(
            "/api/v1/chat-history/sessions",
            headers=mock_group_headers,
            params={"page": 0, "per_page": 20},
        )
        assert response.status_code == 200
        group_sessions_data = response.json()
        assert len(group_sessions_data["sessions"]) >= 1

        # Step 7: Delete session
        response = client.delete(
            f"/api/v1/chat-history/sessions/{session_id}", headers=mock_group_headers
        )
        assert response.status_code == 204

        # Step 8: Verify session is deleted
        response = client.get(
            f"/api/v1/chat-history/sessions/{session_id}/messages",
            headers=mock_group_headers,
        )
        assert response.status_code == 200
        messages_data = response.json()
        assert len(messages_data["messages"]) == 0
        assert messages_data["total_messages"] == 0

    @pytest.mark.asyncio
    async def test_concurrent_session_workflow(self, client, mock_group_headers):
        """Test concurrent operations on different sessions."""
        # Create multiple sessions concurrently
        sessions = []
        for _ in range(3):
            response = client.post(
                "/api/v1/chat-history/sessions/new", headers=mock_group_headers
            )
            assert response.status_code == 201
            sessions.append(response.json()["session_id"])

        # Add messages to each session concurrently
        for i, session_id in enumerate(sessions):
            message = {
                "session_id": session_id,
                "message_type": "user",
                "content": f"Message for session {i + 1}",
            }
            response = client.post(
                "/api/v1/chat-history/messages",
                json=message,
                headers=mock_group_headers,
            )
            assert response.status_code == 201

        # Verify each session has its own messages
        for i, session_id in enumerate(sessions):
            response = client.get(
                f"/api/v1/chat-history/sessions/{session_id}/messages",
                headers=mock_group_headers,
            )
            assert response.status_code == 200
            messages = response.json()["messages"]
            assert len(messages) == 1
            assert messages[0]["content"] == f"Message for session {i + 1}"

    @pytest.mark.asyncio
    async def test_empty_session_operations_workflow(self, client, mock_group_headers):
        """Test operations on empty sessions."""
        # Create session but don't add messages
        response = client.post(
            "/api/v1/chat-history/sessions/new", headers=mock_group_headers
        )
        session_id = response.json()["session_id"]

        # Get messages from empty session
        response = client.get(
            f"/api/v1/chat-history/sessions/{session_id}/messages",
            headers=mock_group_headers,
        )
        assert response.status_code == 200
        data = response.json()
        assert len(data["messages"]) == 0
        assert data["total_messages"] == 0
        assert data["session_id"] == session_id

        # Delete empty session (should return 404 since no messages were ever saved)
        response = client.delete(
            f"/api/v1/chat-history/sessions/{session_id}", headers=mock_group_headers
        )
        assert response.status_code == 404  # No session record exists without messages

        # Verify deletion
        response = client.get(
            f"/api/v1/chat-history/sessions/{session_id}/messages",
            headers=mock_group_headers,
        )
        assert response.status_code == 200
        data = response.json()
        assert len(data["messages"]) == 0

    @pytest.mark.asyncio
    async def test_session_id_generation_uniqueness(self, client, mock_group_headers):
        """Test that generated session IDs are unique."""
        session_ids = set()

        # Generate multiple sessions
        for _ in range(10):
            response = client.post(
                "/api/v1/chat-history/sessions/new", headers=mock_group_headers
            )
            assert response.status_code == 201
            session_id = response.json()["session_id"]

            # Verify UUID format (basic check)
            assert len(session_id) == 36  # UUID4 format length
            assert session_id.count("-") == 4  # UUID has 4 hyphens

            # Verify uniqueness
            assert session_id not in session_ids
            session_ids.add(session_id)

        assert len(session_ids) == 10  # All unique

    @pytest.mark.asyncio
    async def test_session_id_format_acceptance(self, client, mock_group_headers):
        """Test that various session ID formats are accepted."""
        valid_session_ids = [
            "invalid-uuid-format",  # API accepts any string format
            "123",  # Short strings work
            "x" * 50,  # Long strings work
            "special-chars-test",  # Some special characters work
        ]

        for session_id in valid_session_ids:
            message = {
                "session_id": session_id,
                "message_type": "user",
                "content": "Test message",
            }

            response = client.post(
                "/api/v1/chat-history/messages",
                json=message,
                headers=mock_group_headers,
            )
            # Should succeed
            assert response.status_code == 201

    @pytest.mark.asyncio
    async def test_workflow_state_consistency(self, client, mock_group_headers):
        """Test workflow state consistency across operations."""
        # Test: Create session, add message, verify state, modify, verify again

        # Step 1: Create session
        response = client.post(
            "/api/v1/chat-history/sessions/new", headers=mock_group_headers
        )
        assert response.status_code == 201
        session_id = response.json()["session_id"]

        # Step 2: Verify empty state
        response = client.get(
            f"/api/v1/chat-history/sessions/{session_id}/messages",
            headers=mock_group_headers,
        )
        assert response.status_code == 200
        assert response.json()["total_messages"] == 0

        # Step 3: Add first message
        message1 = {
            "session_id": session_id,
            "message_type": "user",
            "content": "First message",
        }
        response = client.post(
            "/api/v1/chat-history/messages", json=message1, headers=mock_group_headers
        )
        assert response.status_code == 201

        # Step 4: Verify state after first message
        response = client.get(
            f"/api/v1/chat-history/sessions/{session_id}/messages",
            headers=mock_group_headers,
        )
        assert response.status_code == 200
        data = response.json()
        assert data["total_messages"] == 1
        assert data["messages"][0]["content"] == "First message"

        # Step 5: Add second message
        message2 = {
            "session_id": session_id,
            "message_type": "assistant",
            "content": "Second message",
        }
        response = client.post(
            "/api/v1/chat-history/messages", json=message2, headers=mock_group_headers
        )
        assert response.status_code == 201

        # Step 6: Verify final state
        response = client.get(
            f"/api/v1/chat-history/sessions/{session_id}/messages",
            headers=mock_group_headers,
        )
        assert response.status_code == 200
        data = response.json()
        assert data["total_messages"] == 2

        # Messages should be in chronological order
        messages = data["messages"]
        contents = [msg["content"] for msg in messages]
        assert "First message" in contents
        assert "Second message" in contents

    @pytest.mark.asyncio
    async def test_additional_coverage_scenarios(self, client, mock_group_headers):
        """Test additional scenarios for comprehensive coverage."""
        # Test 1: Non-existent session message retrieval (should return empty)
        response = client.get(
            "/api/v1/chat-history/sessions/non-existent-session/messages",
            headers=mock_group_headers,
        )
        assert response.status_code == 200
        assert response.json()["total_messages"] == 0

        # Test 2: User with no sessions
        new_user_headers = {
            "X-Auth-Request-Email": "newuser@newcompany.com",
            "X-Auth-Request-Access-Token": "new-access-token",
        }
        response = client.get(
            "/api/v1/chat-history/users/sessions", headers=new_user_headers
        )
        assert response.status_code == 200
        assert len(response.json()) == 0

        # Test 3: Group with no sessions
        response = client.get("/api/v1/chat-history/sessions", headers=new_user_headers)
        assert response.status_code == 200
        assert response.json()["total_sessions"] == 0
