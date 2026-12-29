"""Pagination of chat messages and sessions."""

import pytest

pytestmark = pytest.mark.usefixtures("allocated_test_identities")


class TestChatHistoryPagination:
    """Paging through messages and sessions."""

    @pytest.mark.asyncio
    async def test_pagination_workflow(self, client, mock_group_headers):
        """Test pagination across multiple chat messages."""
        # Create session
        response = client.post(
            "/api/v1/chat-history/sessions/new", headers=mock_group_headers
        )
        session_id = response.json()["session_id"]

        # Create 15 messages to test pagination
        for i in range(15):
            message = {
                "session_id": session_id,
                "message_type": "user" if i % 2 == 0 else "assistant",
                "content": f"Test message {i + 1}",
            }
            response = client.post(
                "/api/v1/chat-history/messages",
                json=message,
                headers=mock_group_headers,
            )
            assert response.status_code == 201

        # Test first page (10 messages)
        response = client.get(
            f"/api/v1/chat-history/sessions/{session_id}/messages",
            headers=mock_group_headers,
            params={"page": 0, "per_page": 10},
        )
        assert response.status_code == 200
        page1_data = response.json()
        assert len(page1_data["messages"]) == 10
        assert page1_data["total_messages"] == 15
        assert page1_data["page"] == 0
        assert page1_data["per_page"] == 10

        # Test second page (5 messages)
        response = client.get(
            f"/api/v1/chat-history/sessions/{session_id}/messages",
            headers=mock_group_headers,
            params={"page": 1, "per_page": 10},
        )
        assert response.status_code == 200
        page2_data = response.json()
        assert len(page2_data["messages"]) == 5
        assert page2_data["total_messages"] == 15
        assert page2_data["page"] == 1

    @pytest.mark.asyncio
    async def test_boundary_pagination_workflow(self, client, mock_group_headers):
        """Test pagination boundary conditions."""
        # Create session
        response = client.post(
            "/api/v1/chat-history/sessions/new", headers=mock_group_headers
        )
        session_id = response.json()["session_id"]

        # Add a few messages
        for i in range(5):
            message = {
                "session_id": session_id,
                "message_type": "user",
                "content": f"Message {i}",
            }
            response = client.post(
                "/api/v1/chat-history/messages",
                json=message,
                headers=mock_group_headers,
            )
            assert response.status_code == 201

        # Test minimum pagination values
        response = client.get(
            f"/api/v1/chat-history/sessions/{session_id}/messages",
            headers=mock_group_headers,
            params={"page": 0, "per_page": 1},
        )
        assert response.status_code == 200
        data = response.json()
        assert len(data["messages"]) == 1
        assert data["page"] == 0
        assert data["per_page"] == 1

        # Test maximum pagination values
        response = client.get(
            f"/api/v1/chat-history/sessions/{session_id}/messages",
            headers=mock_group_headers,
            params={"page": 0, "per_page": 100},
        )
        assert response.status_code == 200
        data = response.json()
        assert len(data["messages"]) == 5  # All messages
        assert data["per_page"] == 100

        # Test page beyond available data
        response = client.get(
            f"/api/v1/chat-history/sessions/{session_id}/messages",
            headers=mock_group_headers,
            params={"page": 10, "per_page": 10},
        )
        assert response.status_code == 200
        data = response.json()
        assert len(data["messages"]) == 0  # No messages on this page
        assert data["total_messages"] == 5  # But total is still correct

        # Test invalid pagination parameters
        invalid_params = [
            {"page": -1, "per_page": 10},  # Negative page
            {"page": 0, "per_page": 0},  # Zero per_page
            {"page": 0, "per_page": 101},  # Too large per_page
        ]

        for params in invalid_params:
            response = client.get(
                f"/api/v1/chat-history/sessions/{session_id}/messages",
                headers=mock_group_headers,
                params=params,
            )
            assert response.status_code == 422

    @pytest.mark.asyncio
    async def test_user_session_pagination_workflow(self, client, mock_group_headers):
        """Test pagination for user sessions endpoint."""
        # Create multiple sessions and add messages
        session_ids = []
        for i in range(8):
            response = client.post(
                "/api/v1/chat-history/sessions/new", headers=mock_group_headers
            )
            session_id = response.json()["session_id"]
            session_ids.append(session_id)

            # Add a message to each session
            message = {
                "session_id": session_id,
                "message_type": "user",
                "content": f"Message in session {i}",
            }
            client.post(
                "/api/v1/chat-history/messages",
                json=message,
                headers=mock_group_headers,
            )

        # Test first page
        response = client.get(
            "/api/v1/chat-history/users/sessions",
            headers=mock_group_headers,
            params={"page": 0, "per_page": 5},
        )
        assert response.status_code == 200
        page1_sessions = response.json()
        assert len(page1_sessions) <= 5  # May be less due to other tests

        # Test second page
        response = client.get(
            "/api/v1/chat-history/users/sessions",
            headers=mock_group_headers,
            params={"page": 1, "per_page": 5},
        )
        assert response.status_code == 200
        response.json()

    @pytest.mark.asyncio
    async def test_group_sessions_pagination_workflow(self, client, mock_group_headers):
        """Test pagination for group sessions endpoint."""
        # Create multiple sessions with messages
        for i in range(6):
            response = client.post(
                "/api/v1/chat-history/sessions/new", headers=mock_group_headers
            )
            session_id = response.json()["session_id"]

            # Add message to make it appear in group sessions
            message = {
                "session_id": session_id,
                "message_type": "user",
                "content": f"Group session message {i}",
            }
            client.post(
                "/api/v1/chat-history/messages",
                json=message,
                headers=mock_group_headers,
            )

        # Test pagination
        response = client.get(
            "/api/v1/chat-history/sessions",
            headers=mock_group_headers,
            params={"page": 0, "per_page": 3},
        )
        assert response.status_code == 200
        data = response.json()
        assert "sessions" in data
        assert "total_sessions" in data
        assert data["page"] == 0
        assert data["per_page"] == 3
