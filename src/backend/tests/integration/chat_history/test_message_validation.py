"""Validation of chat history message payloads."""

import pytest

pytestmark = pytest.mark.usefixtures("allocated_test_identities")


class TestChatMessageValidation:
    """Validation of message type, intent, confidence and payload shape."""

    @pytest.mark.asyncio
    async def test_error_handling_workflow(self, client, mock_group_headers):
        """Test error handling in chat history workflow."""
        # Test invalid message type
        invalid_message = {
            "session_id": "session-123",
            "message_type": "invalid_type",
            "content": "Test message",
        }
        response = client.post(
            "/api/v1/chat-history/messages",
            json=invalid_message,
            headers=mock_group_headers,
        )
        assert response.status_code == 422  # Validation error

        # Test empty content
        empty_content_message = {
            "session_id": "session-123",
            "message_type": "user",
            "content": "",
        }
        response = client.post(
            "/api/v1/chat-history/messages",
            json=empty_content_message,
            headers=mock_group_headers,
        )
        assert response.status_code == 422  # Validation error

        # Test missing group context
        response = client.post(
            "/api/v1/chat-history/messages",
            json={
                "session_id": "session-123",
                "message_type": "user",
                "content": "Test message",
            },
            # No headers provided
        )
        # No identity: get_group_context fails closed.
        assert response.status_code == 401
        assert response.json()["detail"] == "Authentication required"

        # Test deleting non-existent session
        response = client.delete(
            "/api/v1/chat-history/sessions/non-existent-session",
            headers=mock_group_headers,
        )
        assert response.status_code == 404  # Not found

    @pytest.mark.asyncio
    async def test_confidence_score_conversion_workflow(
        self, client, mock_group_headers
    ):
        """Test confidence score conversion and storage."""
        # Create session
        response = client.post(
            "/api/v1/chat-history/sessions/new", headers=mock_group_headers
        )
        session_id = response.json()["session_id"]

        # Test various confidence score formats
        confidence_test_cases = [
            {"confidence": 0.95, "expected": "0.95"},
            {"confidence": 1.0, "expected": "1.0"},
            {"confidence": 0.0, "expected": "0.0"},
            {"confidence": 0.123456, "expected": "0.123456"},
        ]

        for i, test_case in enumerate(confidence_test_cases):
            message = {
                "session_id": session_id,
                "message_type": "assistant",
                "content": f"Test message {i}",
                "intent": "test_intent",
                "confidence": test_case["confidence"],
            }

            response = client.post(
                "/api/v1/chat-history/messages",
                json=message,
                headers=mock_group_headers,
            )
            assert response.status_code == 201

            saved_message = response.json()
            assert saved_message["confidence"] == test_case["expected"]

        # Test None confidence (should be null)
        message_no_confidence = {
            "session_id": session_id,
            "message_type": "user",
            "content": "Message without confidence",
        }

        response = client.post(
            "/api/v1/chat-history/messages",
            json=message_no_confidence,
            headers=mock_group_headers,
        )
        assert response.status_code == 201
        saved_message = response.json()
        assert saved_message["confidence"] is None

    @pytest.mark.asyncio
    async def test_message_type_validation_workflow(self, client, mock_group_headers):
        """Test various message type scenarios."""
        # Create session
        response = client.post(
            "/api/v1/chat-history/sessions/new", headers=mock_group_headers
        )
        session_id = response.json()["session_id"]

        # Test valid message types
        valid_types = ["user", "assistant"]
        for msg_type in valid_types:
            message = {
                "session_id": session_id,
                "message_type": msg_type,
                "content": f"Test {msg_type} message",
            }

            response = client.post(
                "/api/v1/chat-history/messages",
                json=message,
                headers=mock_group_headers,
            )
            assert response.status_code == 201
            assert response.json()["message_type"] == msg_type

        # Test invalid message types. ("system", "execution", "trace" and
        # "result" are now accepted message types — see SaveMessageRequest —
        # so they are intentionally excluded from this invalid list.)
        invalid_types = ["error", "debug", ""]
        for msg_type in invalid_types:
            message = {
                "session_id": session_id,
                "message_type": msg_type,
                "content": "Test message",
            }

            response = client.post(
                "/api/v1/chat-history/messages",
                json=message,
                headers=mock_group_headers,
            )
            assert response.status_code == 422  # Validation error

    @pytest.mark.asyncio
    async def test_malformed_json_payload(self, client, mock_group_headers):
        """Test handling of malformed JSON in request payload."""
        # Send invalid JSON
        response = client.post(
            "/api/v1/chat-history/messages",
            data="invalid json data",
            headers={**mock_group_headers, "Content-Type": "application/json"},
        )
        assert response.status_code == 422  # Unprocessable entity

    @pytest.mark.asyncio
    async def test_confidence_score_edge_cases(self, client, mock_group_headers):
        """Test edge cases for confidence score values."""
        # Create session
        response = client.post(
            "/api/v1/chat-history/sessions/new", headers=mock_group_headers
        )
        session_id = response.json()["session_id"]

        # Test edge cases for confidence scores
        confidence_tests = [
            (0.0, "0.0"),
            (1.0, "1.0"),
            (0.999999, "0.999999"),
            (0.001, "0.001"),  # Use a value that won't be in scientific notation
        ]

        for confidence_input, expected in confidence_tests:
            message = {
                "session_id": session_id,
                "message_type": "assistant",
                "content": "Test confidence message",
                "confidence": confidence_input,
            }

            response = client.post(
                "/api/v1/chat-history/messages",
                json=message,
                headers=mock_group_headers,
            )

            assert response.status_code == 201
            assert response.json()["confidence"] == expected

    @pytest.mark.asyncio
    async def test_intent_field_variations(self, client, mock_group_headers):
        """Test various intent field values."""
        # Create session
        response = client.post(
            "/api/v1/chat-history/sessions/new", headers=mock_group_headers
        )
        session_id = response.json()["session_id"]

        # Test various intent values
        intent_tests = [
            None,  # None should be accepted
            "",  # Empty string
            "generate_agent",  # Standard intent
            "custom_intent_with_underscores",
            "intent-with-dashes",
            "Intent With Spaces",
            "UPPERCASE_INTENT",
            "very_long_intent_name_that_exceeds_normal_length_but_should_still_work",
        ]

        for intent in intent_tests:
            message = {
                "session_id": session_id,
                "message_type": "user",
                "content": "Test intent message",
                "intent": intent,
            }

            response = client.post(
                "/api/v1/chat-history/messages",
                json=message,
                headers=mock_group_headers,
            )
            assert response.status_code == 201
            assert response.json()["intent"] == intent
