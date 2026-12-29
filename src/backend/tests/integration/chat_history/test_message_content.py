"""Chat message content and generation results through the API."""

import pytest

pytestmark = pytest.mark.usefixtures("allocated_test_identities")


class TestChatMessageContent:
    """Message content and generation results of every shape survive the round trip."""

    @pytest.mark.asyncio
    async def test_complex_generation_result_workflow(self, client, mock_group_headers):
        """Test workflow with complex generation results."""
        # Create session
        response = client.post(
            "/api/v1/chat-history/sessions/new", headers=mock_group_headers
        )
        session_id = response.json()["session_id"]

        # Save message with complex generation result
        complex_message = {
            "session_id": session_id,
            "message_type": "assistant",
            "content": "I've created a complete plan for you",
            "intent": "generate_crew",
            "confidence": 0.97,
            "generation_result": {
                "crew_id": "crew-456",
                "agents": [
                    {
                        "id": "agent-1",
                        "name": "Research Agent",
                        "role": "Researcher",
                        "tools": ["web_search", "document_analysis"],
                        "config": {"max_iter": 25, "verbose": True},
                    },
                    {
                        "id": "agent-2",
                        "name": "Writer Agent",
                        "role": "Content Writer",
                        "tools": ["text_generation"],
                        "config": {"max_iter": 15, "temperature": 0.7},
                    },
                ],
                "tasks": [
                    {
                        "id": "task-1",
                        "name": "Research Task",
                        "description": "Research the given topic",
                        "agent_id": "agent-1",
                        "dependencies": [],
                    },
                    {
                        "id": "task-2",
                        "name": "Writing Task",
                        "description": "Write content based on research",
                        "agent_id": "agent-2",
                        "dependencies": ["task-1"],
                    },
                ],
                "metadata": {
                    "created_at": "2023-01-01T00:00:00Z",
                    "processing_time": 2.5,
                    "llm_model": "gpt-4o-mini",
                },
            },
        }

        response = client.post(
            "/api/v1/chat-history/messages",
            json=complex_message,
            headers=mock_group_headers,
        )
        assert response.status_code == 201

        # Retrieve and verify the complex data
        response = client.get(
            f"/api/v1/chat-history/sessions/{session_id}/messages",
            headers=mock_group_headers,
        )
        assert response.status_code == 200
        messages = response.json()["messages"]
        assert len(messages) == 1

        saved_message = messages[0]
        assert saved_message["intent"] == "generate_crew"
        assert saved_message["confidence"] == "0.97"

        generation_result = saved_message["generation_result"]
        assert generation_result["crew_id"] == "crew-456"
        assert len(generation_result["agents"]) == 2
        assert len(generation_result["tasks"]) == 2
        assert generation_result["agents"][0]["name"] == "Research Agent"
        assert generation_result["tasks"][1]["dependencies"] == ["task-1"]
        assert generation_result["metadata"]["processing_time"] == 2.5

    @pytest.mark.asyncio
    async def test_intent_and_generation_result_variations(
        self, client, mock_group_headers
    ):
        """Test various intent and generation result combinations."""
        # Create session
        response = client.post(
            "/api/v1/chat-history/sessions/new", headers=mock_group_headers
        )
        session_id = response.json()["session_id"]

        # Test message with intent only
        message_intent_only = {
            "session_id": session_id,
            "message_type": "user",
            "content": "Create an agent",
            "intent": "generate_agent",
        }

        response = client.post(
            "/api/v1/chat-history/messages",
            json=message_intent_only,
            headers=mock_group_headers,
        )
        assert response.status_code == 201
        saved = response.json()
        assert saved["intent"] == "generate_agent"
        assert saved["confidence"] is None
        assert saved["generation_result"] is None

        # Test message with generation_result only
        message_result_only = {
            "session_id": session_id,
            "message_type": "assistant",
            "content": "Agent created",
            "generation_result": {"agent_id": "test-123"},
        }

        response = client.post(
            "/api/v1/chat-history/messages",
            json=message_result_only,
            headers=mock_group_headers,
        )
        assert response.status_code == 201
        saved = response.json()
        assert saved["generation_result"]["agent_id"] == "test-123"
        assert saved["intent"] is None

        # Test message with all optional fields
        message_complete = {
            "session_id": session_id,
            "message_type": "assistant",
            "content": "Complete message",
            "intent": "generate_task",
            "confidence": 0.87,
            "generation_result": {
                "task_id": "task-456",
                "metadata": {"processing_time": 1.5},
            },
        }

        response = client.post(
            "/api/v1/chat-history/messages",
            json=message_complete,
            headers=mock_group_headers,
        )
        assert response.status_code == 201
        saved = response.json()
        assert saved["intent"] == "generate_task"
        assert saved["confidence"] == "0.87"
        assert saved["generation_result"]["task_id"] == "task-456"
        assert saved["generation_result"]["metadata"]["processing_time"] == 1.5

        # Test message with minimal fields
        message_minimal = {
            "session_id": session_id,
            "message_type": "user",
            "content": "Minimal message",
        }

        response = client.post(
            "/api/v1/chat-history/messages",
            json=message_minimal,
            headers=mock_group_headers,
        )
        assert response.status_code == 201
        saved = response.json()
        assert saved["content"] == "Minimal message"
        assert saved["intent"] is None
        assert saved["confidence"] is None
        assert saved["generation_result"] is None

    @pytest.mark.asyncio
    async def test_large_content_handling(self, client, mock_group_headers):
        """Test handling of reasonably large message content."""
        # Create session
        response = client.post(
            "/api/v1/chat-history/sessions/new", headers=mock_group_headers
        )
        session_id = response.json()["session_id"]

        # Create reasonably large content (10KB)
        large_content = "x" * (10 * 1024)
        message = {
            "session_id": session_id,
            "message_type": "user",
            "content": large_content,
        }

        response = client.post(
            "/api/v1/chat-history/messages", json=message, headers=mock_group_headers
        )
        # Should succeed
        assert response.status_code == 201
        assert response.json()["content"] == large_content

    @pytest.mark.asyncio
    async def test_unicode_and_special_characters_handling(
        self, client, mock_group_headers
    ):
        """Test handling of unicode and special characters in messages."""
        # Create session
        response = client.post(
            "/api/v1/chat-history/sessions/new", headers=mock_group_headers
        )
        session_id = response.json()["session_id"]

        # Test various unicode and special characters
        special_content_tests = [
            "Hello 世界! 🌍 Testing unicode",
            "Special chars: !@#$%^&*()_+{}[]|\\:;\"'<>?,./",
            "Emoji test: 🚀🎉🔥💯🦄🌟⚡🎨🎯🏆",
            "Mathematical: ∑∫∞≠≤≥±√∏∆∇",
            "Right-to-left: مرحبا بالعالم العربي",
            "Mixed: ASCII + Unicode + 中文 + العربية + русский",
        ]

        for content in special_content_tests:
            message = {
                "session_id": session_id,
                "message_type": "user",
                "content": content,
            }

            response = client.post(
                "/api/v1/chat-history/messages",
                json=message,
                headers=mock_group_headers,
            )
            assert response.status_code == 201
            saved_message = response.json()
            assert saved_message["content"] == content

    @pytest.mark.asyncio
    async def test_generation_result_with_nested_structures(
        self, client, mock_group_headers
    ):
        """Test deeply nested generation result structures."""
        # Create session
        response = client.post(
            "/api/v1/chat-history/sessions/new", headers=mock_group_headers
        )
        session_id = response.json()["session_id"]

        # Create complex nested structure
        complex_generation_result = {
            "level1": {
                "level2": {
                    "level3": {
                        "level4": {
                            "deep_array": [
                                {"item": "test1", "nested": {"value": 123}},
                                {"item": "test2", "nested": {"value": 456}},
                            ],
                            "deep_string": "very deep value",
                        }
                    }
                }
            },
            "arrays": [
                [1, 2, [3, 4, [5, 6]]],
                {"complex": True, "nested_array": [{"a": 1}, {"b": 2}]},
            ],
            "mixed_types": {
                "string": "test",
                "number": 42,
                "boolean": True,
                "null_value": None,
                "float": 3.14159,
            },
        }

        message = {
            "session_id": session_id,
            "message_type": "assistant",
            "content": "Complex nested structure result",
            "generation_result": complex_generation_result,
        }

        response = client.post(
            "/api/v1/chat-history/messages", json=message, headers=mock_group_headers
        )
        assert response.status_code == 201

        # Verify structure is preserved
        saved_message = response.json()
        assert (
            saved_message["generation_result"]["level1"]["level2"]["level3"]["level4"][
                "deep_string"
            ]
            == "very deep value"
        )
        assert len(saved_message["generation_result"]["arrays"][1]["nested_array"]) == 2

    @pytest.mark.asyncio
    async def test_message_content_edge_cases(self, client, mock_group_headers):
        """Test edge cases for message content validation."""
        # Create session
        response = client.post(
            "/api/v1/chat-history/sessions/new", headers=mock_group_headers
        )
        session_id = response.json()["session_id"]

        # Test edge cases
        edge_cases = [
            ("a", 201),  # Single character should succeed
            ("a" * 10000, 201),  # Very long but reasonable content
            ("\\n\\t\\r", 201),  # Escaped characters
            ("null", 201),  # String "null"
            ("false", 201),  # String "false"
            ("   test   ", 201),  # Whitespace with content
        ]

        for content, expected_status in edge_cases:
            message = {
                "session_id": session_id,
                "message_type": "user",
                "content": content,
            }

            response = client.post(
                "/api/v1/chat-history/messages",
                json=message,
                headers=mock_group_headers,
            )
            assert response.status_code == expected_status
