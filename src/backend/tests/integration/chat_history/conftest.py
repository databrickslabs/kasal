"""Client, tenant headers and sample messages for the chat history workflow tests."""

import pytest
from fastapi.testclient import TestClient

from src.core.local_dev_auth import LocalDevAuthMiddleware
from src.main import app


@pytest.fixture
def client(chat_db):
    """Create test client for integration tests.

    LocalDevAuthMiddleware is stripped so that requests without auth headers
    carry no identity at all, exercising the real contract -- get_group_context
    fails closed with HTTP 401 -- instead of the local-dev convenience fallback
    that injects a synthetic dev@localhost identity.
    """
    original_middleware = list(app.user_middleware)
    app.user_middleware = [
        m for m in app.user_middleware if m.cls is not LocalDevAuthMiddleware
    ]
    app.middleware_stack = app.build_middleware_stack()
    try:
        yield TestClient(app)
    finally:
        app.user_middleware = original_middleware
        app.middleware_stack = app.build_middleware_stack()


@pytest.fixture
def mock_group_headers():
    """Mock group headers for multi-tenant testing."""
    return {
        "X-Auth-Request-Email": "testuser@company.com",
        "X-Auth-Request-Access-Token": "test-access-token",
    }


@pytest.fixture
def sample_chat_message():
    """Sample chat message data."""
    return {
        "session_id": "session-123",
        "message_type": "user",
        "content": "Create an agent that can analyze financial data",
        "intent": "generate_agent",
        "confidence": 0.95,
        "generation_result": {
            "agent_name": "Financial Analyst",
            "role": "Data Analyst",
            "tools": ["python", "pandas", "matplotlib"],
        },
    }


@pytest.fixture
def sample_assistant_message():
    """Sample assistant message data."""
    return {
        "session_id": "session-123",
        "message_type": "assistant",
        "content": "I've created a financial analyst agent for you",
        "intent": "generate_agent",
        "confidence": 0.98,
        "generation_result": {"agent_id": "agent-456", "created": True},
    }
