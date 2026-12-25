"""The embeddings circuit breaker counts CONSECUTIVE failures, for every provider.

Ollama, Google and OpenAI cleared a provider's failure count on success, but the
Databricks path never did. Databricks is the default provider, so failures hours
apart (a transient auth error now, another tomorrow) accumulated until a third
one opened the circuit and every embedding failed fast for five minutes, though
the calls in between had all succeeded.
"""

import time
from contextlib import asynccontextmanager
from unittest.mock import MagicMock, patch

import pytest

from src.services.llm import embeddings
from src.services.llm.embedding_circuit import ProviderCircuit


class _Response:
    def __init__(self, status, payload=None):
        self.status = status
        self._payload = payload or {}

    async def json(self):
        return self._payload

    async def text(self):
        return "error body"

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


class _Session:
    def __init__(self, response):
        self._response = response

    def post(self, url, headers=None, json=None, timeout=None):
        return self._response


@pytest.fixture
def failures():
    embeddings._embedding_failures.clear()
    yield embeddings._embedding_failures
    embeddings._embedding_failures.clear()


async def _databricks_embedding(auth_result):
    session = _Session(_Response(200, {"data": [{"embedding": [0.1, 0.2]}]}))

    @asynccontextmanager
    async def _shared_session():
        yield session

    async def _auth(*args, **kwargs):
        if isinstance(auth_result, Exception):
            raise auth_result
        return auth_result

    with (
        patch("src.utils.databricks_auth.get_auth_context", _auth),
        patch("src.utils.user_context.UserContext.get_user_token", return_value="t"),
        patch("src.utils.aiohttp_session.shared_client_session", _shared_session),
        patch.object(embeddings, "_get_group_id_from_context", return_value="g-1"),
        patch.object(
            embeddings.DatabricksURLUtils,
            "construct_llm_base_url",
            return_value="https://example.com/serving-endpoints",
        ),
        patch.object(
            embeddings.DatabricksURLUtils,
            "extract_workspace_from_endpoint",
            return_value="https://example.com",
        ),
        patch.object(
            embeddings.DatabricksURLUtils,
            "construct_embeddings_url",
            return_value=("https://example.com/embeddings", "m"),
        ),
    ):
        return await embeddings.get_embedding("hello")


@pytest.fixture
def databricks_auth():
    auth = MagicMock()
    auth.auth_method = "OBO"
    auth.workspace_url = "https://example.com"
    auth.get_headers.return_value = {"Authorization": "Bearer t"}
    return auth


@pytest.mark.asyncio
async def test_databricks_success_resets_the_failure_count(failures, databricks_auth):
    failures["databricks"] = {"count": 2, "last_failure": time.time()}

    assert await _databricks_embedding(databricks_auth) == [0.1, 0.2]

    assert failures["databricks"]["count"] == 0


@pytest.mark.asyncio
async def test_failures_separated_by_a_success_do_not_open_the_circuit(
    failures, databricks_auth
):
    for _ in range(2):
        assert await _databricks_embedding(RuntimeError("auth boom")) is None
    assert await _databricks_embedding(databricks_auth) == [0.1, 0.2]
    assert await _databricks_embedding(RuntimeError("auth boom")) is None

    # One failure since the last success: still closed, so the next call goes out.
    assert failures["databricks"]["count"] == 1
    assert await _databricks_embedding(databricks_auth) == [0.1, 0.2]


def _circuit(failures):
    return ProviderCircuit(failures, threshold=3, reset_seconds=300)


def test_circuit_opens_at_the_threshold_and_fails_fast():
    failures = {}
    circuit = _circuit(failures)
    for _ in range(3):
        assert circuit.is_open("p") is False
        circuit.record_failure("p")
    assert failures["p"]["count"] == 3
    assert circuit.is_open("p") is True


def test_circuit_closes_after_the_cooldown():
    failures = {"p": {"count": 5, "last_failure": time.time() - 301}}
    circuit = _circuit(failures)
    assert circuit.is_open("p") is False
    assert failures["p"] == {"count": 0, "last_failure": 0}


def test_record_success_only_touches_a_known_provider():
    failures = {"p": {"count": 2, "last_failure": 1.0}}
    circuit = _circuit(failures)
    circuit.record_success("q")
    circuit.record_success("p")
    assert failures == {"p": {"count": 0, "last_failure": 0}}


def test_embeddings_breaker_shares_the_module_failure_dict(failures):
    """Tests and callers reach the counts through ``embeddings._embedding_failures``."""
    assert embeddings._circuit.failures is embeddings._embedding_failures
    assert embeddings._circuit.threshold == embeddings._EMBEDDING_FAILURE_THRESHOLD
    assert embeddings._circuit.reset_seconds == embeddings._CIRCUIT_RESET_SECONDS
