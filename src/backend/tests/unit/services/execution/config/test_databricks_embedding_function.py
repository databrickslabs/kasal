"""The memory embedder signs in per call, so a long run keeps embedding."""

import pytest

from src.services.execution.config import databricks_embedding_function as embedding
from src.services.execution.config.databricks_embedding_function import (
    DatabricksEmbeddingFunction,
)
from src.utils.databricks_auth import AuthContext

API_BASE = "https://example.com"


class FakeResponse:
    def __init__(self, status: int, body: dict | None = None) -> None:
        self.status_code = status
        self._body = body or {}
        self.text = "Invalid Token" if status == 403 else ""

    def json(self) -> dict:
        return self._body


OK = {"data": [{"embedding": [0.1, 0.2]}]}


class FakePost:
    """Answers each call from ``replies`` and records the bearer it was sent with."""

    def __init__(self, replies: list[FakeResponse]) -> None:
        self.replies = list(replies)
        self.bearers: list[str] = []

    def __call__(self, url, headers=None, json=None, timeout=None):
        self.bearers.append(headers["Authorization"])
        return self.replies.pop(0)


@pytest.fixture(autouse=True)
def no_telemetry(monkeypatch):
    monkeypatch.setattr(embedding, "_queue_embedding_usage", lambda *a, **k: None)
    monkeypatch.setattr(
        "src.utils.databricks_app_auth.is_installed_model", lambda model: False
    )


def _embedder(auth):
    return DatabricksEmbeddingFunction(
        api_key=None,
        api_base=API_BASE,
        model="databricks-gte-large-en",
        auth=auth,
        user_token=None,
    )


def test_a_renewable_token_is_asked_again_for_every_call(monkeypatch):
    tokens = iter(["t-1", "t-2"])
    auth = AuthContext(
        token="t-0",
        workspace_url=API_BASE,
        auth_method="pat",
        renew=lambda force: next(tokens),
    )
    post = FakePost([FakeResponse(200, OK), FakeResponse(200, OK)])
    monkeypatch.setattr("requests.post", post)

    embedder = _embedder(auth)
    embedder(["a"])
    embedder(["b"])

    assert post.bearers == ["Bearer t-1", "Bearer t-2"]


def test_a_403_renews_the_token_once_and_retries(monkeypatch):
    renewals = []

    def renew(force):
        renewals.append(force)
        return "t-renewed" if force else "t-old"

    auth = AuthContext(
        token="t-old",
        workspace_url=API_BASE,
        auth_method="pat",
        renew=renew,
    )
    post = FakePost([FakeResponse(403), FakeResponse(200, OK)])
    monkeypatch.setattr("requests.post", post)

    assert _embedder(auth)(["a"]) == [[0.1, 0.2]]
    assert post.bearers == ["Bearer t-old", "Bearer t-renewed"]
    assert renewals == [False, True]


def test_a_second_403_after_the_renewal_is_reported_not_retried_again(monkeypatch):
    auth = AuthContext(
        token="t",
        workspace_url=API_BASE,
        auth_method="pat",
        renew=lambda force: "t",
    )
    post = FakePost([FakeResponse(403), FakeResponse(403)])
    monkeypatch.setattr("requests.post", post)

    with pytest.raises(Exception, match="Embedding API error 403"):
        _embedder(auth)(["a"])
    assert len(post.bearers) == 2


def test_a_static_pat_is_not_retried_on_403(monkeypatch):
    auth = AuthContext(token="dapi-static", workspace_url=API_BASE, auth_method="pat")
    post = FakePost([FakeResponse(403)])
    monkeypatch.setattr("requests.post", post)

    with pytest.raises(Exception, match="Embedding API error 403"):
        _embedder(auth)(["a"])
    assert post.bearers == ["Bearer dapi-static"]


def test_an_obo_user_token_is_sent_as_given(monkeypatch):
    post = FakePost([FakeResponse(200, OK)])
    monkeypatch.setattr("requests.post", post)
    embedder = DatabricksEmbeddingFunction(
        api_key=None,
        api_base=API_BASE,
        model="databricks-gte-large-en",
        auth=None,
        user_token="obo-user",
    )

    embedder(["a"])

    assert post.bearers == ["Bearer obo-user"]
