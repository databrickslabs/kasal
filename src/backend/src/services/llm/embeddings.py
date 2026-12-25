"""Embeddings — a separate protocol from chat completions, and separate here too.

These calls do not go through the engine's LLM at all: they are direct HTTP POSTs
to an embeddings endpoint (Databricks serving / Ollama / Google / OpenAI), with
their own auth resolution, batching and circuit breaker. They shared a module
with chat-completion configuration only because both lived on ``LLMManager``,
which made llm_manager a third longer for readers who never touch embeddings.

Five knowledge/RAG services use them, all through ``LLMManager.get_embedding`` /
``get_embeddings`` — those remain the public entry points and delegate here.
"""

import dataclasses
import logging
from contextlib import asynccontextmanager
from typing import (
    TYPE_CHECKING,
    Any,
    AsyncIterator,
    Awaitable,
    Callable,
    Dict,
    List,
    Literal,
    Mapping,
    Optional,
    overload,
)

from src.core.logger import LoggerManager
from src.schemas.model_provider import ModelProvider
from src.services.llm.embedding_circuit import ProviderCircuit
from src.services.llm.endpoints import require_ollama_base_url
from src.services.llm.group_context import get_group_id_from_context
from src.services.settings.api_keys import ApiKeysService
from src.services.settings.engine_settings import setting as engine_setting
from src.utils.databricks_url_utils import DatabricksURLUtils

if TYPE_CHECKING:
    import aiohttp

    from src.utils.auth_context import AuthContext

logger = logging.getLogger(__name__)
embedding_logger = LoggerManager.get_instance().documentation_embedding

# Circuit breaker: after this many consecutive failures for a provider, fail fast
# instead of hammering a broken endpoint; reset after the cooldown.
_embedding_failures: Dict[str, Dict[str, float]] = {}
_EMBEDDING_FAILURE_THRESHOLD = 3
_CIRCUIT_RESET_SECONDS = 300
_circuit = ProviderCircuit(
    _embedding_failures,
    threshold=_EMBEDDING_FAILURE_THRESHOLD,
    reset_seconds=_CIRCUIT_RESET_SECONDS,
)

# Databricks auth methods that authenticate with headers rather than a PAT.
_HEADER_AUTH_METHODS = ("OBO", "OAuth")

Embedding = Optional[List[float]]


@overload
def _get_group_id_from_context(required: Literal[True] = ...) -> str: ...


@overload
def _get_group_id_from_context(required: bool) -> Optional[str]: ...


def _get_group_id_from_context(required: bool = True) -> Optional[str]:
    """Group id for multi-tenant isolation (see ``group_context``)."""
    return get_group_id_from_context(required=required)


def _uses_databricks(provider: str, embedding_model: str) -> bool:
    return provider == "databricks" or "databricks" in embedding_model


def _json_headers(headers: Dict[str, str]) -> Dict[str, str]:
    """A copy of ``headers`` that declares a JSON body."""
    request_headers = headers.copy()
    request_headers.setdefault("Content-Type", "application/json")
    return request_headers


def _bearer_headers(token: Optional[str]) -> Dict[str, str]:
    return {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}


@dataclasses.dataclass(frozen=True)
class _DatabricksCredentials:
    """OAuth/OBO headers or a PAT, plus the serving base URL they apply to."""

    headers: Optional[Dict[str, str]]
    api_key: Optional[str]
    api_base: Optional[str]

    @classmethod
    def from_auth(cls, auth: "AuthContext") -> "_DatabricksCredentials":
        headers: Optional[Dict[str, str]] = None
        api_key: Optional[str] = None
        if auth.auth_method in _HEADER_AUTH_METHODS:
            headers = auth.get_headers()  # OAuth/OBO: send its headers
        else:
            api_key = auth.token  # PAT
        api_base = DatabricksURLUtils.construct_llm_base_url(auth.workspace_url)
        return cls(headers=headers, api_key=api_key, api_base=api_base)

    @property
    def usable(self) -> bool:
        return bool(
            (self.headers and self.api_base) or (self.api_key and self.api_base)
        )

    def request_headers(self) -> Dict[str, str]:
        if self.headers:
            return _json_headers(self.headers)
        return _bearer_headers(self.api_key)


@dataclasses.dataclass(frozen=True)
class _EmbeddingRequest:
    """Where and how one Databricks embeddings call is sent."""

    url: str
    headers: Dict[str, str]
    body_model: Optional[str]
    timeout: "aiohttp.ClientTimeout"

    def payload(self, texts: List[str]) -> Dict[str, object]:
        # AI Gateway on -> the model goes in the body; off -> it is in the URL.
        payload: Dict[str, object] = {"input": texts}
        if self.body_model:
            payload["model"] = self.body_model
        return payload


async def _databricks_auth(model: str) -> Optional["AuthContext"]:
    """Unified Databricks auth (OBO -> OAuth -> PAT) for an embedding model."""
    from src.utils.databricks_app_auth import get_model_auth_context
    from src.utils.user_context import UserContext

    user_token = UserContext.get_user_token()
    return await get_model_auth_context(
        model,
        user_token=user_token,
        group_id=_get_group_id_from_context(required=False),
    )


async def _databricks_credentials(
    embedding_model: str,
) -> Optional[_DatabricksCredentials]:
    try:
        embedding_logger.info(
            "Attempting unified Databricks authentication for embeddings"
        )
        auth = await _databricks_auth(embedding_model)
        if not auth:
            embedding_logger.warning(
                "No Databricks authentication available for embeddings"
            )
            return None
        embedding_logger.info(
            f"Using Databricks {auth.auth_method} authentication for embeddings"
        )
        return _DatabricksCredentials.from_auth(auth)
    except ImportError as exc:
        # SECURITY: databricks_auth module is required - no fallback allowed
        embedding_logger.error(
            "Unified Databricks auth module not available for embeddings"
        )
        raise ImportError(
            "databricks_auth module is required for Databricks authentication"
        ) from exc


async def _read_databricks_vector(
    response: "aiohttp.ClientResponse", after_refresh: bool
) -> Embedding:
    """The first vector in a Databricks embeddings response (``data`` field)."""
    result = await response.json()
    if not ("data" in result and len(result["data"]) > 0):
        suffix = " after retry" if after_refresh else ""
        embedding_logger.warning(
            f"No embedding data found in Databricks response{suffix}"
        )
        return None
    embedding: List[float] = result["data"][0].get("embedding", result["data"][0])
    if after_refresh:
        embedding_logger.info("Successfully created embedding after token refresh")
    else:
        embedding_logger.info(
            f"Successfully created embedding with {len(embedding)} dimensions using direct Databricks API"
        )
    return embedding


async def _retry_after_refresh(
    session: "aiohttp.ClientSession",
    request: _EmbeddingRequest,
    texts: List[str],
    embedding_model: str,
) -> Embedding:
    """Re-resolve auth to pick up a refreshed token, then send the request again.

    This called an undefined ``get_databricks_auth_headers()`` — never imported
    here or in llm_manager, where this code used to live — so the retry raised
    NameError, was swallowed by the except below, and every 401 simply returned
    None. ``_databricks_auth`` is the same resolver used for the first attempt.
    """
    try:
        refreshed = await _databricks_auth(embedding_model)
        headers_result = refreshed.get_headers() if refreshed else None
        if not headers_result:
            error = None if refreshed else "no Databricks auth available"
            embedding_logger.error(f"Failed to refresh token: {error}")
            return None
        retry = dataclasses.replace(request, headers=_json_headers(headers_result))
        async with session.post(
            retry.url,
            headers=retry.headers,
            json=retry.payload(texts),
            timeout=retry.timeout,
        ) as retry_response:
            if retry_response.status == 200:
                return await _read_databricks_vector(retry_response, after_refresh=True)
            error_text = await retry_response.text()
            embedding_logger.error(
                f"Databricks embedding API error after retry {retry_response.status}: {error_text}"
            )
            return None
    except Exception as refresh_error:
        embedding_logger.error(f"Error refreshing token: {refresh_error}")
        return None


async def _post_databricks_embedding(
    text: str, embedding_model: str, credentials: _DatabricksCredentials
) -> Embedding:
    import aiohttp

    # AI Gateway on  -> /ai-gateway/mlflow/v1/embeddings (model in body)
    # AI Gateway off -> /serving-endpoints/<model>/invocations (model in path)
    workspace_url = DatabricksURLUtils.extract_workspace_from_endpoint(
        credentials.api_base
    )
    endpoint_url, body_model = DatabricksURLUtils.construct_embeddings_url(
        workspace_url, embedding_model
    )
    if endpoint_url is None:  # already logged; the request could not go out
        return None
    request = _EmbeddingRequest(
        url=endpoint_url,
        headers=credentials.request_headers(),
        body_model=body_model,
        timeout=aiohttp.ClientTimeout(
            total=float(engine_setting("embedding_request_timeout_seconds"))
        ),
    )
    texts = [text] if isinstance(text, str) else text
    from src.utils.aiohttp_session import shared_client_session

    async with shared_client_session() as session:
        async with session.post(
            request.url,
            headers=request.headers,
            json=request.payload(texts),
            timeout=request.timeout,
        ) as response:
            if response.status == 200:
                return await _read_databricks_vector(response, after_refresh=False)
            if response.status in (401, 403):
                embedding_logger.warning(
                    "Received 401/403 (token rejected), attempting to refresh token and retry"
                )
                return await _retry_after_refresh(
                    session, request, texts, embedding_model
                )
            error_text = await response.text()
            embedding_logger.error(
                f"Databricks embedding API error {response.status}: {error_text}"
            )
            return None


async def _databricks_embedding(text: str, embedding_model: str) -> Embedding:
    credentials = await _databricks_credentials(embedding_model)
    if credentials is None:
        return None

    # Check if we have either OAuth headers or API key + base URL
    if not credentials.usable:
        logger.warning(
            f"Missing Databricks credentials - OAuth headers: {bool(credentials.headers)}, API key: {bool(credentials.api_key)}, API base: {bool(credentials.api_base)}"
        )
        return None

    # Ensure model has databricks prefix
    if not embedding_model.startswith("databricks/"):
        embedding_model = f"databricks/{embedding_model}"

    try:
        return await _post_databricks_embedding(text, embedding_model, credentials)
    except Exception as e:
        embedding_logger.error(
            f"Error calling Databricks embedding API directly: {str(e)}"
        )
        return None


@asynccontextmanager
async def _post(
    url: str, payload: Mapping[str, object], headers: Optional[Dict[str, str]] = None
) -> AsyncIterator["aiohttp.ClientResponse"]:
    """POST ``payload`` as JSON on the shared session; yields the open response."""
    import aiohttp

    timeout_val = aiohttp.ClientTimeout(
        total=float(engine_setting("embedding_timeout_seconds"))
    )
    from src.utils.aiohttp_session import shared_client_session

    async with shared_client_session() as http_session:
        async with http_session.post(
            url, headers=headers, json=payload, timeout=timeout_val
        ) as resp:
            yield resp


async def _log_api_error(label: str, resp: "aiohttp.ClientResponse") -> None:
    error_text = await resp.text()
    embedding_logger.error(f"{label} embedding API error {resp.status}: {error_text}")


def _log_dimensions(embedding: List[float], label: str) -> None:
    embedding_logger.info(
        f"Successfully created embedding with {len(embedding)} dimensions using {label}"
    )


async def _ollama_embedding(text: str, embedding_model: str) -> Embedding:
    api_base = require_ollama_base_url()
    # Strip ollama/ prefix if present for the raw API call
    raw_model = embedding_model.removeprefix("ollama/")
    payload = {"model": raw_model, "input": text}
    async with _post(f"{api_base}/api/embed", payload) as resp:
        if resp.status != 200:
            await _log_api_error("Ollama", resp)
            return None
        result = await resp.json()
        embeddings_list = result.get("embeddings", [])
        if not embeddings_list:
            embedding_logger.warning("No embedding data in Ollama response")
            return None
        embedding: List[float] = embeddings_list[0]
        _log_dimensions(embedding, "Ollama")
        return embedding


async def _google_embedding(text: str, embedding_model: str) -> Embedding:
    group_id = _get_group_id_from_context()
    api_key = await ApiKeysService.get_provider_api_key(
        ModelProvider.GEMINI, group_id=group_id
    )
    if not api_key:
        embedding_logger.warning("No Google API key found for creating embeddings")
        return None

    # Strip gemini/ prefix if present
    raw_model = embedding_model.removeprefix("gemini/")
    url = f"https://generativelanguage.googleapis.com/v1beta/models/{raw_model}:embedContent?key={api_key}"
    payload = {
        "model": f"models/{raw_model}",
        "content": {"parts": [{"text": text}]},
    }
    async with _post(url, payload) as resp:
        if resp.status != 200:
            await _log_api_error("Google", resp)
            return None
        result = await resp.json()
        values: List[float] = result.get("embedding", {}).get("values", [])
        if not values:
            embedding_logger.warning("No embedding data in Google response")
            return None
        _log_dimensions(values, "Google")
        return values


async def _openai_embedding(text: str, embedding_model: str) -> Embedding:
    group_id = _get_group_id_from_context()
    api_key = await ApiKeysService.get_provider_api_key(
        ModelProvider.OPENAI, group_id=group_id
    )
    if not api_key:
        embedding_logger.warning(
            f"No OpenAI API key found for creating embeddings with group_id: {group_id}"
        )
        return None

    url = "https://api.openai.com/v1/embeddings"
    payload = {"model": embedding_model, "input": text}
    async with _post(url, payload, headers=_bearer_headers(api_key)) as resp:
        if resp.status != 200:
            await _log_api_error("OpenAI", resp)
            return None
        result = await resp.json()
        data = result.get("data", [])
        if not data:
            embedding_logger.warning("No embedding data in OpenAI response")
            return None
        embedding: List[float] = data[0].get("embedding", [])
        _log_dimensions(embedding, "OpenAI")
        return embedding


# Anything that is not Databricks, Ollama or Google is sent to OpenAI.
_KEYED_PROVIDERS: Dict[str, Callable[[str, str], Awaitable[Embedding]]] = {
    "ollama": _ollama_embedding,
    "google": _google_embedding,
}


async def _read_batch(
    response: "aiohttp.ClientResponse", batch: List[str]
) -> List[Embedding]:
    """One vector (or None) per text of ``batch`` from a 200 response's ``data``."""
    result = await response.json()
    data = result.get("data", [])
    try:
        data = sorted(data, key=lambda d: d.get("index", 0))
    except Exception as sort_err:
        embedding_logger.debug(
            "Could not sort embedding response by index: %s",
            sort_err,
        )
    if len(data) == len(batch):
        return [d.get("embedding", d) for d in data]
    embedding_logger.warning(
        f"Batch embedding size mismatch: got {len(data)} for {len(batch)}"
    )
    return [
        data[i].get("embedding") if i < len(data) else None for i in range(len(batch))
    ]


async def _embed_batch(
    session: "aiohttp.ClientSession", request: _EmbeddingRequest, batch: List[str]
) -> List[Embedding]:
    try:
        async with session.post(
            request.url,
            headers=request.headers,
            json=request.payload(batch),
            timeout=request.timeout,
        ) as response:
            if response.status == 200:
                return await _read_batch(response, batch)
            error_text = await response.text()
            embedding_logger.error(
                f"Batch embedding API error {response.status}: {error_text}"
            )
            return [None] * len(batch)
    except Exception as batch_err:
        embedding_logger.error(f"Batch embedding request failed: {batch_err}")
        return [None] * len(batch)


async def _databricks_batch_embeddings(
    texts: List[str], embedding_model: str, batch_size: int
) -> List[Embedding]:
    # Resolve auth ONCE for the whole file (this is the per-chunk cost we
    # are eliminating — each get_auth_context() opens a DB session).
    auth = await _databricks_auth(embedding_model)
    if not auth:
        embedding_logger.warning("No Databricks auth available for batch embeddings")
        return [None] * len(texts)

    if auth.auth_method in _HEADER_AUTH_METHODS:
        request_headers = _json_headers(auth.get_headers())
    else:
        request_headers = _bearer_headers(auth.token)

    # AI Gateway on  -> /ai-gateway/mlflow/v1/embeddings (model in body)
    # AI Gateway off -> /serving-endpoints/<model>/invocations (model in path)
    endpoint_url, body_model = DatabricksURLUtils.construct_embeddings_url(
        auth.workspace_url, embedding_model
    )
    if endpoint_url is None:  # already logged; every batch would fail the same way
        return [None] * len(texts)

    import aiohttp

    request = _EmbeddingRequest(
        url=endpoint_url,
        headers=request_headers,
        body_model=body_model,
        timeout=aiohttp.ClientTimeout(
            total=float(engine_setting("embedding_timeout_seconds"))
        ),
    )
    results: List[Embedding] = []
    from src.utils.aiohttp_session import shared_client_session

    async with shared_client_session() as session:
        for start in range(0, len(texts), batch_size):
            batch = texts[start : start + batch_size]
            results.extend(await _embed_batch(session, request, batch))
    return results


async def get_embeddings(
    texts: List[str],
    model: str = "databricks-gte-large-en",
    embedder_config: Optional[Dict[str, Any]] = None,
    batch_size: Optional[int] = None,
) -> List[Optional[List[float]]]:
    """
    Get embedding vectors for many texts efficiently.

    Resolves Databricks auth ONCE and sends texts in batched requests, instead
    of one auth lookup + one HTTP round-trip per text. Returns a list aligned
    with ``texts`` (None for any text that failed). For non-Databricks
    providers, falls back to sequential ``get_embedding`` calls.
    """
    if not texts:
        return []

    provider = "databricks"
    embedding_model = model
    if embedder_config:
        provider = embedder_config.get("provider", "databricks")
        embedding_model = embedder_config.get("config", {}).get("model", model)

    # Only the Databricks serving endpoint supports the batched payload here;
    # other providers fall back to the existing per-text path.
    if not _uses_databricks(provider, embedding_model):
        return [
            await get_embedding(t, model=model, embedder_config=embedder_config)
            for t in texts
        ]

    if batch_size is None:
        batch_size = int(engine_setting("embedding_batch_size"))

    try:
        return await _databricks_batch_embeddings(texts, embedding_model, batch_size)
    except Exception as e:
        embedding_logger.error(f"Error in batch embeddings: {e}")
        return [None] * len(texts)


async def get_embedding(
    text: str,
    model: str = "databricks-gte-large-en",
    embedder_config: Optional[Dict[str, Any]] = None,
) -> Optional[List[float]]:
    """
    Get an embedding vector for the given text using configurable embedder.

    Args:
        text: The text to create an embedding for
        model: The embedding model to use (can be overridden by embedder_config)
        embedder_config: Optional embedder configuration with provider and model settings

    Returns:
        List[float]: The embedding vector or None if creation fails
    """
    provider = "databricks"  # Default provider
    try:
        # Determine provider and model from embedder_config or defaults
        embedding_model = model
        if embedder_config:
            provider = embedder_config.get("provider", "databricks")
            embedding_model = embedder_config.get("config", {}).get("model", model)

        if _circuit.is_open(provider):
            return None

        embedding_logger.info(
            f"Creating embedding using provider: {provider}, model: {embedding_model}"
        )
        if _uses_databricks(provider, embedding_model):
            embedding = await _databricks_embedding(text, embedding_model)
        else:
            fetch = _KEYED_PROVIDERS.get(provider, _openai_embedding)
            embedding = await fetch(text, embedding_model)
        # A success closes the run of failures, for every provider (Databricks
        # used to skip this, so unrelated failures hours apart tripped it).
        if embedding is not None:
            _circuit.record_success(provider)
        return embedding

    except Exception as e:
        embedding_logger.error(f"Error creating embedding: {str(e)}")
        # Track failure for circuit breaker
        _circuit.record_failure(provider)
        return None
