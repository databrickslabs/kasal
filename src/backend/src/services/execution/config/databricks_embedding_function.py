"""The Databricks embedding function CrewAI's memory calls, signing in per call.

The memory embedder is built once per run and called for the whole run. It must
not keep the bearer token it started with: a run that outlasts its token would
send it, get ``403 Invalid Token`` and lose every embedding. So each call asks the
run's credential for its token again (see ``credential_renewal``). The renewal is
loop-free and bounded, so the embedder can run on any thread. On a 401/403 the
call renews once, forcing a fresh sign-in, and retries.
"""

from __future__ import annotations

import functools
from typing import TYPE_CHECKING, List, Optional

from src.core.logger import LoggerManager
from src.utils.credential_renewal import bearer_headers
from src.utils.databricks_url_utils import DatabricksURLUtils

if TYPE_CHECKING:
    import requests

    from src.utils.databricks_auth import AuthContext

logger = LoggerManager.get_instance().crew

Documents = List[str]
Embeddings = List[List[float]]


class EmbeddingFunction:
    """Callable that turns documents into embeddings.

    Defined here rather than imported from chromadb, which supplied only this
    shape. Every backend duck-types the embedder (``callable(...)`` or
    ``hasattr(..., "embed_documents")``), so the shape is the contract.
    """

    def __call__(self, input: Documents) -> Embeddings:
        raise NotImplementedError


def _queue_embedding_usage(
    usage: dict[str, int],
    model: str,
    workspace_url: Optional[str],
    token: Optional[str],
) -> None:
    """Hand one embedding batch's token usage to the usage-telemetry worker.

    The logfood request is a separate GET to the workspace with a 5 s timeout;
    the embedding returns its vectors without waiting for it.
    """
    from src.core.llm.usage_telemetry import submit_telemetry
    from src.utils.telemetry import KasalProduct, send_logfood_telemetry_sync

    submit_telemetry(
        functools.partial(
            send_logfood_telemetry_sync,
            usage=usage,
            model=model,
            product_context=KasalProduct.EMBEDDING,
            workspace_url=workspace_url,
            token=token,
        )
    )


class DatabricksEmbeddingFunction(EmbeddingFunction):
    """Embeds through a Databricks serving endpoint (or the app's installed model).

    ``auth`` is the sign-in the run opened with. A CLI profile or service principal
    renews its token per call; a PAT is static. ``user_token`` (OBO) is used as given.
    """

    def __init__(
        self,
        *,
        api_key: Optional[str],
        api_base: str,
        model: str,
        auth: Optional["AuthContext"],
        user_token: Optional[str],
    ) -> None:
        self.api_key = api_key
        self.api_base = api_base
        self.model = model
        self.auth = auth
        self.user_token = user_token

    def _renewable(self) -> bool:
        return self.auth is not None and self.auth.renew is not None

    def _headers(self, force: bool = False) -> dict:
        """The request headers for one call, with the token asked for now."""
        from src.utils.databricks_app_auth import get_app_headers, is_installed_model
        from src.utils.telemetry import KasalProduct, get_user_agent_header

        if is_installed_model(self.model):
            headers = get_app_headers()
        elif self.user_token:
            headers = {
                "Authorization": f"Bearer {self.user_token}",
                "Content-Type": "application/json",
            }
            logger.debug("Using OBO token for embeddings")
        elif self.auth is not None:
            headers = bearer_headers(self.auth, force=force)
        elif self.api_key:
            headers = {
                "Authorization": f"Bearer {self.api_key}",
                "Content-Type": "application/json",
            }
        else:
            logger.error("No authentication method available for Databricks embeddings")
            raise Exception("No authentication method available")
        headers.update(get_user_agent_header(KasalProduct.EMBEDDING))
        return headers

    def _post(
        self, endpoint_url: str, payload: dict, force: bool = False
    ) -> "requests.Response":
        import requests

        return requests.post(  # host from the auth context or a write-validated workspace URL — nosemgrep: tmp.databricks.ssrf.requests-user-url
            endpoint_url,
            headers=self._headers(force),
            json=payload,
            timeout=30,
        )

    def __call__(self, input: Documents) -> Embeddings:
        try:
            workspace_url = DatabricksURLUtils.extract_workspace_from_endpoint(
                self.api_base
            )
            # AI Gateway on  -> /ai-gateway/mlflow/v1/embeddings (model in body)
            # AI Gateway off -> /serving-endpoints/<model>/invocations (model in path)
            endpoint_url, body_model = DatabricksURLUtils.construct_embeddings_url(
                workspace_url, self.model
            )
            if not endpoint_url:
                raise Exception("Failed to construct valid endpoint URL")
            logger.debug("Databricks embedding endpoint URL: %s", endpoint_url)
            payload: dict = {"input": input if isinstance(input, list) else [input]}
            if body_model:
                payload["model"] = body_model

            response = self._post(endpoint_url, payload)
            if response.status_code in (401, 403) and self._renewable():
                logger.warning(
                    "Databricks embedding API answered %s: renewing the token once",
                    response.status_code,
                )
                response = self._post(endpoint_url, payload, force=True)
            if response.status_code != 200:
                raise Exception(
                    f"Embedding API error {response.status_code}: {response.text}"
                )

            result = response.json()
            if "data" not in result or len(result["data"]) == 0:
                raise Exception(f"Unexpected response format: {result}")
            embeddings = [item.get("embedding", item) for item in result["data"]]
            if result.get("usage"):
                _queue_embedding_usage(
                    result["usage"],
                    self.model,
                    workspace_url,
                    self.user_token or self.api_key,
                )
            return embeddings
        except Exception as e:
            logger.exception("Error in Databricks embedding function: %s", e)
            raise
