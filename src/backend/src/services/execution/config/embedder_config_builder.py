"""
Embedder configuration builder for different providers.

Handles embedder setup for:
- Databricks (with custom authentication)
- OpenAI
- Google (Gemini)
- Ollama
- Other providers
"""

from typing import TYPE_CHECKING, Any, Dict, Optional, Tuple

from src.core.logger import LoggerManager
from src.utils.databricks_app import DatabricksAppInstallation
from src.utils.databricks_url_utils import DatabricksURLUtils

if TYPE_CHECKING:
    from src.utils.databricks_auth import AuthContext

from src.services.execution.config.databricks_embedding_function import (
    DatabricksEmbeddingFunction,
)

logger = LoggerManager.get_instance().crew


def _loggable_embedder(embedder: object) -> str:
    """An embedder config for the logs: provider and key NAMES, never values.

    These dicts carry the provider API key (``config.api_key``), and these log
    lines reach crew.log and the run's execution logs.
    """
    if not isinstance(embedder, dict):
        return "none"
    config = embedder.get("config")
    keys = sorted(config) if isinstance(config, dict) else []
    return f"provider={embedder.get('provider')} config_keys={keys}"


class EmbedderConfigBuilder:
    """Handles embedder configuration for different providers"""

    def __init__(self, config: Dict[str, Any], user_token: Optional[str] = None):
        """
        Initialize the EmbedderConfigBuilder

        Args:
            config: Crew configuration dictionary (must include group_id for multi-tenant isolation)
            user_token: Optional user access token for OBO authentication
        """
        self.config = config
        self.user_token = user_token
        self.custom_embedder = None
        self.embedder_config = None
        # SECURITY: Extract group_id from config for multi-tenant isolation
        self.group_id = config.get("group_id")

    def get_embedder_config_from_agents(self) -> Optional[Dict[str, Any]]:
        """
        Extract embedder configuration from agent configs

        Returns:
            Embedder configuration dict or None
        """
        embedder_config = None
        for agent_config in self.config.get("agents", []):
            if "embedder_config" in agent_config and agent_config["embedder_config"]:
                ec = agent_config["embedder_config"]
                if isinstance(ec, dict) and "provider" in ec:
                    embedder_config = ec
                    logger.info(
                        "Found valid embedder configuration: %s",
                        _loggable_embedder(embedder_config),
                    )
                    break
                else:
                    logger.warning(
                        "Found invalid embedder config (missing provider): keys=%s",
                        sorted(ec) if isinstance(ec, dict) else type(ec).__name__,
                    )

        # Default to Databricks if no valid config found
        if not embedder_config:
            embedder_config = {
                "provider": "databricks",
                "config": {"model": "databricks-gte-large-en"},
            }
            logger.info(
                "No valid embedder config found, using default Databricks configuration"
            )

        return embedder_config

    async def configure_embedder(
        self, crew_kwargs: Dict[str, Any]
    ) -> Tuple[Dict[str, Any], Any, Any]:
        """
        Configure embedder based on provider

        Args:
            crew_kwargs: Crew keyword arguments to update

        Returns:
            Tuple of (updated crew_kwargs, custom_embedder, embedder_config)
        """
        embedder_config = self.get_embedder_config_from_agents()
        if not embedder_config:
            return crew_kwargs, None, None

        provider = embedder_config.get("provider", "openai")
        config = embedder_config.get("config", {})

        if provider == "databricks":
            crew_kwargs, custom_embedder, emb_config = (
                await self._configure_databricks_embedder(crew_kwargs, config)
            )
            self.custom_embedder = custom_embedder
            self.embedder_config = emb_config
            # No Databricks embedder means no implicit embedder at all: the crew's
            # memory is disabled for the run, with one warning, by CrewMemoryService.
            # A local Ollama fallback used to stand in here, and it failed on every
            # memory lookup when no Ollama server was running. An embedder the user
            # configured explicitly (the provider branches below) is still honoured.
        elif provider == "openai":
            crew_kwargs = await self._configure_openai_embedder(crew_kwargs, config)
            self.embedder_config = crew_kwargs.get("embedder")
        elif provider == "ollama":
            crew_kwargs = self._configure_ollama_embedder(crew_kwargs, config)
            self.embedder_config = crew_kwargs.get("embedder")
        elif provider == "google":
            crew_kwargs = await self._configure_google_embedder(crew_kwargs, config)
            self.embedder_config = crew_kwargs.get("embedder")
        elif provider != "databricks":
            # Other providers - pass through config as-is
            crew_kwargs["embedder"] = embedder_config
            logger.info(
                "Configured CrewAI embedder for %s: %s",
                provider,
                _loggable_embedder(crew_kwargs["embedder"]),
            )
            self.embedder_config = crew_kwargs.get("embedder")

        logger.info(
            "Final embedder configuration: %s",
            _loggable_embedder(crew_kwargs.get("embedder")),
        )

        return crew_kwargs, self.custom_embedder, self.embedder_config

    async def _configure_databricks_embedder(
        self, crew_kwargs: Dict[str, Any], config: Dict[str, Any]
    ) -> Tuple[Dict[str, Any], Any, Any]:
        """Configure Databricks embedder with custom authentication.

        The embedder keeps the sign-in it opened with, not a token: it asks for a
        fresh one on each call (see ``databricks_embedding_function``).
        """
        try:
            from src.services.settings.api_keys import ApiKeysService
            from src.utils.databricks_app_auth import is_installed_model

            databricks_key = None
            logger.info("Using unified Databricks auth for embeddings")
            logger.info(
                f"User token available: {bool(self.user_token)}, token length: {len(self.user_token) if self.user_token else 0}"
            )
            model_name = config.get("model", "databricks-gte-large-en")
            installed_model = is_installed_model(model_name)
            auth, error = await self._resolve_auth(model_name, installed_model)
            if error:
                logger.info(f"Unified auth unavailable for embeddings: {error}")
                # SECURITY: Pass group_id for multi-tenant isolation
                databricks_key = await ApiKeysService.get_provider_api_key(
                    "DATABRICKS", group_id=self.group_id
                )

            if not databricks_key and auth is None:
                logger.info("No Databricks sign-in available for embeddings")
                return crew_kwargs, None, None

            # Get Databricks endpoint
            databricks_endpoint = (
                DatabricksAppInstallation.from_env().host
                if installed_model
                else await self._get_databricks_endpoint()
            )
            if not databricks_endpoint:
                logger.error(
                    "No Databricks endpoint found for embeddings - cannot create embedder"
                )
                raise Exception("No Databricks workspace URL available for embeddings")

            # Construct URLs (encodes the workspace; the embedding function re-derives
            # the workspace and picks serving-endpoints vs AI Gateway per the toggle)
            api_base_url = DatabricksURLUtils.construct_llm_base_url(
                databricks_endpoint
            )
            if not api_base_url:
                logger.error(
                    f"Failed to construct LLM base URL from workspace: {databricks_endpoint}"
                )
                raise Exception("Failed to construct LLM base URL")

            logger.info(
                f"Databricks embedding api_base: {api_base_url}, model: {model_name}"
            )
            databricks_embedder = DatabricksEmbeddingFunction(
                api_key=databricks_key,
                api_base=api_base_url,
                model=model_name,
                auth=auth,
                user_token=self.user_token,
            )
            embedder_config = {
                "provider": "custom",
                "config": {"embedder": databricks_embedder},
            }
            logger.info(
                "Databricks custom embedder stored for DEFAULT backend manual memory configuration"
            )
            return crew_kwargs, databricks_embedder, embedder_config

        except Exception as e:
            logger.error(f"Error configuring Databricks embedder: {e}")
            return crew_kwargs, None, None

    async def _resolve_auth(
        self, model_name: str, installed_model: bool
    ) -> Tuple[Optional["AuthContext"], Optional[str]]:
        """The sign-in for the embedding endpoint, or the reason there is none."""
        from src.utils.databricks_app_auth import get_model_auth_context

        if installed_model:
            auth = await get_model_auth_context(model_name, group_id=self.group_id)
            if auth is None:
                return None, "App authentication is unavailable"
            return auth, None
        # The credential chain the LLM calls use (group PAT, the local dev token,
        # then service principal). A header-only chain that never tries a PAT left
        # a working sign-in unseen here, so embeddings fell through to the default
        # embedder on every run that had one.
        from src.utils.databricks_auth import get_auth_context

        auth = await get_auth_context(
            user_token=self.user_token, group_id=self.group_id
        )
        if auth is None:
            return None, "No Databricks authentication available"
        return auth, None

    async def _get_databricks_endpoint(self) -> Optional[str]:
        """Get Databricks endpoint from unified auth, database, or environment"""
        import os

        databricks_endpoint: Optional[str] = ""

        # Try unified auth first (pass user_token for OBO auth)
        try:
            from src.utils.databricks_auth import get_auth_context

            auth = await get_auth_context(user_token=self.user_token)
            if auth and auth.workspace_url:
                databricks_endpoint = auth.workspace_url
                logger.info(
                    f"Using workspace URL from unified {auth.auth_method} auth for embeddings: {databricks_endpoint}"
                )
            else:
                logger.warning(f"get_auth_context() returned: {auth}")
        except Exception as e:
            logger.error(
                f"Failed to get unified auth for embeddings: {e}", exc_info=True
            )

        # If no endpoint, get from database
        if not databricks_endpoint:
            try:
                from src.services.databricks.workspace.config_provider import (
                    DatabricksConfigProvider,
                )

                db_config = await DatabricksConfigProvider.get()
                if db_config and db_config.workspace_url:
                    databricks_endpoint = DatabricksURLUtils.normalize_workspace_url(
                        db_config.workspace_url
                    )
                    if databricks_endpoint:
                        logger.info(
                            f"Using Databricks workspace URL from database: {databricks_endpoint}"
                        )
            except Exception as e:
                logger.warning(
                    f"Could not get Databricks workspace URL from database: {e}"
                )

        # Fallback: check DATABRICKS_HOST environment variable directly
        # This is set by Databricks Apps runtime and may not have https:// prefix
        if not databricks_endpoint:
            host = os.environ.get("DATABRICKS_HOST")
            if host:
                host = host.rstrip("/")
                if not host.startswith("https://"):
                    host = f"https://{host}"
                databricks_endpoint = host
                logger.info(
                    f"Using workspace URL from DATABRICKS_HOST env var for embeddings: {databricks_endpoint}"
                )

        return databricks_endpoint

    async def _configure_openai_embedder(
        self, crew_kwargs: Dict[str, Any], config: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Configure OpenAI embedder"""
        try:
            from src.services.settings.api_keys import ApiKeysService

            # SECURITY: Pass group_id for multi-tenant isolation
            openai_key = await ApiKeysService.get_provider_api_key(
                "OPENAI", group_id=self.group_id
            )
            if openai_key:
                crew_kwargs["embedder"] = {
                    "provider": "openai",
                    "config": {
                        "api_key": openai_key,
                        "model": config.get("model", "text-embedding-3-large"),
                    },
                }
                logger.info(
                    "Configured CrewAI embedder for OpenAI: %s",
                    _loggable_embedder(crew_kwargs["embedder"]),
                )
        except Exception as e:
            logger.error(f"Error configuring OpenAI embedder: {e}")

        return crew_kwargs

    def _configure_ollama_embedder(
        self, crew_kwargs: Dict[str, Any], config: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Configure Ollama embedder"""
        from src.services.llm.endpoints import (
            DEFAULT_OLLAMA_EMBED_MODEL,
            ollama_base_url,
        )

        crew_kwargs["embedder"] = {
            "provider": "ollama",
            "config": {
                "model": config.get("model", DEFAULT_OLLAMA_EMBED_MODEL),
                # The embedder's own url, else the Ollama host from
                # services/llm/endpoints. chromadb's OllamaEmbeddingFunction
                # normalizes a trailing /api/embeddings, so either form works.
                "url": config.get("url") or ollama_base_url(),
            },
        }
        logger.info(
            "Configured CrewAI embedder for Ollama: %s",
            _loggable_embedder(crew_kwargs["embedder"]),
        )
        return crew_kwargs

    async def _configure_google_embedder(
        self, crew_kwargs: Dict[str, Any], config: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Configure Google (Gemini) embedder"""
        try:
            from src.schemas.model_provider import ModelProvider
            from src.services.settings.api_keys import ApiKeysService

            # SECURITY: Pass group_id for multi-tenant isolation
            google_key = await ApiKeysService.get_provider_api_key(
                ModelProvider.GEMINI, group_id=self.group_id
            )
            if google_key:
                crew_kwargs["embedder"] = {
                    "provider": "google",
                    "config": {
                        "api_key": google_key,
                        "model": config.get("model", "text-embedding-004"),
                    },
                }
                logger.info(
                    "Configured CrewAI embedder for Google: %s",
                    _loggable_embedder(crew_kwargs["embedder"]),
                )
        except Exception as e:
            logger.error(f"Error configuring Google embedder: {e}")

        return crew_kwargs
