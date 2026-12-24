"""The credential a Databricks call is made with: ``AuthContext`` and its renewer type.

A leaf of the auth chain. It imports nothing from ``src`` at module level, so
``databricks_auth``, ``credential_renewal`` and ``run_credential`` can all depend
on it without depending on each other.
"""

from typing import Callable, Dict, Optional

from databricks.sdk import WorkspaceClient

#: ``renewer(force) -> token``; ``force`` asks for a fresh sign-in, not the cache.
Renewer = Callable[[bool], str]


class AuthContext:
    """
    Authentication context containing all auth artifacts for a request.
    Provides token, headers, and environment management in a thread-safe manner.
    """

    def __init__(
        self,
        token: str,
        workspace_url: str,
        auth_method: str,  # "obo", "pat", "service_principal"
        user_identity: Optional[str] = None,
        renew: Optional[Renewer] = None,
    ):
        """
        Initialize authentication context.

        Args:
            token: Authentication token (PAT or OAuth token)
            workspace_url: Databricks workspace URL
            auth_method: Authentication method used ("obo", "pat", "service_principal")
            user_identity: Optional user identity (email or service principal ID)
        """
        self.token = token
        self.workspace_url = workspace_url.rstrip("/")
        if not self.workspace_url.startswith("https://"):
            self.workspace_url = f"https://{self.workspace_url}"
        self.auth_method = auth_method
        self.user_identity = user_identity
        # Asks for the token again on each use (CLI profile, SPN); None = static.
        self.renew = renew

    def get_headers(self) -> Dict[str, str]:
        """
        Get authentication headers for REST API calls.

        Returns:
            Dictionary with Authorization and Content-Type headers
        """
        return {
            "Authorization": f"Bearer {self.token}",
            "Content-Type": "application/json",
        }

    def get_mcp_headers(self, include_sse: bool = False) -> Dict[str, str]:
        """
        Get headers for MCP server calls with optional SSE headers.

        Args:
            include_sse: Whether to include Server-Sent Events headers

        Returns:
            Dictionary with MCP-appropriate headers
        """
        headers = self.get_headers()
        if include_sse:
            headers.update(
                {
                    "Accept": "text/event-stream",
                    "Cache-Control": "no-cache",
                    "Connection": "keep-alive",
                }
            )
        return headers

    def get_litellm_params(self) -> Dict[str, Optional[str]]:
        """
        Get parameters for liteLLM completion calls.
        Use these parameters instead of environment variables to avoid race conditions.

        Returns:
            Dictionary with api_key and api_base for litellm.completion()
        """
        from src.utils.databricks_url_utils import DatabricksURLUtils

        return {
            "api_key": self.token,
            "api_base": DatabricksURLUtils.construct_llm_base_url(self.workspace_url),
        }

    def get_workspace_client(self) -> WorkspaceClient:
        """
        Get WorkspaceClient using this auth context.

        Returns:
            Configured WorkspaceClient instance
        """
        # auth_type="pat" pins token auth explicitly: the SDK then ignores the
        # OAuth SP variables that may also be in the env, so nothing has to be
        # stripped from the process-global environment (issue #8).
        return WorkspaceClient(
            host=self.workspace_url, token=self.token, auth_type="pat"
        )

    def __repr__(self) -> str:
        return f"AuthContext(method={self.auth_method}, user={self.user_identity or 'service'})"
