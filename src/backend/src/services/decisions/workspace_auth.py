"""The workspace's own Databricks credential, resolved for a decision.

Shared by the decision settings (is the workspace ready?) and the credential
lookup (what does the call spend?). It lives in its own module so that
``settings`` and ``credentials`` can both use it without importing each other.
"""

from src.services.decisions.provider import WorkspaceCredential


def _user_token() -> str | None:
    """The request's OBO token, when this task runs on behalf of a user."""
    try:
        from src.utils.user_context import UserContext

        token = UserContext.get_user_token()
        if not token:
            context = UserContext.get_group_context()
            token = getattr(context, "access_token", None) if context else None
        return token if isinstance(token, str) and token else None
    except Exception:  # noqa: BLE001 — no user context (a worker, a unit test)
        return None


async def workspace_credential(group_id: str) -> WorkspaceCredential | None:
    """The workspace's Databricks host and bearer, or None when either is missing.

    OBO first, then the service principal when configured, then the workspace's PAT
    (looked up under ``group_id`` only, so another workspace's token is never used,
    and only when no service principal is configured).
    """
    from src.utils.databricks_auth import get_auth_context

    auth = await get_auth_context(user_token=_user_token(), group_id=group_id)
    if auth is None or not auth.token or not auth.workspace_url:
        return None
    return WorkspaceCredential(token=auth.token, host=auth.workspace_url)
