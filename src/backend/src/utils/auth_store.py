"""The database reads the Databricks auth chain needs, as a port.

``utils`` is the bottom layer: it may not import ``db`` or ``services``, yet the
auth chain has to read the workspace configuration, a group's PAT and a user's
group memberships from the database. This module is the seam. The chain depends
on the ``AuthStore`` protocol below; ``services/settings/auth_store.py`` provides
the implementation, and every process that can reach the chain registers it.

FAIL-CLOSED. There is no default implementation and no fallback. Reading the
store while nothing is registered raises ``AuthStoreNotRegistered``. The auth
chain lets that error propagate instead of treating it as "no PAT" or "no
workspace", so a process that forgot to register stops loudly instead of quietly
authenticating with environment variables or refusing identities it should map.

This module imports nothing from ``src``.
"""

from dataclasses import dataclass
from typing import Optional, Protocol, Sequence, Tuple


class AuthStoreNotRegistered(RuntimeError):
    """No auth store is registered in this process. The message names the fix."""


@dataclass(frozen=True)
class WorkspaceSettings:
    """The workspace fields the auth chain reads from the Databricks configuration row."""

    workspace_url: Optional[str]
    ai_gateway_enabled: bool


class AuthUser(Protocol):
    """The user fields the auth chain reads (satisfied by ``models.user.User``)."""

    @property
    def id(self) -> str: ...

    @property
    def email(self) -> str: ...

    @property
    def is_system_admin(self) -> bool: ...


class AuthGroup(Protocol):
    """The group fields the auth chain reads (satisfied by ``models.group.Group``)."""

    @property
    def id(self) -> str: ...


#: ``(user, [(group, role), ...])``; the user is None when it cannot be resolved.
Membership = Tuple[Optional[AuthUser], Sequence[Tuple[AuthGroup, str]]]


class AuthStore(Protocol):
    """Everything ``utils`` reads from the database for authentication."""

    async def workspace_settings(self) -> Optional[WorkspaceSettings]:
        """The group-independent Databricks configuration; None when none is saved."""
        ...

    async def pat_for_group(self, group_id: str) -> Optional[str]:
        """The decrypted PAT stored for ONE group (DATABRICKS_TOKEN, then DATABRICKS_API_KEY)."""
        ...

    async def memberships(self, email: str) -> Membership:
        """The user and their groups with roles for ``email``, creating the user if needed.

        Returns ``(None, [])`` when the user cannot be resolved.
        """
        ...


_store: Optional[AuthStore] = None

_NOT_REGISTERED = (
    "No Databricks auth store is registered in this process. Call "
    "src.services.settings.auth_store.register_service_auth_store() at the "
    "process entry point (the API app, the crew/flow subprocess bootstrap, "
    "seeders, scripts, tests) before any auth read."
)


def register_auth_store(store: AuthStore) -> None:
    """Make ``store`` the process's auth store. Called once per entry point."""
    global _store
    _store = store


def registered_auth_store() -> Optional[AuthStore]:
    """The registered store, or None. For callers that restore a prior registration."""
    return _store


def clear_auth_store() -> None:
    """Forget the registered store. Tests use this to exercise the fail-closed path."""
    global _store
    _store = None


def auth_store() -> AuthStore:
    """The registered store.

    Raises:
        AuthStoreNotRegistered: nothing was registered in this process.
    """
    if _store is None:
        raise AuthStoreNotRegistered(_NOT_REGISTERED)
    return _store
