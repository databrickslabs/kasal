"""The local-development CLI profile credential, renewed on every use.

A headless run names a Databricks CLI profile in ``KASAL_LOCAL_PROFILE``. The
token is asked from the Databricks SDK's own credential provider for that
profile each time it is needed. The SDK hands back its cached token until that
nears expiry and then fetches a fresh one, so a run longer than the CLI token's
lifetime keeps its access. No token is copied into the environment: a copy
taken at start is what expired after an hour, because every child process
inherits it unchanged.

Nothing here touches the database or an event loop; see ``credential_renewal``.
"""

from __future__ import annotations

import logging
import threading
from typing import TYPE_CHECKING, Dict, Optional

from src.config.settings import settings
from src.utils.auth_context import Renewer
from src.utils.credential_renewal import RenewalError

if TYPE_CHECKING:
    from databricks.sdk.core import Config

logger = logging.getLogger(__name__)

_configs: Dict[str, "Config"] = {}
_configs_lock = threading.Lock()


def _profile_config(profile: str) -> "Config":
    """One SDK configuration per profile, kept for the life of the process."""
    with _configs_lock:
        config = _configs.get(profile)
        if config is None:
            from databricks.sdk.core import Config

            config = Config(profile=profile)
            _configs[profile] = config
        return config


def _forget_profile_config(profile: str) -> None:
    """Drop the cached SDK configuration so the next sign-in starts from scratch."""
    with _configs_lock:
        _configs.pop(profile, None)


def profile_token(profile: str, *, force: bool = False) -> str:
    """A current bearer token for ``profile``, renewed by the SDK when it has expired.

    ``force`` discards the cached SDK configuration first; it is used once after a
    401/403 that suggests the token was revoked before its stated expiry.

    Raises:
        RenewalError: the profile cannot sign in or gives no bearer token. The
            message names the error type only: the SDK's text can quote a
            credential.
    """
    if force:
        _forget_profile_config(profile)
    try:
        header = _profile_config(profile).authenticate().get("Authorization", "")
    except Exception as error:  # noqa: BLE001 - the SDK raises many types
        raise RenewalError(
            f"the CLI profile could not sign in ({type(error).__name__})"
        ) from None
    if not header.startswith("Bearer "):
        raise RenewalError("the CLI profile gives no bearer token")
    return str(header.removeprefix("Bearer "))


def profile_renewer(profile: str) -> Renewer:
    """A renewer for ``profile``: each call asks the SDK again (see ``profile_token``)."""
    return lambda force: profile_token(profile, force=force)


def local_profile_token() -> Optional[str]:
    """The token of the configured CLI profile, or ``None`` when there is none.

    ``None`` also when the profile cannot sign in: the caller then moves on to
    the next credential, as it does without a profile.
    """
    profile = settings.KASAL_LOCAL_PROFILE.strip()
    if not profile:
        return None
    try:
        token = profile_token(profile)
    except RenewalError as error:
        logger.warning("[AUTH] Priority 2b: %s", error)
        return None
    logger.debug(
        "[AUTH] Priority 2b: token from the CLI profile (SDK credential provider)"
    )
    return token
