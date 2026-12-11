"""The local-development CLI profile credential, renewed on every use.

A headless run names a Databricks CLI profile in ``KASAL_LOCAL_PROFILE``. The
token is asked from the Databricks SDK's own credential provider for that
profile each time it is needed. The SDK hands back its cached token until that
nears expiry and then fetches a fresh one, so a run longer than the CLI token's
lifetime keeps its access. No token is copied into the environment: a copy
taken at start is what expired after an hour, because every child process
inherits it unchanged.
"""

from __future__ import annotations

import logging
import threading
from typing import TYPE_CHECKING, Dict, Optional

from src.config.settings import settings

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


def profile_token(profile: str) -> str:
    """A current bearer token for ``profile``, renewed by the SDK when it has expired.

    Raises:
        RuntimeError: the profile cannot sign in or gives no bearer token. The
            message names the error type only: the SDK's text can quote a
            credential.
    """
    try:
        header = _profile_config(profile).authenticate().get("Authorization", "")
    except Exception as error:  # noqa: BLE001 - the SDK raises many types
        raise RuntimeError(
            f"the CLI profile could not sign in ({type(error).__name__})"
        ) from None
    if not header.startswith("Bearer "):
        raise RuntimeError("the CLI profile gives no bearer token")
    return str(header.removeprefix("Bearer "))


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
    except RuntimeError as error:
        logger.warning("[AUTH] Priority 2b: %s", error)
        return None
    logger.debug(
        "[AUTH] Priority 2b: token from the CLI profile (SDK credential provider)"
    )
    return token
