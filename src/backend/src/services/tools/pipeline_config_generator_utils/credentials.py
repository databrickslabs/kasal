"""The Power BI credential sets of a config-gen run, and their tokens (shared AadService).

Same auth path as the UC Metric View Generator: an explicit ``auth_method`` is honoured,
otherwise Service Principal is tried first, then Service Account.
"""

import logging
from dataclasses import dataclass
from typing import Optional

from src.services.tools.pipeline_config_generator_utils.inputs import ConfigGenInputs

logger = logging.getLogger("src.services.tools.pipeline_config_generator_tool")


@dataclass(frozen=True)
class PbiCredential:
    """One credential set: a Service Principal (client_id + client_secret), a Service Account
    (client_id + username + password) or a pre-obtained access token."""

    tenant_id: Optional[str]
    client_id: Optional[str]
    client_secret: Optional[str]
    username: Optional[str] = None
    password: Optional[str] = None
    access_token: Optional[str] = None
    auth_method: Optional[str] = None


def data_credential(inputs: ConfigGenInputs) -> PbiCredential:
    """The non-admin set (Execute Queries / XMLA: relationships, measures, report)."""
    return PbiCredential(
        tenant_id=inputs.tenant_id,
        client_id=inputs.client_id,
        client_secret=inputs.client_secret,
        username=inputs.username,
        password=inputs.password,
        access_token=inputs.access_token,
        auth_method=inputs.auth_method,
    )


def admin_credential(inputs: ConfigGenInputs) -> PbiCredential:
    """The admin set (Admin Scanner); never a pre-obtained token."""
    return PbiCredential(
        tenant_id=inputs.tenant_id,
        client_id=inputs.admin_client_id,
        client_secret=inputs.admin_client_secret,
        username=inputs.admin_username,
        password=inputs.admin_password,
        access_token=None,
        auth_method=inputs.auth_method,
    )


def sp_data_credential(inputs: ConfigGenInputs) -> PbiCredential:
    """The non-admin Service Principal alone (the data path's fallback)."""
    return PbiCredential(
        tenant_id=inputs.tenant_id,
        client_id=inputs.client_id,
        client_secret=inputs.client_secret,
        auth_method="service_principal",
    )


def sp_admin_credential(inputs: ConfigGenInputs) -> PbiCredential:
    """The admin Service Principal alone (the Admin Scanner's fallback)."""
    return PbiCredential(
        tenant_id=inputs.tenant_id,
        client_id=inputs.admin_client_id,
        client_secret=inputs.admin_client_secret,
        auth_method="service_principal",
    )


def resolve_token(credential: PbiCredential, label: str) -> str:
    """A Power BI token for ``credential`` via the shared AadService.

    ``AadService`` is synchronous, so it is safe to call from the sync tool.
    """
    from src.services.converters.formats.powerbi.authentication import AadService

    service = AadService(
        client_id=credential.client_id,
        client_secret=credential.client_secret,
        tenant_id=credential.tenant_id,
        access_token=credential.access_token,
        username=credential.username,
        password=credential.password,
        auth_method=credential.auth_method,
    )
    detected = (
        service._determine_auth_method()
        if not credential.access_token
        else "user_oauth"
    )
    logger.info("[PipelineConfigGen] %s token via: %s", label, detected or "UNKNOWN")
    return service.get_access_token()
