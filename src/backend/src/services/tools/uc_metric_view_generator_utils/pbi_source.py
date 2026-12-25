"""The Power BI model an API-mode run reads, and the credentials it reads it with."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Optional


@dataclass(frozen=True)
class PbiSource:
    """The ``workspace_id``/``dataset_id`` model and the credentials of one API-mode read.

    Each credential is the configured value unless the call gave one, ``""`` when neither
    did (``auth_method``: ``None``, meaning auto-detect). The extraction steps
    (``pbi_api_extraction``, ``pbi_extraction_fallbacks``) read the fields they need.
    """

    workspace_id: str
    dataset_id: str
    tenant_id: str = ""
    client_id: str = ""
    client_secret: str = ""
    username: str = ""
    password: str = ""
    auth_method: Optional[str] = None
    access_token: str = ""
    pbi_api_base_url: str = ""
    admin_client_id: str = ""
    admin_client_secret: str = ""
