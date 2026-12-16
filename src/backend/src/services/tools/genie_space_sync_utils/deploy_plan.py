"""Deploy planning for a Genie space (pure apart from the injected HTTP reads).

Target resolution: the ``space_id`` in ``header.yaml`` when that space still
exists in this workspace; otherwise a new space. A deploy never looks a space up
by title: a title is not unique and not owned by the tool, so matching on it
could overwrite somebody else's space, and listing every space to find it does
not scale to a large workspace. The created space's ID comes back in the
returned ``header.yaml``; writing that file back is what makes the next deploy
an update.
"""

from __future__ import annotations

import json
from dataclasses import dataclass

from src.services.tools.genie_space_sync_utils.genie_api import GenieHttp, get_space


@dataclass(frozen=True)
class DeployTarget:
    operation: str  # "create" or "update"
    space_id: str  # empty for "create"


def resolve_target(http: GenieHttp, header_space_id: str) -> DeployTarget:
    """Decide whether the deploy creates a space or updates an existing one.

    Only reads (at most one ``GET`` of the header's space): safe in a dry run.
    """
    if (
        header_space_id
        and get_space(http, header_space_id, serialized=False) is not None
    ):
        return DeployTarget("update", header_space_id)
    return DeployTarget("create", "")


def build_payload(
    header: dict[str, object], serialized: dict[str, object], warehouse_id: str
) -> dict[str, object]:
    """The create / update body the Genie API expects."""
    description = header.get("description")
    return {
        "warehouse_id": warehouse_id,
        "title": str(header.get("title") or "").strip(),
        "description": description if isinstance(description, str) else "",
        "serialized_space": json.dumps(serialized),
    }
