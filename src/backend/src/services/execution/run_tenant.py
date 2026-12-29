"""The teamspace a crew or flow run acts for, applied fail-closed.

LLM and PAT authentication read the ambient group context (``UserContext``).
A run whose context was not applied would carry on under whatever the
interpreter already held: another workspace's, or none at all. So applying
it never swallows a failure. A context the run was given but cannot use
stops the run, and the entry point turns that into the run's FAILED result.

A run handed no teamspace at all is refused twice. The parent does not start
it (``refuse_tenantless_run``: a FAILED result, no subprocess), and the child
raises ``RunTenantError`` should one reach it anyway.
"""

import logging
from typing import Dict, Optional

from src.utils.user_context import GroupContext, UserContext

logger = logging.getLogger(__name__)

#: The FAILED message of a run the parent refused to start.
TENANTLESS_RUN = (
    "This run was handed no teamspace, so it was not started: a run without "
    "one would read no workspace's settings or credentials."
)


class RunTenantError(RuntimeError):
    """The run's teamspace context could not be applied, so the run stopped."""


def run_group_id(group_context: object) -> Optional[str]:
    """The teamspace ``group_context`` names, or None when it names none.

    Read defensively: a payload can hand over something that is not a
    GroupContext at all (or nothing), and that names no teamspace either.
    """
    group_id = getattr(group_context, "primary_group_id", None)
    return group_id if isinstance(group_id, str) and group_id else None


def require_run_group_id(group_context: object) -> str:
    """The teamspace ``group_context`` names.

    Raises:
        RunTenantError: it names none.
    """
    group_id = run_group_id(group_context)
    if group_id is None:
        raise RunTenantError(
            "The run's teamspace context names no teamspace, so the run was "
            "stopped rather than run without one."
        )
    return group_id


def refuse_tenantless_run(
    execution_id: str, group_context: object, label: str
) -> Optional[Dict[str, str]]:
    """The FAILED result for a run handed no teamspace, or None to start it.

    The parent asks before it takes a run slot or spawns a process, so a
    refused run holds nothing and leaves nothing behind.
    """
    if run_group_id(group_context) is not None:
        return None
    logger.error("%s SECURITY: run %s refused: no teamspace", label, execution_id)
    return {"status": "FAILED", "execution_id": execution_id, "error": TENANTLESS_RUN}


def apply_run_group_context(group_context: GroupContext) -> str:
    """Make ``group_context`` the ambient one and return its teamspace id.

    Raises:
        RunTenantError: the context names no teamspace, or it did not take
            effect. Neither message carries a credential.
    """
    group_id = require_run_group_id(group_context)
    UserContext.set_group_context(group_context)
    if UserContext.get_group_context() is not group_context:
        raise RunTenantError(
            "The run's teamspace context did not take effect, so the run was "
            "stopped rather than run under another workspace's credentials."
        )
    return group_id
