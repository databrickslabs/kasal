"""The teamspace a crew or flow run acts for, applied fail-closed.

LLM and PAT authentication read the ambient group context (``UserContext``).
A run whose context was not applied would carry on under whatever the
interpreter already held: another workspace's, or none at all. So applying
it never swallows a failure. A context the run was given but cannot use
stops the run, and the entry point turns that into the run's FAILED result.
"""

from src.utils.user_context import GroupContext, UserContext


class RunTenantError(RuntimeError):
    """The run's teamspace context could not be applied, so the run stopped."""


def apply_run_group_context(group_context: GroupContext) -> str:
    """Make ``group_context`` the ambient one and return its teamspace id.

    Raises:
        RunTenantError: the context names no teamspace, or it did not take
            effect. Neither message carries a credential.
    """
    # Read defensively: a payload can hand over something that is not a
    # GroupContext at all, and that must stop the run with this message too.
    group_id = getattr(group_context, "primary_group_id", None)
    if not isinstance(group_id, str) or not group_id:
        raise RunTenantError(
            "The run's teamspace context names no teamspace, so the run was "
            "stopped rather than run without one."
        )
    UserContext.set_group_context(group_context)
    if UserContext.get_group_context() is not group_context:
        raise RunTenantError(
            "The run's teamspace context did not take effect, so the run was "
            "stopped rather than run under another workspace's credentials."
        )
    return group_id
