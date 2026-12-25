"""The two tool gates a crew or flow subprocess installs before its crew runs.

Every tool call passes two pre-hooks: the approval gate (a tool flagged for
approval pauses until a person answers) and the replay cassette (a tool marked
replayable is answered from an earlier run's recording). Both subprocess paths
install both through this one function, so the two paths cannot drift apart.

The approval gate fails CLOSED. If it cannot be installed, the error is raised
and the run fails, because a run without it would call approval-flagged tools
without asking anyone. Both paths used to log that failure as "non-fatal" and
carry on, and the setup block around them swallowed it a second time.

The replay cassette never fails a run: ``install_tool_replay_hook`` handles an
unreadable cassette itself, and the calls then go out for real, as they would
have without it.
"""

import logging
from typing import Optional

from src.services.execution.kernel.tool_approval import install_tool_approval_hook
from src.services.execution.kernel.tool_replay import install_tool_replay_hook
from src.utils.user_context import GroupContext


def install_tool_gates(
    execution_id: str,
    group_context: Optional[GroupContext],
    logger: logging.Logger,
    label: str,
) -> None:
    """Install the approval gate, then the replay cassette, for one run.

    ``label`` prefixes the log lines with the path's tag ("[SUBPROCESS]",
    "[FLOW_SUBPROCESS]"), so each path's log reads as it did before.
    """
    install_tool_approval_hook(execution_id, group_context)
    logger.info("%s Tool approval hook installed for %s", label, execution_id)
    if install_tool_replay_hook(execution_id, group_context):
        logger.info("%s Tool replay hook installed for %s", label, execution_id)
