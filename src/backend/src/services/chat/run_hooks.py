"""The tool hooks installed around one chat turn's kickoff, and removed after it.

Split out of ``chat/service.py`` (over the file-size limit). Both hook lists are
global and this path runs in-process, so the uninstall after the kickoff matters:
a leaked hook would gate or replay the NEXT chat turn too.
"""

from __future__ import annotations

import contextlib
import logging
from dataclasses import dataclass
from typing import Callable, Optional

from src.services.chat.turn_setup import ChatTurn

# These lines were written in chat/service.py and still log under its name.
logger = logging.getLogger("src.services.chat.service")

Uninstall = Callable[[], None]


def _install_approval_hook(turn: ChatTurn) -> Optional[Uninstall]:
    """Tool-approval gates: tools stamped with an approval policy
    (requires_approval in tool config) pause before executing and
    wait for the human via SSE hitl_request + the approvals API."""
    try:
        from src.services.execution.kernel.tool_approval import (
            install_tool_approval_hook,
        )

        return install_tool_approval_hook(turn.execution_id, turn.group_context)
    except Exception as approval_err:  # noqa: BLE001
        logger.warning("[light_agent] approval hook not installed: %s", approval_err)
        return None


def _install_replay_hook(turn: ChatTurn) -> Optional[Uninstall]:
    """Replay cassette: a tool marked replayable is answered from an
    earlier run's recording rather than called again."""
    try:
        from src.services.execution.kernel.tool_replay import (
            install_tool_replay_hook,
        )

        # Same key the rows are stamped with — a chat call
        # has no Task, so this is the only bucket position can use.
        uninstall = install_tool_replay_hook(
            turn.execution_id, turn.group_context, turn_key=turn.turn_key
        )
        # Say so either way. "Was the cassette even loaded?" is the
        # first question asked of a run that did not replay, and
        # answering it from the ABSENCE of a line costs a round of
        # guessing — the subprocess paths already log this.
        logger.info(
            "[light_agent] replay hook %s (turn %s)",
            ("installed" if uninstall else ("not installed: nothing to replay")),
            turn.turn_key,
        )
        return uninstall
    except Exception as replay_err:  # noqa: BLE001
        logger.warning("[light_agent] replay hook not installed: %s", replay_err)
        return None


@dataclass
class RunHooks:
    """The installed hooks' uninstallers (``None`` where a hook did not install)."""

    uninstall_approval: Optional[Uninstall]
    uninstall_replay: Optional[Uninstall]

    @classmethod
    def install(cls, turn: ChatTurn) -> "RunHooks":
        return cls(_install_approval_hook(turn), _install_replay_hook(turn))

    def uninstall(self) -> None:
        if self.uninstall_approval is not None:
            with contextlib.suppress(Exception):
                self.uninstall_approval()
        if self.uninstall_replay is not None:
            with contextlib.suppress(Exception):
                self.uninstall_replay()
