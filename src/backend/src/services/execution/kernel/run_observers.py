"""The two observers a crew or flow subprocess subscribes to its event bus.

- The trace bridge (``OTelEventBridge``) turns the run's events into spans. It
  is the only source of the run's trace rows.
- The event pipe (``EventPipeWriter``) streams LLM token chunks to the parent
  over the run's log queue, so the UI shows the answer while it is written.

Both subprocess paths register both through :func:`register_run_observers`, so
the paths cannot drift apart.

Neither catches its errors. Both only subscribe handlers in this process, and
the bridge's payload parsing is type-checked (anything malformed reads as "no
decision"), so a failure here can only be a bug, and the run fails where the bug
is. Both paths used to log it as "non-fatal" and carry on. That is how a stale
import in the pipe stopped every crew and flow run from streaming, with only a
WARNING to show for it.

The classes are looked up on their modules at call time, so a test that
patches ``event_bridge.OTelEventBridge`` patches what runs here.
"""

import logging
from typing import Mapping, Optional

from opentelemetry.sdk.trace import TracerProvider

from src.services.execution import event_pipe
from src.services.otel_tracing import event_bridge
from src.utils.user_context import GroupContext

BRIDGE_TRACER_NAME = "kasal-event-bridge"


def register_run_observers(
    execution_id: str,
    group_context: Optional[GroupContext],
    run_config: Mapping[str, object],
    *,
    bus: object,
    provider: TracerProvider,
    log_queue: object,
    logger: logging.Logger,
    label: str,
) -> None:
    """Subscribe the trace bridge, then the event pipe, to ``bus``.

    ``label`` prefixes the log lines with the path's tag ("[SUBPROCESS]",
    "[FLOW_SUBPROCESS]").
    """
    tracer = provider.get_tracer(BRIDGE_TRACER_NAME)
    bridge = event_bridge.OTelEventBridge(
        tracer, execution_id, group_context, run_config
    )
    bridge.register(bus)
    logger.info("%s OTel event bridge registered for %s", label, execution_id)
    event_pipe.EventPipeWriter(log_queue, execution_id).register(bus)
    logger.info("%s Event pipe writer registered for %s", label, execution_id)
