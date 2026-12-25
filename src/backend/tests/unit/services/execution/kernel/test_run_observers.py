"""The trace bridge and event pipe both subprocess paths subscribe to the bus."""

import logging
from unittest.mock import MagicMock, patch

import pytest

from src.services.execution.kernel.run_observers import (
    BRIDGE_TRACER_NAME,
    register_run_observers,
)

BRIDGE = "src.services.otel_tracing.event_bridge.OTelEventBridge"
PIPE = "src.services.execution.event_pipe.EventPipeWriter"


@pytest.fixture
def run():
    """Register against doubles; returns what each was called with."""
    provider, bus, queue = MagicMock(), MagicMock(), MagicMock()
    logger = MagicMock(spec=logging.Logger)
    config = {"agents": []}

    def register(**patches):
        with (
            patch(BRIDGE, **patches.get("bridge", {})) as bridge,
            patch(PIPE, **patches.get("pipe", {})) as pipe,
        ):
            register_run_observers(
                "exec-1",
                None,
                config,
                bus=bus,
                provider=provider,
                log_queue=queue,
                logger=logger,
                label="[T]",
            )
        return bridge, pipe

    return {
        "register": register,
        "provider": provider,
        "bus": bus,
        "queue": queue,
        "logger": logger,
        "config": config,
    }


def test_both_are_subscribed_to_the_bus(run):
    bridge, pipe = run["register"]()
    run["provider"].get_tracer.assert_called_once_with(BRIDGE_TRACER_NAME)
    bridge.assert_called_once_with(
        run["provider"].get_tracer.return_value, "exec-1", None, run["config"]
    )
    bridge.return_value.register.assert_called_once_with(run["bus"])
    pipe.assert_called_once_with(run["queue"], "exec-1")
    pipe.return_value.register.assert_called_once_with(run["bus"])


def test_a_bridge_that_cannot_register_is_raised(run):
    """Not logged and skipped: the run would have no trace, silently."""
    with pytest.raises(TypeError, match="bridge bug"):
        run["register"](bridge={"side_effect": TypeError("bridge bug")})
    run["logger"].warning.assert_not_called()


def test_a_pipe_that_cannot_register_is_raised(run):
    """Not logged and skipped: a stale import here once stopped all streaming."""
    with pytest.raises(ImportError, match="no events"):
        run["register"](pipe={"side_effect": ImportError("no events")})
    run["logger"].warning.assert_not_called()
