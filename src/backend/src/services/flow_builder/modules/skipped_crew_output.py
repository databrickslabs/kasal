"""What a crew skipped on checkpoint resume hands to the flow.

A crew before the resume point is not run again. Its method returns, in order:
the output the checkpoint stored for it; the output a persisted flow state still
holds; for a listener, the output it was given (pass-through); and last the skip
placeholder, which lets the flow continue but is no answer (see
``skip_placeholder``).
"""

from collections.abc import Mapping
from typing import Optional, Protocol, runtime_checkable

from src.core.logger import LoggerManager
from src.services.flow_builder.modules.flow_crew_run import flow_state
from src.services.flow_builder.modules.skip_placeholder import skip_placeholder

logger = LoggerManager.get_instance().flow


@runtime_checkable
class _KeyedState(Protocol):
    """A dict-style flow state: a dict, or the typed state model."""

    def __contains__(self, key: object) -> bool: ...

    def get(self, key: str, default: object = None) -> object: ...


def _log_what_is_there(flow: object, method_name: str, crew_name: str) -> None:
    logger.info(
        "  🔍 DIAGNOSTIC - Looking for cached output for '%s' / '%s'",
        method_name,
        crew_name,
    )
    outputs = getattr(flow, "_method_outputs", None)
    if isinstance(outputs, dict):
        logger.info("  🔍 DIAGNOSTIC - _method_outputs keys: %s", list(outputs))
    elif outputs is None:
        logger.info("  🔍 DIAGNOSTIC - _method_outputs does not exist")
    state = getattr(flow, "state", None)
    if state is None:
        logger.info("  🔍 DIAGNOSTIC - state does not exist")
        return
    if isinstance(state, Mapping):
        logger.info("  🔍 DIAGNOSTIC - state keys: %s", list(state))
    elif hasattr(state, "__dict__"):
        logger.info("  🔍 DIAGNOSTIC - state attrs: %s", list(vars(state)))


def cached_crew_output(
    flow: object,
    method_name: str,
    crew_name: str,
    crew_sequence: int,
    previous_output: object = None,
) -> object:
    """The crew's output from a persisted flow, or None.

    Looks in ``_method_outputs`` (set by @persist), then the state under the
    method's name, the crew's, ``crew_<sequence>_output``, ``<method>_output``
    and ``previous_output`` (an object-style state: its attributes named like the
    method or the crew). Falls back to ``previous_output`` when given.
    """
    _log_what_is_there(flow, method_name, crew_name)
    outputs = getattr(flow, "_method_outputs", None)
    if isinstance(outputs, dict) and method_name in outputs:
        logger.info("  📦 Found cached output in _method_outputs['%s']", method_name)
        return outputs[method_name]
    state = getattr(flow, "state", None)
    if isinstance(state, _KeyedState):
        keys = (
            method_name,
            crew_name,
            f"crew_{crew_sequence}_output",
            f"{method_name}_output",
            "previous_output",
        )
        for key in keys:
            if key in state:
                logger.info("  📦 Found cached output in state['%s']", key)
                return state.get(key)
    elif state is not None:
        for name in (method_name, crew_name):
            if hasattr(state, name):
                logger.info("  📦 Found cached output in state.%s", name)
                return getattr(state, name)
    if previous_output is not None:
        logger.info("  📦 Using previous_output as fallback (pass-through mode)")
        return previous_output
    logger.warning(
        "  ⚠️ No cached output found for '%s' / '%s'", method_name, crew_name
    )
    return None


def restored_output(
    flow: object,
    checkpoint_output: object,
    *,
    method_name: str,
    crew_name: str,
    crew_sequence: int,
    previous_output: object = None,
) -> object:
    """The skipped crew's output: the checkpoint's, a persisted one, else the
    skip placeholder."""
    if checkpoint_output is not None:
        logger.info(
            "  ✅ Using checkpoint output from database: %s...",
            str(checkpoint_output)[:200],
        )
        return checkpoint_output
    cached = cached_crew_output(
        flow, method_name, crew_name, crew_sequence, previous_output
    )
    if cached is not None:
        logger.info("  ✅ Using cached/fallback output: %s...", str(cached)[:200])
        return cached
    logger.warning("  ⚠️ No checkpoint output found, returning placeholder")
    # A placeholder lets the flow continue; it is no answer.
    return skip_placeholder(crew_name)


def store_restored_output(
    flow: object,
    output: object,
    method_name: str,
    crew_name: Optional[str],
    *,
    as_previous: bool,
) -> None:
    """The restored output in the state, for the crews downstream."""
    state = flow_state(flow)
    if state is None:
        return
    state[method_name] = output
    if crew_name:
        state[crew_name] = output
    if as_previous:
        state["previous_output"] = output
    logger.info(
        "  📦 Stored output in state['%s'] and state['%s']", method_name, crew_name
    )
