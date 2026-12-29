"""The stub method that stands in for a crew skipped on checkpoint resume.

When a flow resumes, every crew before the resume point (sequence < resume_from)
is replaced by a method that does not run it: the method returns the crew's
restored output (see ``skipped_crew_output``) so the crews downstream still get
their context, and puts the crew on the trace as restored rather than run.
"""

from dataclasses import dataclass

from src.core.logger import LoggerManager
from src.services.flow_builder.conversation.reuse import emit_reused
from src.services.flow_builder.modules.skipped_crew_output import (
    restored_output,
    store_restored_output,
)
from src.services.flow_builder.runtime import listen, start

logger = LoggerManager.get_instance().flow


@dataclass(frozen=True)
class SkippedCrew:
    """The crew a stub method replaces, and the output it hands on."""

    method_name: str
    crew_name: str
    crew_sequence: int
    #: The output the previous execution stored for the crew (from its traces).
    checkpoint_output: object = None


def skipped_start_stub(skip: SkippedCrew) -> object:
    """A ``@start()`` method that returns the skipped starting crew's output."""
    _announce(skip)

    @start()
    async def skipped_starting_method(self: object) -> object:
        logger.info("=" * 80)
        logger.info(
            "⏭️  CHECKPOINT RESUME: Skipping crew '%s' (sequence: %s)",
            skip.crew_name,
            skip.crew_sequence,
        )
        return _restore(self, skip, None, listener=False)

    # Set metadata on both wrapper AND wrapped function
    skipped_starting_method.__name__ = skip.method_name
    skipped_starting_method.__qualname__ = skip.method_name
    skipped_starting_method._meth.__name__ = skip.method_name
    skipped_starting_method._meth.__qualname__ = skip.method_name
    return skipped_starting_method


def skipped_listener_stub(skip: SkippedCrew, method_condition: object) -> object:
    """A ``@listen(method_condition)`` method that returns the skipped crew's output."""
    _announce(skip)

    @listen(method_condition)
    async def skipped_listener_method(
        self: object, previous_output: object = None
    ) -> object:
        logger.info("=" * 80)
        logger.info(
            "⏭️  CHECKPOINT RESUME: Skipping listener crew '%s' (sequence: %s)",
            skip.crew_name,
            skip.crew_sequence,
        )
        logger.info("Listening to: %s", method_condition)
        logger.info(
            "Previous output received: %s...",
            str(previous_output)[:200] if previous_output else "None",
        )
        return _restore(self, skip, previous_output, listener=True)

    # Set metadata on both wrapper AND wrapped function
    skipped_listener_method.__name__ = skip.method_name
    skipped_listener_method.__qualname__ = skip.method_name
    skipped_listener_method._meth.__name__ = skip.method_name
    skipped_listener_method._meth.__qualname__ = skip.method_name
    return skipped_listener_method


def _announce(skip: SkippedCrew) -> None:
    logger.info(
        "Creating SKIP method '%s' for crew '%s' (sequence: %s)",
        skip.method_name,
        skip.crew_name,
        skip.crew_sequence,
    )
    if skip.checkpoint_output is not None:
        logger.info(
            "  📦 Checkpoint output provided: %s...", str(skip.checkpoint_output)[:200]
        )


def _restore(
    flow: object, skip: SkippedCrew, previous_output: object, *, listener: bool
) -> object:
    """The crew's restored output, stored in the state and put on the trace."""
    logger.info("Method: %s", skip.method_name)
    logger.info("This crew was already completed in a previous execution")
    # The checkpoint output from the database (passed by the flow builder), else
    # what a persisted state holds (a listener's own input last), else the
    # placeholder.
    output = restored_output(
        flow,
        skip.checkpoint_output,
        method_name=skip.method_name,
        crew_name=skip.crew_name,
        crew_sequence=skip.crew_sequence,
        previous_output=previous_output,
    )
    store_restored_output(
        flow, output, skip.method_name, skip.crew_name, as_previous=listener
    )
    # Its own trace row, marked restored: the timeline shows the whole flow
    # without claiming the crew executed.
    emit_reused(skip.crew_name, output)
    logger.info("=" * 80)
    return output
