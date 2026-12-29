"""Build the crew from its kwargs, dropping the kwargs an engine version rejects.

Not every engine version accepts every crew kwarg. When the build is rejected for
an unexpected keyword (``TypeError``) or a validation error (pydantic's
``ValidationError`` is a ``ValueError``), the kwargs known to vary by version are
dropped one at a time, and as a last resort the crew is built from the minimal
set — keeping the manager a hierarchical process cannot run without.
"""

from __future__ import annotations

from typing import Optional, Protocol, Sequence

from src.core.logger import LoggerManager
from src.services.execution.harnesses.binding import HarnessBinding

logger = LoggerManager.get_instance().crew

# Crew kwargs that some engine versions do not support, tried in this order.
_VERSION_DEPENDENT_KWARGS = ("tracing", "embedder", "reasoning_llm")


class BuiltCrew(Protocol):
    """What the caller reads off the crew either engine builds."""

    @property
    def tasks(self) -> Sequence[object]: ...


def _is_kwarg_rejection(error: Exception) -> bool:
    """Whether a failed build was rejected for its kwargs."""
    message = str(error)
    return (
        "unexpected keyword argument" in message
        or "validation error" in message.lower()
    )


def _retry_without_version_kwargs(
    engine: HarnessBinding, crew_kwargs: dict[str, object]
) -> Optional[BuiltCrew]:
    """Drop the version-dependent kwargs one by one until a build succeeds.

    Mutates ``crew_kwargs``: a kwarg dropped stays dropped for the caller.
    """
    for key in _VERSION_DEPENDENT_KWARGS:
        if key not in crew_kwargs:
            continue
        logger.warning(
            "Removing potentially unsupported Crew kwarg '%s' and retrying", key
        )
        crew_kwargs.pop(key, None)
        try:
            crew: BuiltCrew = engine.build_crew(**crew_kwargs)
        except (TypeError, ValueError) as retry_err:
            logger.debug("%s retry failed: %s", key, retry_err)
            continue
        logger.info("Successfully created crew after removing '%s'", key)
        return crew
    return None


def _build_minimal(engine: HarnessBinding, crew_kwargs: dict[str, object]) -> BuiltCrew:
    """The crew from the minimal kwargs, keeping a hierarchical crew's manager."""
    logger.warning("Trying crew creation with minimal kwargs")
    minimal_kwargs: dict[str, object] = {
        "agents": crew_kwargs.get("agents", []),
        "tasks": crew_kwargs.get("tasks", []),
        "process": crew_kwargs.get("process"),
        "verbose": crew_kwargs.get("verbose", True),
        "memory": crew_kwargs.get("memory", False),
    }
    if "manager_llm" in crew_kwargs:
        minimal_kwargs["manager_llm"] = crew_kwargs["manager_llm"]
    elif "manager_agent" in crew_kwargs:
        minimal_kwargs["manager_agent"] = crew_kwargs["manager_agent"]
    crew: BuiltCrew = engine.build_crew(**minimal_kwargs)
    return crew


def construct_crew(engine: HarnessBinding, crew_kwargs: dict[str, object]) -> BuiltCrew:
    """The crew ``engine`` builds from ``crew_kwargs``.

    A build that fails for any other reason raises, as does the minimal build.
    ``engine`` is passed in (not looked up here) so the caller decides which
    harness binding is active.
    """
    logger.info("Creating Crew with kwargs: %s", sorted(crew_kwargs))
    try:
        built: BuiltCrew = engine.build_crew(**crew_kwargs)
        return built
    except (TypeError, ValueError) as error:
        logger.warning("Crew creation failed with error: %s", error)
        if not _is_kwarg_rejection(error):
            raise
    retried = _retry_without_version_kwargs(engine, crew_kwargs)
    if retried is not None:
        return retried
    return _build_minimal(engine, crew_kwargs)
