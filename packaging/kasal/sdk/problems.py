"""The findings of ``validate``: one per problem, and whether it blocks a run.

``validation`` and the modules that check one kind of thing (``server_checks``)
make them; the runner and the command print them.
"""

from dataclasses import dataclass

#: The run name of a finding about the settings file as a whole.
SETTINGS = "settings"


@dataclass(frozen=True)
class Problem:
    """One finding of ``validate``: which run, what, and whether it blocks the run."""

    run: str
    message: str
    blocking: bool

    def __str__(self) -> str:
        return f"{self.run}: {'' if self.blocking else 'warning: '}{self.message}"


def _block(run: str, message: str) -> Problem:
    return Problem(run, message, True)


def _warn(run: str, message: str) -> Problem:
    return Problem(run, message, False)


def block(run: str, message: str) -> Problem:
    return Problem(run, message, True)


def warn(run: str, message: str) -> Problem:
    return Problem(run, message, False)
