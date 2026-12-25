"""The value types of the exact M-to-SQL compiler in ``m_exact_steps``.

``NotExact`` is raised for a step no SQL reproduces exactly; ``Relation`` is one SQL query with
its output columns; ``RowLimit`` is a ``Table.FirstN`` read as all rows; ``CompileContext``
carries what a compile needs besides the M itself.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field

ParameterValue = str | float | bool | None


class NotExact(Exception):
    """A step that no SQL reproduces exactly; the message names it."""


@dataclass(frozen=True)
class Relation:
    """One SQL query and its output columns, in order, as Power Query names them."""

    sql: str
    columns: tuple[str, ...]


@dataclass(frozen=True)
class RowLimit:
    """A ``Table.FirstN`` by a model parameter that has a value, read as all rows."""

    step: str
    parameter: str
    value: float

    def shown(self) -> str:
        """The value as Power Query writes it: ``1000``, not ``1000.0``."""
        return (
            f"{self.value:g}" if self.value != int(self.value) else str(int(self.value))
        )


@dataclass
class CompileContext:
    """What a compile needs besides the M: the model's parameter values, a resolver for
    references to other queries of the model, and the notes it collects."""

    parameters: Mapping[str, ParameterValue]
    external: Callable[[str], Relation]
    notes: list[str] = field(default_factory=list)
    row_limits: list[RowLimit] = field(default_factory=list)
    counter: list[int] = field(default_factory=lambda: [0])

    def alias(self) -> str:
        self.counter[0] += 1
        return f"_m{self.counter[0]}"
