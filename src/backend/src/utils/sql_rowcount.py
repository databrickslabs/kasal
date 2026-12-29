"""How many rows a DML statement touched, without a cast.

``AsyncSession.execute()`` is typed as the base ``Result``. A DELETE or UPDATE
returns a ``CursorResult``, which carries ``rowcount``, so call sites used to
write ``typing.cast("CursorResult[Any]", result).rowcount``. :func:`rowcount`
asks the result at runtime instead.
"""

from typing import Protocol, runtime_checkable


@runtime_checkable
class _CountsRows(Protocol):
    """What a DML statement's result offers: how many rows it touched."""

    @property
    def rowcount(self) -> int: ...


def rowcount(result: object) -> int:
    """Rows a DML statement touched; a result without a count touched none."""
    if isinstance(result, _CountsRows):
        return result.rowcount
    return 0
