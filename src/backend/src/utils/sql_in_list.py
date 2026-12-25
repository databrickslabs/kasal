"""``column IN (...)`` as one statement, whatever the length of the list.

In an ordinary ``column.in_(values)`` every value is its own bind parameter,
and both databases cap those per statement: SQLite at 32,766 and PostgreSQL at
32,767. Callers stayed under the cap by querying 500 ids at a time, one round
trip per chunk.

:func:`in_values` renders the values into the statement instead, at execution
time, through the column type's literal processor. That is the escaping
SQLAlchemy applies to any literal (a quote inside a string is doubled), so a
value cannot change the statement. With no parameter cap, one query answers
any list.
"""

from typing import Iterable, List, TypeVar, Union

from sqlalchemy import BindParameter, ColumnElement, bindparam
from sqlalchemy.orm import QueryableAttribute

_T = TypeVar("_T")


def in_values(
    column: Union[ColumnElement[_T], QueryableAttribute[_T]], values: Iterable[_T]
) -> ColumnElement[bool]:
    """``column IN (values)`` with no bind-parameter limit; an empty list matches nothing."""
    listed: BindParameter[List[_T]] = bindparam(
        "in_values", value=list(values), expanding=True, literal_execute=True
    )
    return column.in_(listed)
