"""Value conversion for the PostgreSQL -> SQLite backup path.

Each PostgreSQL value is turned into the form SQLite stores: booleans become
0/1, dates become ISO strings, dicts and lists become JSON text, and anything
else becomes a string.
"""

import json
from datetime import date, datetime
from typing import Iterable, List, Optional, Union

#: What a converted value is: SQLite stores these as NULL, INTEGER or TEXT.
SqliteValue = Optional[Union[int, str]]


def sqlite_value(value: object) -> SqliteValue:
    """Convert one PostgreSQL value for a SQLite column."""
    if value is None:
        return None
    if isinstance(value, bool):
        return 1 if value else 0
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, (dict, list)):
        return json.dumps(value)
    return str(value)


def sqlite_row_values(row: Iterable[object]) -> List[SqliteValue]:
    """Convert every value of one row for SQLite insertion."""
    return [sqlite_value(value) for value in row]
