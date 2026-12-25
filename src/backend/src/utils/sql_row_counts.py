"""One statement that counts the rows of many tables.

A loop of ``SELECT COUNT(*) FROM t`` pays one round trip per table, and over
Lakebase each one is a network wait. This builds a single SELECT whose columns
are the counts, in the order the tables were given::

    SELECT (SELECT COUNT(*) FROM a) AS c0, (SELECT COUNT(*) FROM b) AS c1

The result is one row, so the caller zips it back onto its table list. Names go
in as :class:`Identifier`, so nothing is formatted into the statement.
"""

from typing import Sequence

from src.utils.sql_compose import SQL, Composed, Identifier


def row_counts_statement(tables: Sequence[Identifier]) -> Composed:
    """A SELECT of one ``COUNT(*)`` column per table, in the order given."""
    if not tables:
        raise ValueError("row_counts_statement needs at least one table")
    columns = SQL(", ").join(
        SQL("(SELECT COUNT(*) FROM {table}) AS {column}").format(
            table=table, column=Identifier(f"c{index}")
        )
        for index, table in enumerate(tables)
    )
    return SQL("SELECT {columns}").format(columns=columns)
