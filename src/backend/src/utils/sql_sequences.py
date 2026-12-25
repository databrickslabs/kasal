"""Move PostgreSQL sequences past the rows in their tables, in ONE statement.

Rows written with explicit ids (a migration from SQLite, a seed) leave each
sequence where it was, so the next insert that takes a default id collides with
an existing row. Resetting one sequence per statement pays a round trip per
table, and over Lakebase each one is a network wait; this builds one SELECT
whose columns are the ``setval`` calls.

Which sequence belongs to which column comes from the catalog
(:data:`OWNED_SEQUENCES_SQL`), not from the ``{table}_{column}_seq`` naming
convention: a guessed table that does not exist, or has no ``id`` column, used
to fail its reset.
"""

from typing import Dict, List, NamedTuple, Sequence, Tuple

from src.utils.sql_compose import SQL, Composed, Identifier

# Every sequence in ``:schema`` that a column owns, serial ('a') or identity ('i'),
# as (schema, sequence, table, column) rows. A NULL ``:schema`` means the
# session's current schema.
OWNED_SEQUENCES_SQL = """
    SELECT n.nspname, s.relname, t.relname, a.attname
    FROM pg_class s
    JOIN pg_namespace n ON n.oid = s.relnamespace
    JOIN pg_depend d ON d.objid = s.oid
        AND d.classid = CAST('pg_class' AS regclass)
        AND d.refclassid = CAST('pg_class' AS regclass)
        AND d.deptype IN ('a', 'i')
    JOIN pg_class t ON t.oid = d.refobjid
    JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = d.refobjsubid
    WHERE s.relkind = 'S'
        AND n.nspname = COALESCE(CAST(:schema AS text), current_schema())
    ORDER BY s.relname
"""


class OwnedSequence(NamedTuple):
    """A sequence, the column it fills, and the lowest value it may hand out."""

    schema: str
    sequence: str
    table: str
    column: str
    floor: int = 1


def sequence_resync_statement(
    sequences: Sequence[OwnedSequence],
) -> Tuple[Composed, Dict[str, object]]:
    """One SELECT that sets every sequence's next value, and its parameters.

    Each sequence's next value becomes the larger of its column's highest value
    plus one and its floor; an empty table starts at the floor.
    """
    if not sequences:
        raise ValueError("sequence_resync_statement needs at least one sequence")
    params: Dict[str, object] = {}
    calls: List[Composed] = []
    for index, owned in enumerate(sequences):
        params[f"seq{index}"] = Identifier(
            owned.schema, owned.sequence, quote=True
        ).render("postgresql")
        params[f"floor{index}"] = int(owned.floor)
        calls.append(
            SQL(
                "setval(CAST({seq} AS regclass), GREATEST(COALESCE("
                "(SELECT MAX({column}) FROM {table}), 0) + 1, {floor}), false) "
                "AS {alias}"
            ).format(
                seq=SQL(f":seq{index}"),
                column=Identifier(owned.column, quote=True),
                table=Identifier(owned.schema, owned.table, quote=True),
                floor=SQL(f":floor{index}"),
                alias=Identifier(f"s{index}"),
            )
        )
    return SQL("SELECT {calls}").format(calls=SQL(", ").join(calls)), params
