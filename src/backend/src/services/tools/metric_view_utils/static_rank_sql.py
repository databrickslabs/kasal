"""The view's source as a query that also carries the ranks of its dimensions (option ``static_ranks``).

A metric view's ``source`` is a table or an inline query. When rank attributes are added, the source
becomes::

    SELECT _rk_src.*, _rk_r0.<attr> AS <attr>
    FROM (<the fact: its table or inline SQL, with the view's filter>) _rk_src
    LEFT JOIN <dimension table> _rk_j0 ON _rk_src.<fact key> = _rk_j0.<dimension key>
    LEFT JOIN (<the rank of each member>) _rk_r0 ON _rk_j0.<member> = _rk_r0._rk_member

so every column the view read before is still there (``_rk_src.*``), and the join keys of the view's own
joins are unchanged. The rank of each member is computed over all the rows of the fact, not the query's:
the members of the dimension (every row of the table, or every distinct value of the column), the
ranked measure per member, ``RANK()`` (Skip) or ``DENSE_RANK()`` (Dense) by it, a member with no rows
ranked after the others (its value is blank).
"""

from __future__ import annotations

from dataclasses import dataclass

#: Aliases inside the generated SQL. Names of the source's own columns never collide with them.
_SOURCE = "_rk_src"
AGG_ALIAS = "_rk_a"
_MEMBERS = "_rk_m"
_VALUES = "_rk_v"
_DIM = "_rk_d"
_MEMBER = "_rk_member"
_VALUE = "_rk_value"


@dataclass(frozen=True)
class RankJoin:
    """How the fact reaches a dimension's table: the fact's key and the dimension's key.

    Attributes:
        table: The dimension's table, as the source names it (``catalog.schema.table``).
        fact_key: The fact's column the join reads.
        dim_key: The dimension's column the join matches.
    """

    table: str
    fact_key: str
    dim_key: str


@dataclass(frozen=True)
class RankRelation:
    """One rank attribute of the source.

    Attributes:
        attribute: The column the rank is exposed as (``product_net_sales_rank``).
        member: The column whose distinct values are the members ranked.
        aggregate: The ranked measure's aggregate, its ``source.`` references already read from ``_rk_a``.
        descending: The largest aggregate is rank 1.
        dense: ``DENSE_RANK`` (ties share a rank with no gap); else ``RANK`` (Skip).
        join: The dimension's join, or None when the member is a column of the fact itself.
    """

    attribute: str
    member: str
    aggregate: str
    descending: bool
    dense: bool
    join: RankJoin | None


def _members_and_values(body: str, relation: RankRelation) -> tuple[str, str]:
    """The members of the dimension, and the ranked value of each (over all the fact's rows)."""
    join = relation.join
    if join is None:
        members = f"SELECT DISTINCT {_MEMBERS}.{relation.member} AS {_MEMBER} FROM ({body}) {_MEMBERS}"
        values = (
            f"SELECT {AGG_ALIAS}.{relation.member} AS {_MEMBER}, {relation.aggregate} AS {_VALUE} "
            f"FROM ({body}) {AGG_ALIAS} GROUP BY {AGG_ALIAS}.{relation.member}"
        )
        return members, values
    members = f"SELECT DISTINCT {_MEMBERS}.{relation.member} AS {_MEMBER} FROM {join.table} {_MEMBERS}"
    values = (
        f"SELECT {_DIM}.{relation.member} AS {_MEMBER}, {relation.aggregate} AS {_VALUE} "
        f"FROM ({body}) {AGG_ALIAS} JOIN {join.table} {_DIM} ON {AGG_ALIAS}.{join.fact_key} = {_DIM}.{join.dim_key} "
        f"GROUP BY {_DIM}.{relation.member}"
    )
    return members, values


def rank_query(body: str, relation: RankRelation) -> str:
    """The query of one rank: each member of the dimension with its rank, by member."""
    members, values = _members_and_values(body, relation)
    function = "DENSE_RANK" if relation.dense else "RANK"
    order = "DESC" if relation.descending else "ASC"
    return (
        f"SELECT {_VALUES}.{_MEMBER} AS {_MEMBER}, {function}() OVER "
        f"(ORDER BY {_VALUES}.{_VALUE} {order} NULLS LAST) AS {relation.attribute} "
        f"FROM ({members}) _rk_mem LEFT JOIN ({values}) {_VALUES} "
        f"ON _rk_mem.{_MEMBER} = {_VALUES}.{_MEMBER}"
    )


def compose_source(body: str, relations: list[RankRelation]) -> str:
    """The source query: the fact (``body``) with each rank attribute joined on.

    ``body`` is the fact as a query, the view's filter already applied. Each rank is joined by its own
    alias, so two ranks over one dimension do not share a join.
    """
    select = [f"{_SOURCE}.*"]
    joins: list[str] = []
    for index, relation in enumerate(relations):
        rank_alias = f"_rk_r{index}"
        select.append(f"{rank_alias}.{relation.attribute} AS {relation.attribute}")
        if relation.join is None:
            member_ref = f"{_SOURCE}.{relation.member}"
        else:
            dim_alias = f"_rk_j{index}"
            join = relation.join
            joins.append(
                f"LEFT JOIN {join.table} {dim_alias} ON {_SOURCE}.{join.fact_key} = {dim_alias}.{join.dim_key}"
            )
            member_ref = f"{dim_alias}.{relation.member}"
        joins.append(
            f"LEFT JOIN ({rank_query(body, relation)}) {rank_alias} "
            f"ON {member_ref} = {rank_alias}.{_MEMBER}"
        )
    return (
        "SELECT " + ", ".join(select) + f"\nFROM (\n{body}\n) {_SOURCE}\n" + "\n".join(joins)
    )
