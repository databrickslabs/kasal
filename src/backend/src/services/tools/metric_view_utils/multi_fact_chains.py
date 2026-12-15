"""Facts that reach a dimension through a snowflake chain (``multi_fact_views``).

A fact joins a table P (many to one) and P relates many to one to a dimension table U. In
Power BI a filter on U reaches P's rows and then the fact's rows, so the fact is filtered by U
and a measure over it is conformed with the facts that join U directly. A combined view has
one join per dimension, keyed by one union column; a chained fact has no join to U of its
own, so its arm reads U's key through P: a LEFT OUTER join to P inside the arm, on the fact's
own key, and the union column takes P's key to U. Both links are many to one, so the arm
keeps every fact row once.

Only one hop, one key column, and only when U is a join of some fact of the group (its source
table is taken from there). Pure: it reads the pipeline's relationships and specs.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

from .multi_fact_dimensions import _many_to_one
from .multi_fact_sql import source_columns

if TYPE_CHECKING:
    from .pipeline import MetricViewPipeline


@dataclass(frozen=True)
class Chain:
    """Fact ``fact`` reaches dimension ``dim`` (its alias in the views) through ``parent``:
    ``parent.key`` is the parent column ``dim`` is read by, ``dim_column`` the dimension's key.
    """

    fact: str
    parent: str
    key: str
    dim: str
    dim_column: str
    source: str

    def join(self) -> dict:
        """The chain as a direct join of ``dim`` on the fact's key (same identity as one)."""
        return {
            "name": self.dim,
            "source": self.source,
            "join_on": f"source.{self.key} = {self.dim}.{self.dim_column}",
        }


def _column_pair(rel: dict, parent: str) -> tuple[str, str]:
    """(parent column, dimension column) of a relationship between ``parent`` and another."""
    if str(rel.get("from_table") or "").lower() == parent.lower():
        return str(rel.get("from_column") or ""), str(rel.get("to_column") or "")
    return str(rel.get("to_column") or ""), str(rel.get("from_column") or "")


def chains(pipeline: MetricViewPipeline, facts: list[str]) -> dict[str, list[Chain]]:
    """Fact -> the chains it reaches a dimension by (only those whose every link is an active
    many-to-one relationship, and whose dimension is a join of a fact of ``facts``)."""
    specs = pipeline.all_specs
    rels = list(getattr(pipeline, "_model_relationships", None) or [])
    many_one: list[tuple[dict, tuple[str, str]]] = []
    for rel in rels:
        pair = _many_to_one(rel)
        if pair is not None:
            many_one.append((rel, pair))
    source_of: dict[str, tuple[str, str]] = {}  # lower alias -> (alias, source)
    for fact in facts:
        for join in specs[fact].joins or []:
            name = str(join.get("name") or "")
            source = str(join.get("source") or "")
            if (
                name
                and source
                and source_columns(str(join.get("join_on") or join.get("on") or ""))
            ):
                source_of.setdefault(name.lower(), (name, source))
    out: dict[str, list[Chain]] = {}
    for fact in facts:
        for join in specs[fact].joins or []:
            parent = str(join.get("name") or "")
            keys = source_columns(str(join.get("join_on") or join.get("on") or ""))
            if not parent or len(keys) != 1:
                continue
            if not any(
                pair[0].lower() == fact.lower() and pair[1].lower() == parent.lower()
                for _rel, pair in many_one
            ):
                continue  # the fact's own link to the parent is not many to one
            for rel, pair in many_one:
                if pair[0].lower() != parent.lower() or pair[1].lower() == fact.lower():
                    continue
                dim_name = source_of.get(pair[1].lower())
                if dim_name is None or dim_name[0].lower() == parent.lower():
                    continue
                key, dim_column = _column_pair(rel, parent)
                if not key or not dim_column:
                    continue
                out.setdefault(fact, []).append(
                    Chain(fact, parent, key, dim_name[0], dim_column, dim_name[1])
                )
    return out
