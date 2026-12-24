"""``Vector``: the pgvector column type, with a TEXT/JSON fallback on SQLite.

A column type, not a model: the models declare their embedding columns with it,
and the schema self-heal (``db/self_heal/vectors.py``) recognises those columns by
it. Living here lets both use it without the data layer importing the models.
"""

from typing import Callable, Sequence

from sqlalchemy.engine.interfaces import Dialect
from sqlalchemy.sql.elements import ColumnElement
from sqlalchemy.types import UserDefinedType


class Vector(UserDefinedType):
    #: The type's only state is ``dim``, which is immutable per column, so it is
    #: safe in a statement cache key. Without this SQLAlchemy refuses to cache any
    #: statement touching an embedding column and warns on every one — a real cost
    #: on the similarity queries, which run per prompt.
    cache_ok = True

    def __init__(self, dim: int = 1024) -> None:
        self.dim = dim

    def get_col_spec(self, **kw: object) -> str:
        # Use vector type for PostgreSQL, TEXT for SQLite
        if hasattr(self, "dialect") and "sqlite" in str(self.dialect).lower():
            return "TEXT"
        return f"vector({self.dim})"

    def bind_processor(self, dialect: Dialect) -> Callable[[object], object]:
        def process(value: object) -> object:
            if value is None:
                return None

            # For SQLite: store as JSON string
            if "sqlite" in dialect.name.lower():
                if isinstance(value, list):
                    import json

                    return json.dumps(value)
                return value

            # For PostgreSQL: convert to vector format
            if isinstance(value, list):
                return f"[{','.join(str(x) for x in value)}]"
            return value

        return process

    def result_processor(
        self, dialect: Dialect, coltype: object
    ) -> Callable[[object], object]:
        def process(value: object) -> object:
            if value is None:
                return None

            # For SQLite: parse JSON string back to list
            if "sqlite" in dialect.name.lower():
                if isinstance(value, str):
                    try:
                        import json

                        return json.loads(value)
                    except ValueError:  # not JSON: hand back what was stored
                        return value
            return value

        return process

    class comparator_factory(UserDefinedType.Comparator):
        """Expose pgvector's distance operators on this hand-rolled type.

        This is NOT the pgvector library's ``Vector`` — it is a local
        ``UserDefinedType`` so the same model works on SQLite (where the column is
        TEXT holding JSON). Being hand-rolled, it shipped without the comparator
        methods callers assume, so ``WorkflowRecipe.embedding.cosine_distance(...)``
        raised::

            Neither 'InstrumentedAttribute' object nor 'Comparator' object
            associated with WorkflowRecipe.embedding has an attribute
            'cosine_distance'

        The recipe repository catches that and skips, so exemplar lookup silently
        degraded to no exemplars on every Postgres/Lakebase run — a feature quietly
        off rather than a visible failure.

        ``<=>`` is cosine distance, ``<->`` L2, ``<#>`` negative inner product.
        PostgreSQL only; on SQLite the repository takes its own Python-side path
        (``_find_similar_sqlite``) and never reaches these.
        """

        def _distance(
            self, other: Sequence[float], operator: str
        ) -> ColumnElement[float]:
            from sqlalchemy import Float, cast, literal

            # Two things are load-bearing here:
            #
            # 1. Bind through THIS type, so bind_processor formats the list as
            #    '[a,b,c]' instead of sending a raw ARRAY.
            # 2. CAST it explicitly. Without the cast the driver sends the string
            #    as `unknown` and PostgreSQL cannot resolve the operator:
            #      operator does not exist: public.vector <=> unknown
            #    A compile-only test does not catch that — the SQL looks right and
            #    only the live server rejects it.
            vector_param = cast(literal(other, self.expr.type), self.expr.type)
            return self.expr.op(operator, return_type=Float)(vector_param)

        def cosine_distance(self, other: Sequence[float]) -> ColumnElement[float]:
            return self._distance(other, "<=>")

        def l2_distance(self, other: Sequence[float]) -> ColumnElement[float]:
            return self._distance(other, "<->")

        def max_inner_product(self, other: Sequence[float]) -> ColumnElement[float]:
            return self._distance(other, "<#>")
