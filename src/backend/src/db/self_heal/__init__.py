"""Startup schema self-heal — the only thing that ALTERs an existing database.

``run_schema_self_heal`` is re-exported from ``src.db.session`` too. It takes the
table metadata as an argument (``db`` does not import the models); services call
it through ``src.services.databricks.lakebase.schema_health.heal_schema``, which
supplies the models' ``Base.metadata``.
"""

from src.db.self_heal.runner import run_schema_self_heal

__all__ = ["run_schema_self_heal"]
