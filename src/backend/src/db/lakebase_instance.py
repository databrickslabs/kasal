"""Which Lakebase instance the database layer connects to.

The ONE place that is decided. It reads the Databricks Apps resource binding
(``utils/databricks_app.py``) and the database setting, and raises when neither
names an instance. It lives in ``db`` because only the database layer asks;
the installation defaults it builds on stay in ``utils``.
"""

from typing import Mapping, Optional

from src.core.exceptions import LakebaseNotConfiguredError
from src.utils.databricks_app import LakebaseAppResource, lakebase_resource_name


def resolve_lakebase_instance_name(configured: Optional[str] = None) -> str:
    """The Lakebase instance to connect to. The ONE place this is decided.

    1. ``configured``: the database setting (the ``database_configs`` Lakebase
       row, or a memory backend's ``lakebase_config.instance_name``);
    2. the Databricks Apps binding: ``KASAL_LAKEBASE_RESOURCE``, else the bound
       resource's ``PGHOST``.

    There is no invented fallback (it used to be ``"kasal-lakebase"``, which
    matched nothing a user created): with neither, this raises
    :class:`~src.core.exceptions.LakebaseNotConfiguredError`.
    """
    name = (configured or "").strip()
    if name:
        return name
    binding = lakebase_resource_name()
    if binding:
        return binding
    installed = LakebaseAppResource.from_env()
    if installed is not None:
        return installed.endpoint or installed.host
    raise LakebaseNotConfiguredError()


def lakebase_instance_from_config(config: Optional[Mapping[str, object]]) -> str:
    """:func:`resolve_lakebase_instance_name` for a Lakebase config dict."""
    configured = (config or {}).get("instance_name")
    return resolve_lakebase_instance_name(
        configured if isinstance(configured, str) else None
    )
