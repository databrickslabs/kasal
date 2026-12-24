"""What the Lakebase deploy and the shared-owner deploy both use.

``LakebasePlan`` describes the database and the deployer the plan acts for;
``_has`` and ``_grant`` run the privilege checks and grants. They sit in a
module of their own because ``deploy_lakebase`` calls ``deploy_shared_owner``
and that module needs these too: each importing the other would be a cycle.
"""

from dataclasses import dataclass
from typing import Any


@dataclass
class LakebasePlan:
    resource: str  # the app resource key, e.g. "postgres"
    branch: str  # projects/<project>/branches/<branch>
    database: str  # projects/<project>/branches/<branch>/databases/<id>
    exists: bool
    settings: dict
    user_name: str = ""  # the deployer, when a step needs to act as them
    deployer: Any = None  # the deployer's Role on the branch

    @property
    def database_id(self) -> str:
        return self.database.rsplit("/", 1)[-1]


def _has(conn, check: str, *args: str) -> bool:
    placeholders = ", ".join(f":a{i}" for i in range(len(args)))
    rows = conn.run(
        f"SELECT {check}({placeholders})", **{f"a{i}": a for i, a in enumerate(args)}
    )
    return bool(rows[0][0])


def _message(exc) -> str:
    detail = exc.args[0] if exc.args else exc
    return detail.get("M", str(detail)) if isinstance(detail, dict) else str(detail)


def _grant(conn, statement: str, owner_query: str, **params) -> None:
    """Run a GRANT; when this role may not, stop with who must run it instead.

    Startup fails without the privilege, so deploying anyway would only trade
    this message for a slower, vaguer one in the app logs.
    """
    from pg8000.native import DatabaseError

    try:
        conn.run(statement)
    except DatabaseError as exc:
        owner = conn.run(owner_query, **params)[0][0]
        raise ValueError(
            f"Could not run `{statement}` ({_message(exc)}). Your Postgres role may "
            f"not grant it. Have the owner ({owner}), or a member of "
            f"databricks_superuser, run it once, then deploy again."
        ) from exc
