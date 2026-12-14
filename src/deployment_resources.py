"""Read-only preflight for the resource bindings shipped in app.yaml."""

from pathlib import Path

import yaml


def _requires_lakebase(env: list) -> bool:
    """Lakebase is optional unless app.yaml sets KASAL_REQUIRE_LAKEBASE_RESOURCE."""
    return any(
        row.get("name") == "KASAL_REQUIRE_LAKEBASE_RESOURCE"
        and str(row.get("value", "")).lower() == "true"
        for row in env
    )


def _database_key(env: list) -> str | None:
    """The resource key app.yaml binds the database to (the UI's default, ``postgres``)."""
    return next(
        (
            row.get("valueFrom")
            for row in env
            if row.get("name") == "KASAL_LAKEBASE_RESOURCE"
        ),
        None,
    )


def database_key(app_yaml: Path) -> str | None:
    """The resource key app.yaml binds the Lakebase database to."""
    config = yaml.safe_load(app_yaml.read_text()) or {}
    return _database_key(config.get("env", []))


def validate_resources(client, app_name: str, app_yaml: Path) -> set[str]:
    """Validate assigned resources and return the environment names they bind.

    Only names whose resource is actually attached are returned, so a deploy
    without the optional database resource does not report
    ``KASAL_LAKEBASE_RESOURCE`` as bound. The database's key is read from
    app.yaml, so the two cannot drift apart.
    """
    from databricks.sdk.errors import NotFound

    config = yaml.safe_load(app_yaml.read_text())
    env = config.get("env", [])
    required = {row["valueFrom"] for row in env if "valueFrom" in row}
    if not required:
        return set()
    try:
        app = client.apps.get(name=app_name)
    except NotFound as exc:
        raise ValueError(
            "Create the Databricks App and select its installation resources before "
            "deploying. See src/docs/databricks-app-installation.md."
        ) from exc
    resources = app.resources or []
    attached = {item.name for item in resources}
    database_key = _database_key(env)
    optional = set() if _requires_lakebase(env) or not database_key else {database_key}
    missing = required - attached - optional
    if missing:
        raise ValueError(
            "Attach the required app resources before deploying: "
            + ", ".join(sorted(missing))
            + ". See src/docs/databricks-app-installation.md."
        )
    databases = [item for item in resources if item.database or item.postgres]
    if database_key and (databases or database_key not in optional):
        if len(databases) != 1 or databases[0].name != database_key:
            raise ValueError(
                f"Attach exactly one Database resource, named '{database_key}'. "
                "Databricks supplies PG connection settings for the first database only."
            )
    return {row["name"] for row in env if row.get("valueFrom") in attached}
