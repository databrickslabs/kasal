"""Tests for src/deploy_lakebase.py — Lakebase database creation and app grants."""

import os
import socket
import sys
from types import SimpleNamespace
from unittest.mock import ANY, MagicMock, patch

import pytest

sys.path.insert(
    0, os.path.join(os.path.dirname(__file__), "..", "..", "..", "..", "src")
)

import deploy_lakebase as lb
from databricks.sdk.errors import AlreadyExists, NotFound
from databricks.sdk.service.apps import App
from databricks.sdk.service.postgres import RoleIdentityType
from pg8000.native import DatabaseError

BRANCH = "projects/p/branches/production"
DATABASE = f"{BRANCH}/databases/kasal"
ME = "deployer@example.com"
SP = "6f1c2a3b-aaaa-bbbb-cccc-123456789abc"


def _app(database=DATABASE, branch=BRANCH, key="postgres"):
    return App.from_dict(
        {
            "name": "kasal",
            "resources": [
                {"name": "sql-warehouse", "sql_warehouse": {"id": "w", "permission": "CAN_USE"}},
                {
                    "name": key,
                    "postgres": {
                        "branch": branch,
                        "database": database,
                        "permission": "CAN_CONNECT_AND_CREATE",
                    },
                },
            ],
        }
    )


def _role(postgres_role, memberships=None):
    return SimpleNamespace(
        name=f"{BRANCH}/roles/{postgres_role}",
        status=SimpleNamespace(postgres_role=postgres_role, membership_roles=memberships),
    )


def _client(*, exists=True, roles=(ME,)):
    client = MagicMock()
    client.current_user.me.return_value.user_name = ME
    if exists:
        client.postgres.get_database.return_value.status.postgres_database = "kasal"
    else:
        client.postgres.get_database.side_effect = NotFound("missing")
    client.postgres.list_roles.side_effect = lambda parent: [_role(r) for r in roles]
    return client


def _plan(client, settings=None, app=None):
    return lb.plan_lakebase(
        client, app or _app(), "postgres", lb.lakebase_settings(settings)
    )


# --- settings ---------------------------------------------------------------


def test_settings_default_to_a_shared_grant_without_creating_or_superuser():
    assert lb.lakebase_settings(None) == {
        "create_database": False,
        "grant_app_access": True,
        "app_superuser": False,
        "shared": True,
    }


def test_without_grants_there_is_nothing_to_share():
    settings = lb.lakebase_settings({"grant_app_access": False})
    assert settings["shared"] is False


def test_sharing_explicitly_without_grants_is_refused():
    with pytest.raises(ValueError, match="grant_app_access: true"):
        lb.lakebase_settings({"grant_app_access": False, "shared": True})


@pytest.mark.parametrize(
    "raw, message",
    [({"create": True}, "Unsupported lakebase keys"), ({"create_database": "yes"}, "true or false")],
)
def test_invalid_settings_are_rejected(raw, message):
    with pytest.raises(ValueError, match=message):
        lb.lakebase_settings(raw)


# --- planning (read-only) ---------------------------------------------------


def test_app_without_a_postgres_resource_has_no_plan():
    app = App.from_dict({"name": "kasal", "resources": []})
    assert lb.plan_lakebase(_client(), app, "postgres", lb.lakebase_settings(None)) is None


def test_existing_database_plans_a_grant_as_the_deployer():
    plan = _plan(_client())
    assert (plan.exists, plan.database_id, plan.user_name) == (True, "kasal", ME)
    assert plan.deployer.status.postgres_role == ME


def test_missing_database_without_create_database_stops_the_deploy():
    with pytest.raises(ValueError, match="lakebase.create_database: true"):
        _plan(_client(exists=False))


def test_missing_database_is_planned_for_creation_when_enabled():
    plan = _plan(_client(exists=False), {"create_database": True})
    assert plan.exists is False


def test_database_id_must_be_creatable():
    app = _app(database=f"{BRANCH}/databases/my_db")
    with pytest.raises(ValueError, match="lowercase"):
        _plan(_client(exists=False), {"create_database": True}, app)


def test_database_must_live_in_the_resource_branch():
    app = _app(database="projects/p/branches/other/databases/kasal")
    with pytest.raises(ValueError, match="databases/<id>"):
        _plan(_client(), app=app)


def test_deployer_without_a_postgres_role_is_told_what_to_do():
    with pytest.raises(ValueError, match="no Postgres role"):
        _plan(_client(roles=()))


def test_nothing_to_do_needs_no_deployer_role():
    client = _client(roles=())
    plan = _plan(client, {"grant_app_access": False})
    assert plan.deployer is None
    client.current_user.me.assert_not_called()


# --- database creation ------------------------------------------------------


def test_missing_database_is_created_owned_by_the_deployer():
    client = _client(exists=False)
    plan = _plan(client, {"create_database": True})
    lb.ensure_database(client, plan)

    kwargs = client.postgres.create_database.call_args.kwargs
    assert kwargs["parent"] == BRANCH
    assert kwargs["database_id"] == "kasal"
    assert kwargs["database"].spec.role == f"{BRANCH}/roles/{ME}"
    client.postgres.create_database.return_value.wait.assert_called_once()
    assert plan.exists is True


def test_existing_database_is_not_recreated():
    client = _client()
    lb.ensure_database(client, _plan(client))
    client.postgres.create_database.assert_not_called()


# --- app role + grants ------------------------------------------------------


#: The grants alone, without the shared owner role.
ALONE = {"shared": False}


def test_missing_app_role_is_created_then_granted():
    client = _client()
    conn = MagicMock()
    connect = MagicMock(return_value=conn)
    with patch.object(lb, "grant_sql") as grant:
        lb.grant_app_access(client, _plan(client, ALONE), SP, connect_fn=connect)

    kwargs = client.postgres.create_role.call_args.kwargs
    assert kwargs["role_id"] == SP
    assert kwargs["role"].spec.identity_type == RoleIdentityType.SERVICE_PRINCIPAL
    connect.assert_called_once_with(client, ANY, "kasal", ME)
    grant.assert_called_once_with(conn, "kasal", SP)
    conn.close.assert_called_once()


def test_existing_app_role_is_left_alone():
    client = _client(roles=(ME, SP))
    with patch.object(lb, "grant_sql"):
        lb.grant_app_access(client, _plan(client, ALONE), SP, connect_fn=MagicMock())
    client.postgres.create_role.assert_not_called()


def test_role_created_concurrently_by_the_platform_is_fine():
    client = _client()
    client.postgres.create_role.return_value.wait.side_effect = AlreadyExists("exists")
    with patch.object(lb, "grant_sql"):
        lb.grant_app_access(client, _plan(client, ALONE), SP, connect_fn=MagicMock())


def test_by_default_the_app_joins_the_shared_owner_role():
    import deploy_shared_owner

    client, conn = _client(), MagicMock()
    with (
        patch.object(lb, "grant_sql") as grant,
        patch.object(deploy_shared_owner, "ensure_owner_role") as owner,
        patch.object(deploy_shared_owner, "share_with_app") as share,
    ):
        lb.grant_app_access(
            client, _plan(client), SP, connect_fn=MagicMock(return_value=conn)
        )

    owner.assert_called_once_with(client, ANY, "kasal", ANY)
    grant.assert_called_once_with(conn, "kasal", SP)
    share.assert_called_once_with(conn, SP)


def test_grant_disabled_does_nothing():
    client = _client()
    plan = _plan(client, {"grant_app_access": False})
    connect = MagicMock()
    lb.grant_app_access(client, plan, SP, connect_fn=connect)
    connect.assert_not_called()
    client.postgres.create_role.assert_not_called()


class FakeConn:
    """Answers the privilege/extension queries grant_sql makes; records DDL."""

    def __init__(self, *, privileges=(), vector_home=None, install_fails=False, grant_fails=False):
        self.privileges = set(privileges)
        self.vector_home = vector_home
        self.install_fails = install_fails
        self.grant_fails = grant_fails
        self.ran = []

    def run(self, sql, **params):
        if sql.startswith("SELECT pg_get_userbyid"):
            return [["owner-sp"]]
        if sql.startswith("GRANT") and self.grant_fails:
            raise DatabaseError({"C": "42501", "M": "permission denied for schema kasal"})
        if sql.startswith("SELECT has_database_privilege"):
            return [[params["a2"] in self.privileges]]
        if sql.startswith("SELECT has_schema_privilege"):
            return [[f"USAGE:{params['a1']}" in self.privileges]]
        if "FROM pg_extension" in sql:
            return [[self.vector_home]] if self.vector_home else []
        if sql.startswith("CREATE EXTENSION") and self.install_fails:
            raise DatabaseError({"M": "permission denied to create extension"})
        self.ran.append(sql)
        return []


def test_fresh_database_gets_every_grant_and_pgvector():
    conn = FakeConn()
    lb.grant_sql(conn, "kasal", SP)
    assert conn.ran == [
        f'GRANT CONNECT ON DATABASE "kasal" TO "{SP}"',
        f'GRANT CREATE ON DATABASE "kasal" TO "{SP}"',
        "CREATE EXTENSION IF NOT EXISTS vector WITH SCHEMA public",
        f'GRANT USAGE ON SCHEMA "public" TO "{SP}"',
    ]


def test_already_prepared_database_runs_no_ddl():
    conn = FakeConn(privileges={"CONNECT", "CREATE", "USAGE:public"}, vector_home="public")
    lb.grant_sql(conn, "kasal", SP)
    assert conn.ran == []


def test_pgvector_elsewhere_gets_usage_on_its_schema():
    conn = FakeConn(privileges={"CONNECT", "CREATE"}, vector_home="kasal")
    lb.grant_sql(conn, "kasal", SP)
    assert conn.ran == [f'GRANT USAGE ON SCHEMA "kasal" TO "{SP}"']


def test_pgvector_install_failure_warns_with_the_fix(caplog):
    conn = FakeConn(privileges={"CONNECT", "CREATE"}, install_fails=True)
    lb.grant_sql(conn, "kasal", SP)
    assert "CREATE EXTENSION IF NOT EXISTS vector WITH SCHEMA public" in caplog.text
    assert conn.ran == []


# --- connection -------------------------------------------------------------


def test_socket_falls_back_to_dig_when_python_cannot_resolve():
    sock = object()
    calls = []

    def create_connection(address, timeout):
        calls.append(address)
        if address[0] == "ep.example.com":
            raise socket.gaierror("nodename nor servname provided")
        return sock

    dig = SimpleNamespace(stdout="cname.example.com.\n10.0.0.7\n")
    with (
        patch.object(lb.socket, "create_connection", create_connection),
        patch.object(lb.subprocess, "run", return_value=dig),
    ):
        assert lb._socket("ep.example.com") is sock
    assert calls == [("ep.example.com", 5432), ("10.0.0.7", 5432)]


def test_connect_uses_the_read_write_endpoint_and_a_fresh_token():
    client = _client()
    read_only = SimpleNamespace(
        name=f"{BRANCH}/endpoints/ro",
        status=SimpleNamespace(
            endpoint_type=lb.EndpointType.ENDPOINT_TYPE_READ_ONLY,
            hosts=SimpleNamespace(host="ro.example.com"),
        ),
    )
    primary = SimpleNamespace(
        name=f"{BRANCH}/endpoints/primary",
        status=SimpleNamespace(
            endpoint_type=lb.EndpointType.ENDPOINT_TYPE_READ_WRITE,
            hosts=SimpleNamespace(host="rw.example.com"),
        ),
    )
    client.postgres.list_endpoints.return_value = [read_only, primary]
    client.postgres.generate_database_credential.return_value.token = "tok"
    with (
        patch.object(lb, "_socket", return_value="sock") as make_socket,
        patch("pg8000.native.Connection") as connection,
    ):
        lb.connect(client, _plan(client), "kasal", ME)

    client.postgres.generate_database_credential.assert_called_once_with(
        endpoint=f"{BRANCH}/endpoints/primary"
    )
    make_socket.assert_called_once_with("rw.example.com")
    kwargs = connection.call_args.kwargs
    assert (kwargs["user"], kwargs["host"], kwargs["database"], kwargs["password"]) == (
        ME,
        "rw.example.com",
        "kasal",
        "tok",
    )


def test_grant_the_deployer_may_not_make_names_the_owner_and_statement():
    """The live case: pgvector sits in a schema another principal owns, and the
    deployer is neither its owner nor a superuser."""
    conn = FakeConn(privileges={"CONNECT", "CREATE"}, vector_home="kasal", grant_fails=True)
    with pytest.raises(ValueError) as err:
        lb.grant_sql(conn, "kasal", SP)
    message = str(err.value)
    assert f'GRANT USAGE ON SCHEMA "kasal" TO "{SP}"' in message
    assert "owner-sp" in message
    assert "permission denied for schema kasal" in message


# --- app superuser (opt-in) -------------------------------------------------


def _superuser_plan(client):
    return _plan(client, {"app_superuser": True})


def test_new_app_role_joins_databricks_superuser_when_opted_in():
    client = _client()
    lb.ensure_app_role(client, _superuser_plan(client), SP)
    spec = client.postgres.create_role.call_args.kwargs["role"].spec
    assert spec.membership_roles == [lb.SUPERUSER]
    client.postgres.update_role.assert_not_called()


def test_existing_app_role_is_added_to_databricks_superuser_via_the_api():
    """The live case: the platform created the app's role from the resource,
    and only the Lakebase API can give it access to an orphan-owned schema."""
    client = MagicMock()
    client.current_user.me.return_value.user_name = ME
    client.postgres.list_roles.side_effect = lambda parent: [_role(ME), _role(SP)]
    lb.ensure_app_role(client, _superuser_plan(client), SP)

    kwargs = client.postgres.update_role.call_args.kwargs
    assert kwargs["name"] == f"{BRANCH}/roles/{SP}"
    assert kwargs["role"].spec.membership_roles == [lb.SUPERUSER]
    assert kwargs["update_mask"].ToJsonString() == "spec.membership_roles"
    client.postgres.update_role.return_value.wait.assert_called_once()


def test_app_role_already_superuser_is_not_updated():
    client = _client(roles=(ME,))
    client.postgres.list_roles.side_effect = lambda parent: [
        _role(ME),
        _role(SP, [lb.SUPERUSER]),
    ]
    lb.ensure_app_role(client, _superuser_plan(client), SP)
    client.postgres.update_role.assert_not_called()
    client.postgres.create_role.assert_not_called()


def test_without_opt_in_an_existing_role_is_left_as_it_is():
    client = _client(roles=(ME, SP))
    lb.ensure_app_role(client, _plan(client), SP)
    client.postgres.update_role.assert_not_called()


def test_role_created_concurrently_still_gets_superuser():
    client = _client()
    calls = {"n": 0}

    def roles(parent):
        calls["n"] += 1
        return [_role(ME)] if calls["n"] <= 2 else [_role(ME), _role(SP)]

    client.postgres.list_roles.side_effect = roles
    client.postgres.create_role.return_value.wait.side_effect = AlreadyExists("exists")
    lb.ensure_app_role(client, _superuser_plan(client), SP)
    client.postgres.update_role.assert_called_once()
