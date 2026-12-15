"""Tests for src/deploy_shared_owner.py — the deploy's half of the shared schema.

The real-server test needs ``KASAL_TEST_POSTGRES_URL`` (see
``tests/unit/db/test_installation_schema_on_postgres.py``) and skips without it.
"""

import os
import sys
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from sqlalchemy.engine import make_url

sys.path.insert(
    0, os.path.join(os.path.dirname(__file__), "..", "..", "..", "..", "src")
)

import deploy_shared_owner as shared
from pg8000.native import Connection, DatabaseError

from tests.unit.db.test_installation_schema_on_postgres import (
    _PASSWORD,
    _fresh_database,
    _fresh_heal_reports,  # noqa: F401 — autouse: keep heal reports per test
)
from tests.unit.db.test_shared_schema_on_postgres import _start_shared


# --- CREATEROLE, only for the one statement -----------------------------------


class _Conn:
    def __init__(self, *, exists=False, create_fails=False):
        self.exists, self.create_fails, self.ran = exists, create_fails, []

    def run(self, sql, **params):
        if sql.startswith("SELECT 1 FROM pg_roles"):
            return [[1]] if self.exists else []
        if sql.startswith("CREATE ROLE") and self.create_fails:
            raise DatabaseError({"C": "42501", "M": "permission denied to create role"})
        self.ran.append(sql)
        return []

    def close(self):
        pass


def _plan():
    return SimpleNamespace(user_name="me@example.com", deployer=SimpleNamespace(name="r/me"))


def _createrole_calls(client):
    return [
        call.kwargs["role"].spec.attributes.createrole
        for call in client.postgres.update_role.call_args_list
    ]


def test_an_existing_role_is_left_alone():
    client, conn = MagicMock(), _Conn(exists=True)
    shared.ensure_owner_role(client, _plan(), "db", lambda *a: conn)
    assert conn.ran == []
    client.postgres.update_role.assert_not_called()


def test_a_deployer_with_createrole_creates_it_directly():
    client, conn = MagicMock(), _Conn()
    shared.ensure_owner_role(client, _plan(), "db", lambda *a: conn)
    assert conn.ran == ['CREATE ROLE "kasal_owner" NOLOGIN']
    client.postgres.update_role.assert_not_called()


def test_createrole_is_granted_for_one_statement_and_taken_back():
    client = MagicMock()
    conns = iter([_Conn(create_fails=True), _Conn()])
    shared.ensure_owner_role(client, _plan(), "db", lambda *a: next(conns))
    assert _createrole_calls(client) == [True, False]


def test_createrole_is_taken_back_even_when_creation_still_fails():
    client = MagicMock()
    conns = iter([_Conn(create_fails=True), _Conn(create_fails=True)])
    with pytest.raises(DatabaseError):
        shared.ensure_owner_role(client, _plan(), "db", lambda *a: next(conns))
    assert _createrole_calls(client) == [True, False]


# --- the whole thing, on a real server -----------------------------------------


def _pg8000(url, user, password=None):
    return Connection(
        user=user,
        host=url.host or "localhost",
        port=url.port or 5432,
        database=url.database,
        password=password,
    )


async def test_the_deploy_prepares_a_database_two_apps_then_share(monkeypatch):
    """As on Lakebase: the deployer is no superuser, only CREATEROLE + CREATE on
    the database; the apps may only connect and create schemas."""
    async with _fresh_database(pgvector=True) as db:
        owner, schema = f"kasal_owner_{db.tag}", f"kasal_shared_{db.tag}"
        monkeypatch.setattr(shared, "OWNER_ROLE", owner)
        monkeypatch.setattr(shared, "SHARED_SCHEMA", schema)
        first, second = await db.role("a"), await db.role("b")
        deployer = f"deployer_{db.tag}"
        async with db.admin.connect() as conn:
            await conn.exec_driver_sql(
                f"CREATE ROLE {deployer} LOGIN CREATEROLE PASSWORD '{_PASSWORD}'"
            )
            await conn.exec_driver_sql(
                f'GRANT CONNECT, CREATE ON DATABASE "{db.url.database}" TO {deployer}'
            )
        db.roles.extend([owner, deployer])  # dropped in this order at teardown

        def connect(*_args):
            return _pg8000(db.url, deployer, _PASSWORD)

        plan = SimpleNamespace(user_name=deployer, deployer=None)
        shared.ensure_owner_role(MagicMock(), plan, db.url.database, connect)
        for app_role in (first, second):
            conn = connect()
            try:
                shared.share_with_app(conn, app_role)
                shared.share_with_app(conn, app_role)  # every deploy repeats it
            finally:
                conn.close()

        first_gaps, _ = await _start_shared(db, first, schema, owner, monkeypatch)
        second_gaps, _ = await _start_shared(db, second, schema, owner, monkeypatch)

        assert first_gaps == () and second_gaps == ()
        assert await db.owners(schema) == {owner}


async def test_a_database_owner_without_create_of_its_own_still_sets_it_up(
    monkeypatch,
):
    """Lakebase: the deployer OWNS the database, but the platform stripped CREATE
    from the owner's ACL entry. As owner it may still GRANT CREATE to the role,
    which then creates the schema itself."""
    async with _fresh_database(pgvector=True) as db:
        owner, schema = f"kasal_owner_{db.tag}", f"kasal_shared_{db.tag}"
        monkeypatch.setattr(shared, "OWNER_ROLE", owner)
        monkeypatch.setattr(shared, "SHARED_SCHEMA", schema)
        app_role = await db.role("a")
        deployer = f"deployer_{db.tag}"
        async with db.admin.connect() as conn:
            await conn.exec_driver_sql(
                f"CREATE ROLE {deployer} LOGIN CREATEROLE PASSWORD '{_PASSWORD}'"
            )
            await conn.exec_driver_sql(
                f'ALTER DATABASE "{db.url.database}" OWNER TO {deployer}'
            )
        db.roles.extend([owner, deployer])

        def connect(*_args):
            return _pg8000(db.url, deployer, _PASSWORD)

        conn = connect()
        try:
            conn.run(f'REVOKE CREATE ON DATABASE "{db.url.database}" FROM {deployer}')
            assert not conn.run("SELECT has_database_privilege(current_database(), 'CREATE')")[0][0]
        finally:
            conn.close()

        shared.ensure_owner_role(
            MagicMock(), SimpleNamespace(user_name=deployer, deployer=None),
            db.url.database, connect,
        )
        conn = connect()
        try:
            shared.share_with_app(conn, app_role)
            schema_owner = conn.run(
                "SELECT pg_get_userbyid(nspowner) FROM pg_namespace WHERE nspname = :s",
                s=schema,
            )[0][0]
        finally:
            conn.close()

        assert schema_owner == owner
        gaps, _ = await _start_shared(db, app_role, schema, owner, monkeypatch)
        assert gaps == ()


async def test_without_admin_on_the_role_the_deploy_says_who_must_grant(monkeypatch):
    async with _fresh_database(pgvector=True) as db:
        owner = f"kasal_owner_{db.tag}"
        monkeypatch.setattr(shared, "OWNER_ROLE", owner)
        app_role, outsider = await db.role("a"), await db.role("b")
        async with db.admin.connect() as conn:
            await conn.exec_driver_sql(f"CREATE ROLE {owner} NOLOGIN")
        db.roles.append(owner)

        conn = _pg8000(db.url, outsider, _PASSWORD)
        try:
            with pytest.raises(ValueError) as err:
                shared.share_with_app(conn, app_role)
        finally:
            conn.close()
        assert f'GRANT {owner} TO "{app_role}" WITH INHERIT TRUE, SET TRUE' in str(
            err.value
        )


def test_the_real_server_tests_know_where_to_connect():
    url = os.environ.get("KASAL_TEST_POSTGRES_URL", "")
    if not url:
        pytest.skip("KASAL_TEST_POSTGRES_URL is not set")
    assert make_url(url).database
