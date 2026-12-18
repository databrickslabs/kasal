"""The tools seeder writes on a connection of its own on local SQLite.

Every session of the local database shares one connection (StaticPool); a commit of the
seeder that landed while another session's write (with RETURNING) was still reading its rows
failed with "cannot commit transaction - SQL statements in progress" (2 of 29 tools in a live
run). The reproduction of that failure is in
``tests/unit/services/execution/test_status_run_name_private_connection.py``."""

from types import SimpleNamespace


def test_the_tools_seeder_takes_a_private_connection_on_local_sqlite(monkeypatch):
    from src.seeds import tools as seed

    private = object()
    monkeypatch.setattr(
        "src.db.session._get_isolated_sqlite_session_factory", lambda: lambda: private
    )
    monkeypatch.setattr(
        seed, "async_session_factory", SimpleNamespace(is_lakebase=False)
    )
    monkeypatch.setattr(
        "src.config.settings.settings.DATABASE_URI", "sqlite+aiosqlite:///x.db"
    )
    assert seed._seed_session() is private


def test_the_tools_seeder_uses_a_lakebase_factory_as_it_is(monkeypatch):
    from src.seeds import tools as seed

    session = object()

    class Lakebase:
        is_lakebase = True

        def __call__(self):
            return session

    monkeypatch.setattr(seed, "async_session_factory", Lakebase())
    assert seed._seed_session() is session
