"""Seed runner: Postgres sequence resync and run_seeders_with_factory."""

import types
from collections import OrderedDict
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.seeds import seed_runner
from src.seeds.errors import SeedingError

from .seed_runner_support import make_seeders_dict


class TestResyncPostgresSequences:
    """Tests for resync_postgres_sequences()."""

    @pytest.mark.asyncio
    async def test_skips_for_sqlite(self):
        """When DATABASE_URI contains 'sqlite', function should return early."""
        mock_settings = MagicMock()
        mock_settings.DATABASE_URI = "sqlite+aiosqlite:///test.db"
        with patch("src.seeds.seed_runner.settings", mock_settings, create=True):
            # Patch the import inside the function
            with patch.dict(
                "sys.modules",
                {"src.config.settings": MagicMock(settings=mock_settings)},
            ):
                await seed_runner.resync_postgres_sequences()
        # No exception means it returned early - success

    @staticmethod
    def _postgres_session(rows):
        listing = MagicMock()
        listing.fetchall.return_value = rows
        session = AsyncMock()
        session.execute = AsyncMock(side_effect=[listing, MagicMock()])
        session.commit = AsyncMock()
        ctx = AsyncMock()
        ctx.__aenter__ = AsyncMock(return_value=session)
        ctx.__aexit__ = AsyncMock(return_value=False)
        settings = MagicMock()
        settings.DATABASE_URI = "postgresql+asyncpg://u" ":p@h/db"
        return session, MagicMock(return_value=ctx), MagicMock(settings=settings)

    @pytest.mark.asyncio
    async def test_one_listing_then_one_statement_for_every_sequence(self):
        from src.repositories.tool_repository import TOOL_ID_FLOOR

        session, factory, settings_mod = self._postgres_session(
            [
                ("kasal", "tools_id_seq", "tools", "id"),
                ("kasal", "users_id_seq", "users", "id"),
            ]
        )
        with patch.dict("sys.modules", {"src.config.settings": settings_mod}):
            with patch("src.db.session.async_session_factory", factory, create=True):
                await seed_runner.resync_postgres_sequences()

        assert session.execute.await_count == 2
        resync, params = session.execute.await_args_list[1].args
        assert str(resync).count("setval(") == 2
        assert params == {
            "seq0": '"kasal"."tools_id_seq"',
            "floor0": TOOL_ID_FLOOR,
            "seq1": '"kasal"."users_id_seq"',
            "floor1": 1,
        }
        session.commit.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_no_owned_sequences_runs_no_resync(self):
        session, factory, settings_mod = self._postgres_session([])
        with patch.dict("sys.modules", {"src.config.settings": settings_mod}):
            with patch("src.db.session.async_session_factory", factory, create=True):
                await seed_runner.resync_postgres_sequences()

        assert session.execute.await_count == 1
        session.commit.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_handles_outer_exception_gracefully(self):
        """If the entire resync fails, it should log and not raise."""
        with patch.dict(
            "sys.modules",
            {"src.config.settings": MagicMock(side_effect=ImportError("no module"))},
        ):
            # This should not raise
            await seed_runner.resync_postgres_sequences()

    @pytest.mark.asyncio
    async def test_handles_settings_import_error(self):
        """If settings import fails, the outer except should catch it."""
        original_import = (
            __builtins__.__import__
            if hasattr(__builtins__, "__import__")
            else __import__
        )

        def failing_import(name, *args, **kwargs):
            if name == "src.config.settings":
                raise ImportError("boom")
            return original_import(name, *args, **kwargs)

        # The function uses from ... import, which we can break by removing from sys.modules
        # Simplest: just patch to raise at the top level
        with patch.object(seed_runner.logger, "debug"):
            with patch.dict(
                "sys.modules",
                {"src.config.settings": None},
            ):
                # When the module is None in sys.modules, import will raise
                # The outer except in resync_postgres_sequences should catch it
                await seed_runner.resync_postgres_sequences()


class TestRunSeedersWithFactory:
    """Tests for run_seeders_with_factory(factory, exclude)."""

    @pytest.mark.asyncio
    async def test_empty_registry_is_a_failure(self):
        with patch.object(seed_runner, "SEEDERS", {}):
            with pytest.raises(SeedingError, match="no seeders are registered"):
                await seed_runner.run_seeders_with_factory(MagicMock())

    @pytest.mark.asyncio
    async def test_patches_session_factory_on_modules(self):
        """The factory arg should replace async_session_factory on seeder modules."""
        custom_factory = MagicMock(name="custom_factory")
        seeder_mock = AsyncMock()

        # Create a fake module with async_session_factory attribute
        fake_mod = types.ModuleType("src.seeds.tools")
        fake_mod.async_session_factory = MagicMock(name="original_factory")
        fake_mod.seed = seeder_mock
        original_factory = fake_mod.async_session_factory

        seeders = OrderedDict([("tools", seeder_mock)])

        with patch.object(seed_runner, "SEEDERS", seeders):
            with patch.dict("sys.modules", {"src.seeds.tools": fake_mod}):
                captured_factory = {}

                async def capture_factory():
                    captured_factory["during"] = fake_mod.async_session_factory

                seeder_mock.side_effect = capture_factory
                await seed_runner.run_seeders_with_factory(custom_factory)

        # During execution, the factory should have been the custom one
        assert captured_factory["during"] is custom_factory
        # After execution, the original should be restored
        assert fake_mod.async_session_factory is original_factory

    @pytest.mark.asyncio
    async def test_restores_original_factory_after_success(self):
        """Original session factories are restored after seeders complete."""
        custom_factory = MagicMock()
        original_factory = MagicMock(name="original")

        fake_mod = types.ModuleType("src.seeds.schemas")
        fake_mod.async_session_factory = original_factory
        fake_mod.seed = AsyncMock()

        seeders = OrderedDict([("schemas", AsyncMock())])

        with patch.object(seed_runner, "SEEDERS", seeders):
            with patch.dict("sys.modules", {"src.seeds.schemas": fake_mod}):
                await seed_runner.run_seeders_with_factory(custom_factory)

        assert fake_mod.async_session_factory is original_factory

    @pytest.mark.asyncio
    async def test_restores_original_factory_after_failure(self):
        """Original factories restored even when a seeder raises."""
        custom_factory = MagicMock()
        original_factory = MagicMock(name="original")

        fake_mod = types.ModuleType("src.seeds.tools")
        fake_mod.async_session_factory = original_factory

        failing_seeder = AsyncMock(side_effect=RuntimeError("crash"))
        seeders = OrderedDict([("tools", failing_seeder)])

        with patch.object(seed_runner, "SEEDERS", seeders):
            with patch.dict("sys.modules", {"src.seeds.tools": fake_mod}):
                with pytest.raises(SeedingError):
                    await seed_runner.run_seeders_with_factory(custom_factory)

        # Factory should still be restored despite the error
        assert fake_mod.async_session_factory is original_factory

    @pytest.mark.asyncio
    async def test_exclude_set_skips_seeders(self):
        """Seeders in the exclude set should not be called."""
        mock_tools = AsyncMock()
        mock_docs = AsyncMock()
        seeders = OrderedDict([("tools", mock_tools), ("documentation", mock_docs)])

        with patch.object(seed_runner, "SEEDERS", seeders):
            await seed_runner.run_seeders_with_factory(
                MagicMock(), exclude={"documentation"}
            )

        mock_tools.assert_awaited_once()
        mock_docs.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_exclude_none_defaults_to_empty(self):
        """When exclude is None, all seeders should run."""
        mock_a = AsyncMock()
        mock_b = AsyncMock()
        seeders = OrderedDict([("a", mock_a), ("b", mock_b)])

        with patch.object(seed_runner, "SEEDERS", seeders):
            await seed_runner.run_seeders_with_factory(MagicMock(), exclude=None)

        mock_a.assert_awaited_once()
        mock_b.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_exclude_multiple_seeders(self):
        """Multiple seeders can be excluded."""
        mock_a = AsyncMock()
        mock_b = AsyncMock()
        mock_c = AsyncMock()
        seeders = OrderedDict([("a", mock_a), ("b", mock_b), ("c", mock_c)])

        with patch.object(seed_runner, "SEEDERS", seeders):
            await seed_runner.run_seeders_with_factory(MagicMock(), exclude={"a", "c"})

        mock_a.assert_not_awaited()
        mock_b.assert_awaited_once()
        mock_c.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_every_registered_seeder_module_is_patched_including_skills(self):
        """The Lakebase path must redirect EVERY seeder — src.seeds.skills was
        missing from the hand-maintained list, so skills seeded into the local
        database while everything else went to Lakebase (issue #9)."""
        import types

        fake_skills = types.ModuleType("src.seeds.skills")
        fake_skills.async_session_factory = MagicMock(name="orig_skills")
        seen = {}

        async def skills_seed():
            seen["during"] = fake_skills.async_session_factory

        seeders = OrderedDict([("skills", skills_seed)])
        new_factory = MagicMock(name="lakebase_factory")
        with patch.object(seed_runner, "SEEDERS", seeders):
            with patch.dict("sys.modules", {"src.seeds.skills": fake_skills}):
                await seed_runner.run_seeders_with_factory(new_factory)
        assert seen["during"] is new_factory
        assert fake_skills.async_session_factory is not new_factory  # restored

    @pytest.mark.asyncio
    async def test_only_modules_with_async_session_factory_are_patched(self):
        """Modules without async_session_factory should not be touched."""
        custom_factory = MagicMock()
        seeder_mock = AsyncMock()

        # Module WITH async_session_factory
        mod_with = types.ModuleType("src.seeds.tools")
        mod_with.async_session_factory = MagicMock(name="orig_tools")

        # Module WITHOUT async_session_factory
        mod_without = types.ModuleType("src.seeds.schemas")
        # Don't set async_session_factory

        seeders = OrderedDict([("tools", seeder_mock), ("schemas", AsyncMock())])

        with patch.object(seed_runner, "SEEDERS", seeders):
            with patch.dict(
                "sys.modules",
                {
                    "src.seeds.tools": mod_with,
                    "src.seeds.schemas": mod_without,
                },
            ):
                await seed_runner.run_seeders_with_factory(custom_factory)

        # mod_without should never have had async_session_factory set
        assert not hasattr(mod_without, "async_session_factory")

    @pytest.mark.asyncio
    async def test_seeder_error_logged_and_continues(self):
        """If a seeder fails, error is logged and next seeder still runs."""
        failing = AsyncMock(side_effect=Exception("seeder crash"))
        passing = AsyncMock()
        seeders = OrderedDict([("fail", failing), ("pass", passing)])

        with patch.object(seed_runner, "SEEDERS", seeders):
            with patch.object(seed_runner.logger, "error") as mock_err:
                with pytest.raises(SeedingError):
                    await seed_runner.run_seeders_with_factory(MagicMock())

        failing.assert_awaited_once()
        passing.assert_awaited_once()
        assert mock_err.call_count >= 1

    @pytest.mark.asyncio
    async def test_excluded_seeder_logged(self):
        """Excluded seeders should produce an info log message."""
        seeders = OrderedDict([("docs", AsyncMock())])

        with patch.object(seed_runner, "SEEDERS", seeders):
            with patch.object(seed_runner.logger, "info") as mock_info:
                await seed_runner.run_seeders_with_factory(
                    MagicMock(), exclude={"docs"}
                )

        info_messages = [str(c) for c in mock_info.call_args_list]
        assert any("Skipping docs" in msg for msg in info_messages)

    @pytest.mark.asyncio
    async def test_patches_all_known_seed_modules(self):
        """All known seed module names should be checked in sys.modules."""
        custom_factory = MagicMock()
        known_module_names = [
            "src.seeds.tools",
            "src.seeds.schemas",
            "src.seeds.prompt_templates",
            "src.seeds.model_configs",
            "src.seeds.documentation",
            "src.seeds.groups",
            "src.seeds.api_keys",
            "src.seeds.example_crews",
        ]

        fake_modules = {}
        originals = {}
        for mod_name in known_module_names:
            mod = types.ModuleType(mod_name)
            orig = MagicMock(name=f"orig_{mod_name}")
            mod.async_session_factory = orig
            fake_modules[mod_name] = mod
            originals[mod_name] = orig

        seeders = make_seeders_dict("tools")

        with patch.object(seed_runner, "SEEDERS", seeders):
            with patch.dict("sys.modules", fake_modules):
                await seed_runner.run_seeders_with_factory(custom_factory)

        # All modules should have their originals restored
        for mod_name in known_module_names:
            assert fake_modules[mod_name].async_session_factory is originals[mod_name]
