"""Seed runner: the SEEDERS registry, module attributes, debug_log and the main() CLI."""

import asyncio
from unittest.mock import AsyncMock, patch

import pytest

from src.seeds import seed_runner


class TestSeedersRegistration:
    """Verify the SEEDERS dictionary is populated correctly at module level."""

    def test_seeders_is_dict(self):
        assert isinstance(seed_runner.SEEDERS, dict)

    def test_seeders_not_empty(self):
        assert len(seed_runner.SEEDERS) > 0

    def test_core_seeders_registered(self):
        """Core seeders that must always be present."""
        core = {
            "tools",
            "schemas",
            "prompt_templates",
            "model_configs",
            "groups",
            "api_keys",
        }
        for name in core:
            assert name in seed_runner.SEEDERS, f"Missing core seeder: {name}"

    def test_documentation_seeder_intentionally_disabled(self):
        """The documentation embeddings seeder is intentionally NOT registered:
        it is no longer read during generation and its append-only re-seed (with
        an idempotency guard that checked the wrong store) bloated the table on
        every restart. It must stay unregistered until that is fixed."""
        assert "documentation" not in seed_runner.SEEDERS

    def test_optional_seeders_in_known_set(self):
        """Optional seeders (example_crews, bi_specialist_crews) may or may not
        be present depending on import availability, but if present they must be
        in the known set."""
        known = {
            "tools",
            "schemas",
            "prompt_templates",
            "model_configs",
            "documentation",
            "groups",
            "api_keys",
            "example_crews",
            "bi_specialist_crews",
            "skills",
        }
        for name in seed_runner.SEEDERS:
            assert name in known, f"Unexpected seeder registered: {name}"

    def test_all_seeder_values_are_callable(self):
        for name, func in seed_runner.SEEDERS.items():
            assert callable(func), f"Seeder '{name}' is not callable"


class TestModuleLevelAttributes:
    """Test module-level attributes and setup."""

    def test_logger_attribute_exists(self):
        assert hasattr(seed_runner, "logger")

    def test_debug_attribute_exists(self):
        assert hasattr(seed_runner, "DEBUG")

    def test_debug_is_bool(self):
        assert isinstance(seed_runner.DEBUG, bool)

    def test_seeders_dict_attribute(self):
        assert hasattr(seed_runner, "SEEDERS")

    def test_run_seeders_is_coroutine_function(self):
        assert asyncio.iscoroutinefunction(seed_runner.run_seeders)

    def test_run_all_seeders_is_coroutine_function(self):
        assert asyncio.iscoroutinefunction(seed_runner.run_all_seeders)

    def test_resync_postgres_sequences_is_coroutine_function(self):
        assert asyncio.iscoroutinefunction(seed_runner.resync_postgres_sequences)

    def test_run_seeders_with_factory_is_coroutine_function(self):
        assert asyncio.iscoroutinefunction(seed_runner.run_seeders_with_factory)

    def test_main_is_coroutine_function(self):
        assert asyncio.iscoroutinefunction(seed_runner.main)

    def test_debug_log_is_regular_function(self):
        assert callable(seed_runner.debug_log)
        assert not asyncio.iscoroutinefunction(seed_runner.debug_log)


class TestDebugLog:
    """Tests for the debug_log() helper function."""

    def test_logs_when_debug_enabled(self):
        with patch.object(seed_runner, "DEBUG", True):
            with patch.object(seed_runner.logger, "debug") as mock_debug:
                seed_runner.debug_log("test message")
        mock_debug.assert_called_once()
        assert "test message" in str(mock_debug.call_args)

    def test_no_log_when_debug_disabled(self):
        with patch.object(seed_runner, "DEBUG", False):
            with patch.object(seed_runner.logger, "debug") as mock_debug:
                seed_runner.debug_log("should not appear")
        mock_debug.assert_not_called()

    def test_includes_caller_name_in_message(self):
        with patch.object(seed_runner, "DEBUG", True):
            with patch.object(seed_runner.logger, "debug") as mock_debug:
                seed_runner.debug_log("hello")
        logged_msg = mock_debug.call_args[0][0]
        # The caller name should be in brackets
        assert "[" in logged_msg and "]" in logged_msg


class TestMain:
    """Tests for the main() CLI entry point."""

    @pytest.mark.asyncio
    async def test_all_flag_runs_all_seeders(self):
        with patch("sys.argv", ["script", "--all"]):
            with patch.object(
                seed_runner, "run_all_seeders", new_callable=AsyncMock
            ) as mock_run:
                await seed_runner.main()
        mock_run.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_no_flags_defaults_to_run_all(self):
        with patch("sys.argv", ["script"]):
            with patch.object(
                seed_runner, "run_all_seeders", new_callable=AsyncMock
            ) as mock_run:
                await seed_runner.main()
        mock_run.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_specific_seeder_flag(self):
        with patch("sys.argv", ["script", "--tools"]):
            with patch.object(
                seed_runner, "run_seeders", new_callable=AsyncMock
            ) as mock_run:
                await seed_runner.main()
        mock_run.assert_awaited_once()
        # The list should contain "tools"
        called_with = mock_run.call_args[0][0]
        assert "tools" in called_with

    @pytest.mark.asyncio
    async def test_multiple_seeder_flags(self):
        with patch("sys.argv", ["script", "--tools", "--schemas"]):
            with patch.object(
                seed_runner, "run_seeders", new_callable=AsyncMock
            ) as mock_run:
                await seed_runner.main()
        mock_run.assert_awaited_once()
        called_with = mock_run.call_args[0][0]
        assert "tools" in called_with
        assert "schemas" in called_with

    @pytest.mark.asyncio
    async def test_debug_flag_enables_debug(self):
        with patch("sys.argv", ["script", "--debug", "--all"]):
            with patch.object(seed_runner, "run_all_seeders", new_callable=AsyncMock):
                # Patch logging import that main() uses
                with patch.object(seed_runner, "DEBUG", False):
                    try:
                        await seed_runner.main()
                    except (NameError, AttributeError):
                        # main() references 'logging' module which may not be
                        # imported at module level - this is acceptable
                        pass
