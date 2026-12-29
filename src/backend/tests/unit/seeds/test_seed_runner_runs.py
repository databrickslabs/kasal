"""Seed runner: run_seeders and run_all_seeders, including the fast/slow split."""

from collections import OrderedDict
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.seeds import seed_runner
from src.seeds.errors import SeedingError

from .seed_runner_support import make_seeders_dict


class TestRunSeeders:
    """Tests for run_seeders(seeders_to_run)."""

    @pytest.mark.asyncio
    async def test_runs_single_valid_seeder(self):
        mock = AsyncMock()
        with patch.object(seed_runner, "SEEDERS", {"alpha": mock}):
            await seed_runner.run_seeders(["alpha"])
        mock.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_runs_multiple_seeders_in_order(self):
        call_order = []

        async def _make(name):
            async def _fn():
                call_order.append(name)

            return _fn

        seeders = OrderedDict()
        for n in ("a", "b", "c"):
            seeders[n] = AsyncMock(side_effect=lambda n=n: call_order.append(n))

        with patch.object(seed_runner, "SEEDERS", seeders):
            await seed_runner.run_seeders(["a", "b", "c"])

        assert call_order == ["a", "b", "c"]

    @pytest.mark.asyncio
    async def test_unknown_seeder_logs_warning(self):
        with patch.object(seed_runner, "SEEDERS", {}):
            with patch.object(seed_runner.logger, "warning") as mock_warn:
                await seed_runner.run_seeders(["nonexistent"])
        mock_warn.assert_called_once_with("Unknown seeder: nonexistent")

    @pytest.mark.asyncio
    async def test_multiple_unknown_seeders_log_each(self):
        with patch.object(seed_runner, "SEEDERS", {}):
            with patch.object(seed_runner.logger, "warning") as mock_warn:
                await seed_runner.run_seeders(["foo", "bar"])
        assert mock_warn.call_count == 2
        mock_warn.assert_any_call("Unknown seeder: foo")
        mock_warn.assert_any_call("Unknown seeder: bar")

    @pytest.mark.asyncio
    async def test_continues_on_failure(self):
        failing = AsyncMock(side_effect=RuntimeError("boom"))
        passing = AsyncMock()
        with patch.object(seed_runner, "SEEDERS", {"fail": failing, "pass": passing}):
            with pytest.raises(SeedingError) as exc:
                await seed_runner.run_seeders(["fail", "pass"])
        failing.assert_awaited_once()
        passing.assert_awaited_once()
        assert exc.value.failures == {"fail": "boom"}

    @pytest.mark.asyncio
    async def test_error_logged_on_failure(self):
        failing = AsyncMock(side_effect=ValueError("bad value"))
        with patch.object(seed_runner, "SEEDERS", {"broken": failing}):
            with patch.object(seed_runner.logger, "error") as mock_err:
                with pytest.raises(SeedingError):
                    await seed_runner.run_seeders(["broken"])
        # First error call is the message, second is the traceback
        assert mock_err.call_count >= 1
        assert "bad value" in str(mock_err.call_args_list[0])

    @pytest.mark.asyncio
    async def test_empty_list_does_nothing(self):
        mock = AsyncMock()
        with patch.object(seed_runner, "SEEDERS", {"x": mock}):
            await seed_runner.run_seeders([])
        mock.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_mix_of_valid_and_unknown(self):
        mock = AsyncMock()
        with patch.object(seed_runner, "SEEDERS", {"real": mock}):
            with patch.object(seed_runner.logger, "warning") as mock_warn:
                await seed_runner.run_seeders(["real", "fake"])
        mock.assert_awaited_once()
        mock_warn.assert_called_once_with("Unknown seeder: fake")


class TestRunAllSeeders:
    """Tests for run_all_seeders()."""

    @pytest.mark.asyncio
    async def test_empty_registry_is_a_failure(self):
        # An empty SEEDERS means the seeder imports failed: not a clean run.
        with patch.object(seed_runner, "SEEDERS", {}):
            with patch.object(
                seed_runner, "resync_postgres_sequences", new_callable=AsyncMock
            ) as mock_resync:
                with pytest.raises(SeedingError, match="no seeders are registered"):
                    await seed_runner.run_all_seeders()
        # resync should NOT be called when SEEDERS is empty
        mock_resync.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_fast_seeders_are_awaited(self):
        """Fast seeders (e.g. tools, schemas) should be awaited directly."""
        seeders = make_seeders_dict("tools", "schemas", "groups")
        with patch.object(seed_runner, "SEEDERS", seeders):
            with patch.object(
                seed_runner, "resync_postgres_sequences", new_callable=AsyncMock
            ):
                await seed_runner.run_all_seeders()
        for mock_fn in seeders.values():
            mock_fn.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_slow_seeders_are_awaited_after_the_fast_ones(self):
        """A slow seeder runs AFTER the fast ones and is awaited — never handed
        to a fire-and-forget create_task whose reference is dropped (the loop
        holds tasks weakly; the skills seeder vanished that way — issue #9)."""
        order = []

        async def fast():
            order.append("tools")

        async def slow():
            order.append("skills")

        seeders = OrderedDict(
            [
                ("skills", AsyncMock(side_effect=slow)),
                ("tools", AsyncMock(side_effect=fast)),
            ]
        )
        with patch.object(seed_runner, "SEEDERS", seeders):
            with patch.object(
                seed_runner, "resync_postgres_sequences", new_callable=AsyncMock
            ) as mock_resync:
                with patch("src.seeds.seed_runner.asyncio.create_task") as mock_task:
                    await seed_runner.run_all_seeders()
        assert order == ["tools", "skills"]
        seeders["skills"].assert_awaited_once()
        mock_task.assert_not_called()
        # The resync sees the slow seeder's rows too.
        mock_resync.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_slow_seeder_failure_is_logged_and_does_not_break_the_run(self):
        seeders = OrderedDict(
            [
                ("tools", AsyncMock()),
                ("skills", AsyncMock(side_effect=Exception("boom"))),
            ]
        )
        with patch.object(seed_runner, "SEEDERS", seeders):
            with patch.object(
                seed_runner, "resync_postgres_sequences", new_callable=AsyncMock
            ) as mock_resync:
                with pytest.raises(SeedingError) as exc:
                    await seed_runner.run_all_seeders()
        seeders["skills"].assert_awaited_once()
        mock_resync.assert_awaited_once()
        assert list(exc.value.failures) == ["skills"]

    @pytest.mark.asyncio
    async def test_fast_seeder_failure_continues(self):
        """If a fast seeder fails, subsequent fast seeders still run."""
        failing = AsyncMock(side_effect=Exception("fail"))
        passing = AsyncMock()
        seeders = OrderedDict([("tools", failing), ("schemas", passing)])
        with patch.object(seed_runner, "SEEDERS", seeders):
            with patch.object(
                seed_runner, "resync_postgres_sequences", new_callable=AsyncMock
            ):
                with pytest.raises(SeedingError):
                    await seed_runner.run_all_seeders()
        failing.assert_awaited_once()
        passing.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_resync_postgres_sequences_called(self):
        """resync_postgres_sequences should be called at the end."""
        seeders = make_seeders_dict("tools")
        with patch.object(seed_runner, "SEEDERS", seeders):
            with patch.object(
                seed_runner, "resync_postgres_sequences", new_callable=AsyncMock
            ) as mock_resync:
                await seed_runner.run_all_seeders()
        mock_resync.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_only_fast_seeders_directly_awaited(self):
        """Slow seeders are awaited too — after the fast ones, never via create_task."""
        fast_mock = AsyncMock()
        slow_mock = AsyncMock()
        seeders = OrderedDict(
            [
                ("api_keys", fast_mock),
                ("documentation", slow_mock),
            ]
        )
        with patch.object(seed_runner, "SEEDERS", seeders):
            with patch.object(
                seed_runner, "resync_postgres_sequences", new_callable=AsyncMock
            ):
                with patch("src.seeds.seed_runner.asyncio.create_task") as mock_task:
                    mock_task.return_value = MagicMock()
                    await seed_runner.run_all_seeders()
        fast_mock.assert_awaited_once()
        slow_mock.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_background_tasks_list_populated(self):
        """A slow seeder is awaited in place; no background task is created (issue #9)."""
        doc_mock = AsyncMock()
        fake_task = MagicMock()
        seeders = OrderedDict([("documentation", doc_mock)])
        with patch.object(seed_runner, "SEEDERS", seeders):
            with patch.object(
                seed_runner, "resync_postgres_sequences", new_callable=AsyncMock
            ):
                with patch(
                    "src.seeds.seed_runner.asyncio.create_task",
                    return_value=fake_task,
                ) as mock_task:
                    await seed_runner.run_all_seeders()
        mock_task.assert_not_called()

    @pytest.mark.asyncio
    async def test_all_fast_seeder_names_handled(self):
        """Every name in the fast_seeders list should be directly awaited."""
        fast_names = [
            "groups",
            "api_keys",
            "tools",
            "schemas",
            "prompt_templates",
            "model_configs",
            "example_crews",
        ]
        seeders = make_seeders_dict(*fast_names)
        with patch.object(seed_runner, "SEEDERS", seeders):
            with patch.object(
                seed_runner, "resync_postgres_sequences", new_callable=AsyncMock
            ):
                await seed_runner.run_all_seeders()
        for name in fast_names:
            seeders[name].assert_awaited_once()


class TestRunAllSeedersIntegration:
    """Integration-style tests combining fast and slow seeders."""

    @pytest.mark.asyncio
    async def test_mixed_fast_and_slow_seeders(self):
        """Simulate the real scenario with both fast and slow seeders."""
        fast_mock = AsyncMock()
        slow_mock = AsyncMock()
        fake_task = MagicMock()

        seeders = OrderedDict(
            [
                ("tools", fast_mock),
                ("documentation", slow_mock),
            ]
        )

        with patch.object(seed_runner, "SEEDERS", seeders):
            with patch.object(
                seed_runner, "resync_postgres_sequences", new_callable=AsyncMock
            ) as mock_resync:
                with patch(
                    "src.seeds.seed_runner.asyncio.create_task",
                    return_value=fake_task,
                ):
                    await seed_runner.run_all_seeders()

        # Fast seeder awaited directly
        fast_mock.assert_awaited_once()
        # The slow seeder is awaited as well (after the fast ones).
        slow_mock.assert_awaited_once()
        # Resync called
        mock_resync.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_all_seeders_scenario(self):
        """Simulate having every registerable seeder present at once."""
        all_names = [
            "tools",
            "schemas",
            "prompt_templates",
            "model_configs",
            "documentation",
            "groups",
            "api_keys",
            "example_crews",
        ]
        seeders = make_seeders_dict(*all_names)

        with patch.object(seed_runner, "SEEDERS", seeders):
            with patch.object(
                seed_runner, "resync_postgres_sequences", new_callable=AsyncMock
            ):
                with patch(
                    "src.seeds.seed_runner.asyncio.create_task",
                    return_value=MagicMock(),
                ):
                    await seed_runner.run_all_seeders()

        # Fast seeders should be awaited
        fast_names = [
            "tools",
            "schemas",
            "prompt_templates",
            "model_configs",
            "groups",
            "api_keys",
            "example_crews",
        ]
        for name in fast_names:
            seeders[name].assert_awaited_once()

        # Documentation should NOT be directly awaited
        seeders["documentation"].assert_awaited_once()
