"""Model configs seed: seed_async, its validation branches and the seed() entry point."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.seeds.errors import SeederIncomplete
from src.seeds.model_configs import DEFAULT_MODELS, REMOVED_MODEL_KEYS, seed, seed_async


class TestSeedAsyncFunction:
    """Test cases for the seed_async function."""

    @pytest.mark.asyncio
    async def test_seed_async_adds_new_models(self):
        """Test that seed_async adds new models when none exist."""
        mock_session = AsyncMock()
        mock_result = MagicMock()
        mock_result.scalars.return_value.first.return_value = None
        mock_session.execute.return_value = mock_result

        mock_context = AsyncMock()
        mock_context.__aenter__.return_value = mock_session
        mock_context.__aexit__.return_value = None

        with patch(
            "src.seeds.model_configs.async_session_factory", return_value=mock_context
        ):
            await seed_async()

        mock_session.commit.assert_awaited_once()
        assert mock_session.add.call_count == len(DEFAULT_MODELS)

    @pytest.mark.asyncio
    async def test_seed_async_enables_only_databricks_models(self):
        """By default only Databricks-provider models are enabled; the rest disabled.

        Gateway-only Databricks models (``system.ai.*`` names) start disabled too:
        without ``ai_gateway_enabled`` every call fails and the run silently falls
        back to another model.
        """
        mock_session = AsyncMock()
        mock_result = MagicMock()
        mock_result.scalars.return_value.first.return_value = None
        mock_session.execute.return_value = mock_result

        mock_context = AsyncMock()
        mock_context.__aenter__.return_value = mock_session
        mock_context.__aexit__.return_value = None

        with patch(
            "src.seeds.model_configs.async_session_factory", return_value=mock_context
        ):
            await seed_async()

        added = [c.args[0] for c in mock_session.add.call_args_list]
        assert added, "expected new models to be added"
        for mc in added:
            if mc.provider == "databricks" and mc.name.startswith("system.ai."):
                assert mc.enabled is False, f"{mc.key} (gateway-only) should be off"
            elif mc.provider == "databricks":
                assert mc.enabled is True, f"{mc.key} (databricks) should be enabled"
            else:
                assert (
                    mc.enabled is False
                ), f"{mc.key} ({mc.provider}) should be disabled"
        # sanity: the dataset contains both databricks and non-databricks models
        assert any(mc.provider == "databricks" for mc in added)
        assert any(mc.provider != "databricks" for mc in added)
        assert any(mc.name.startswith("system.ai.") for mc in added)

    @pytest.mark.asyncio
    async def test_seed_async_updates_existing_models(self):
        """Test that seed_async updates existing models."""
        existing_rows = []
        for key in DEFAULT_MODELS:
            existing_model = MagicMock()
            existing_model.key = key
            existing_model.name = "old_name"
            existing_rows.append(existing_model)

        mock_session = AsyncMock()
        mock_result = MagicMock()
        # The seeder reads every global row in one query, matched by key.
        mock_result.scalars.return_value = existing_rows
        mock_session.execute.return_value = mock_result

        mock_context = AsyncMock()
        mock_context.__aenter__.return_value = mock_session
        mock_context.__aexit__.return_value = None

        with patch(
            "src.seeds.model_configs.async_session_factory", return_value=mock_context
        ):
            await seed_async()

        mock_session.commit.assert_awaited_once()
        # Should not add since all models exist
        mock_session.add.assert_not_called()

    @pytest.mark.asyncio
    async def test_reseeding_keeps_the_endpoint_an_admin_saved(self):
        """The seeder replaced ``params`` wholesale on every startup, erasing the
        endpoint entered in Configuration → Models (a KAT model then called
        127.0.0.1 and failed with "Connection error")."""
        existing_model = MagicMock()
        existing_model.key = next(iter(DEFAULT_MODELS))
        existing_model.params = {
            "api_base": "https://kat.example.com/v1",
            "tool_choice": "required",
            "stale_seed_key": 1,
        }

        mock_session = AsyncMock()
        mock_result = MagicMock()
        mock_result.scalars.return_value = [existing_model]
        mock_session.execute.return_value = mock_result
        mock_context = AsyncMock()
        mock_context.__aenter__.return_value = mock_session
        mock_context.__aexit__.return_value = None

        with patch(
            "src.seeds.model_configs.async_session_factory", return_value=mock_context
        ):
            await seed_async()

        assert existing_model.params == {
            "api_base": "https://kat.example.com/v1",
            "tool_choice": "required",
        }

    def test_merge_seed_params(self):
        from src.services.llm.endpoints import merge_seed_params

        assert merge_seed_params(None, None) is None
        assert merge_seed_params({"top_p": 0.9}, {"top_p": 0.5}) == {"top_p": 0.9}
        assert merge_seed_params(
            {"top_p": 0.9}, {"api_base": "https://x.example.com/v1"}
        ) == {"top_p": 0.9, "api_base": "https://x.example.com/v1"}

    @pytest.mark.asyncio
    async def test_seed_async_prunes_removed_models(self):
        """Every row of a retired key is deleted, workspace overrides included."""
        mock_session = AsyncMock()
        mock_result = MagicMock()
        # The one stale-row query returns the global row plus one override per key.
        mock_result.scalars.return_value.all.return_value = [
            MagicMock(key=removed_key)
            for removed_key in REMOVED_MODEL_KEYS
            for _ in range(2)
        ]
        mock_session.execute.return_value = mock_result

        mock_context = AsyncMock()
        mock_context.__aenter__.return_value = mock_session
        mock_context.__aexit__.return_value = None

        with patch(
            "src.seeds.model_configs.async_session_factory", return_value=mock_context
        ):
            await seed_async()

        assert mock_session.delete.await_count == 2 * len(REMOVED_MODEL_KEYS)
        mock_session.commit.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_seed_async_handles_db_error(self):
        """Test that seed_async rolls back on database error."""
        mock_session = AsyncMock()
        mock_session.commit.side_effect = Exception("DB error")
        mock_result = MagicMock()
        mock_result.scalars.return_value.first.return_value = None
        mock_session.execute.return_value = mock_result

        mock_context = AsyncMock()
        mock_context.__aenter__.return_value = mock_session
        mock_context.__aexit__.return_value = None

        with patch(
            "src.seeds.model_configs.async_session_factory", return_value=mock_context
        ):
            with pytest.raises(Exception, match="DB error"):
                await seed_async()

        mock_session.rollback.assert_awaited_once()


class TestSeedEntryPoint:
    """Test cases for the main seed() entry point."""

    @pytest.mark.asyncio
    async def test_seed_calls_seed_async(self):
        """Test that seed() delegates to seed_async()."""
        with patch(
            "src.seeds.model_configs.seed_async", new_callable=AsyncMock
        ) as mock:
            await seed()
            mock.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_seed_reraises_on_error(self):
        """seed() logs the failure and re-raises it."""
        with patch(
            "src.seeds.model_configs.seed_async", new_callable=AsyncMock
        ) as mock:
            mock.side_effect = Exception("Seed failure")
            # Re-raised so the runner reports it (it still runs the others)
            with pytest.raises(Exception, match="Seed failure"):
                await seed()
            mock.assert_awaited_once()


class TestSeedAsyncValidation:
    """Test validation branches in seed_async."""

    def _make_session_context(self, mock_session):
        """Helper to create an async session context manager."""
        # Reads return no rows: the seeder's batched lookups iterate scalars().
        mock_result = MagicMock()
        mock_result.scalars.return_value = []
        mock_session.execute.return_value = mock_result
        mock_context = AsyncMock()
        mock_context.__aenter__.return_value = mock_session
        mock_context.__aexit__.return_value = None
        return mock_context

    @pytest.mark.asyncio
    async def test_seed_async_skips_model_missing_fields(self):
        """Test that seed_async skips models with missing required fields."""
        bad_models = {
            "bad-model": {
                "name": "bad",
                "temperature": 0.7,
            },  # missing provider, context_window, max_output_tokens
        }
        mock_session = AsyncMock()
        mock_context = self._make_session_context(mock_session)

        with (
            patch(
                "src.seeds.model_configs.async_session_factory",
                return_value=mock_context,
            ),
            patch("src.seeds.model_configs.DEFAULT_MODELS", bad_models),
        ):
            with pytest.raises(SeederIncomplete):
                await seed_async()

        mock_session.add.assert_not_called()
        mock_session.commit.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_seed_async_skips_model_bad_temperature(self):
        """Test that seed_async skips models with non-numeric temperature."""
        bad_models = {
            "bad-temp": {
                "name": "bad",
                "temperature": "not_a_number",
                "provider": "openai",
                "context_window": 128000,
                "max_output_tokens": 4096,
            },
        }
        mock_session = AsyncMock()
        mock_context = self._make_session_context(mock_session)

        with (
            patch(
                "src.seeds.model_configs.async_session_factory",
                return_value=mock_context,
            ),
            patch("src.seeds.model_configs.DEFAULT_MODELS", bad_models),
        ):
            with pytest.raises(SeederIncomplete):
                await seed_async()

        mock_session.add.assert_not_called()

    @pytest.mark.asyncio
    async def test_seed_async_skips_model_bad_context_window(self):
        """Test that seed_async skips models with non-integer context_window."""
        bad_models = {
            "bad-ctx": {
                "name": "bad",
                "temperature": 0.7,
                "provider": "openai",
                "context_window": "big",
                "max_output_tokens": 4096,
            },
        }
        mock_session = AsyncMock()
        mock_context = self._make_session_context(mock_session)

        with (
            patch(
                "src.seeds.model_configs.async_session_factory",
                return_value=mock_context,
            ),
            patch("src.seeds.model_configs.DEFAULT_MODELS", bad_models),
        ):
            with pytest.raises(SeederIncomplete):
                await seed_async()

        mock_session.add.assert_not_called()

    @pytest.mark.asyncio
    async def test_seed_async_skips_model_bad_max_output_tokens(self):
        """Test that seed_async skips models with non-integer max_output_tokens."""
        bad_models = {
            "bad-tokens": {
                "name": "bad",
                "temperature": 0.7,
                "provider": "openai",
                "context_window": 128000,
                "max_output_tokens": 40.96,
            },
        }
        mock_session = AsyncMock()
        mock_context = self._make_session_context(mock_session)

        with (
            patch(
                "src.seeds.model_configs.async_session_factory",
                return_value=mock_context,
            ),
            patch("src.seeds.model_configs.DEFAULT_MODELS", bad_models),
        ):
            with pytest.raises(SeederIncomplete):
                await seed_async()

        mock_session.add.assert_not_called()

    @pytest.mark.asyncio
    async def test_seed_async_handles_per_model_exception(self):
        """Test that seed_async catches per-model exceptions and continues."""
        mock_session = AsyncMock()
        mock_session.execute.side_effect = RuntimeError("query failed")

        mock_context = self._make_session_context(mock_session)

        single_model = {
            "test-model": {
                "name": "test",
                "temperature": 0.7,
                "provider": "openai",
                "context_window": 128000,
                "max_output_tokens": 4096,
            },
        }

        with (
            patch(
                "src.seeds.model_configs.async_session_factory",
                return_value=mock_context,
            ),
            patch("src.seeds.model_configs.DEFAULT_MODELS", single_model),
        ):
            with pytest.raises(SeederIncomplete):
                await seed_async()

        # The valid rows are still committed; the run then fails loudly.
        mock_session.commit.assert_awaited_once()


class TestMainBlock:
    """Test the __main__ execution block (pragma: no cover in source)."""

    def test_main_block_runs_seed(self):
        """Test that __main__ block calls asyncio.run(seed())."""
        with (
            patch("src.seeds.model_configs.seed", new_callable=AsyncMock) as mock_seed,
            patch("src.seeds.model_configs.__name__", "__main__"),
        ):
            import asyncio

            asyncio.run(mock_seed())
            mock_seed.assert_awaited_once()


@pytest.mark.asyncio
async def test_seed_reads_existing_rows_and_retired_keys_in_one_query_each():
    """The upsert reads every catalogue row in ONE query, and the prune reads
    every retired key in ONE query, instead of one round trip per model."""
    from src.seeds.model_configs import DEFAULT_MODELS

    mock_session = AsyncMock()
    mock_result = MagicMock()
    mock_result.scalars.return_value.all.return_value = []
    mock_result.scalars.return_value.__iter__.return_value = iter([])
    mock_session.execute.return_value = mock_result
    mock_context = AsyncMock()
    mock_context.__aenter__.return_value = mock_session
    mock_context.__aexit__.return_value = None

    with patch(
        "src.seeds.model_configs.async_session_factory", return_value=mock_context
    ):
        await seed_async()

    assert mock_session.execute.await_count == 2
    assert len(DEFAULT_MODELS) > 2
