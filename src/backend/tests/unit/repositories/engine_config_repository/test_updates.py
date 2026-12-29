"""EngineConfigRepository: toggling configs, updating values and the CrewAI flow settings."""

from unittest.mock import patch

import pytest

from .support import MockEngineConfig


class TestEngineConfigRepositoryToggleEnabled:
    """Test cases for toggle_enabled method."""

    @pytest.mark.asyncio
    async def test_toggle_enabled_success(
        self, engine_config_repository, mock_async_session
    ):
        """Test successful toggling of engine enabled status."""
        config = MockEngineConfig(engine_name="kasal", enabled=False)

        with patch.object(
            engine_config_repository, "find_by_engine_name", return_value=config
        ):
            result = await engine_config_repository.toggle_enabled("kasal", True)

            assert result is True
            assert config.enabled is True
            mock_async_session.flush.assert_called_once()

    @pytest.mark.asyncio
    async def test_toggle_enabled_engine_not_found(
        self, engine_config_repository, mock_async_session
    ):
        """Test toggle enabled when engine not found."""
        with patch.object(
            engine_config_repository, "find_by_engine_name", return_value=None
        ):
            result = await engine_config_repository.toggle_enabled("nonexistent", True)

            assert result is False
            mock_async_session.commit.assert_not_called()

    @pytest.mark.asyncio
    async def test_toggle_enabled_disable(
        self, engine_config_repository, mock_async_session
    ):
        """Test disabling an engine."""
        config = MockEngineConfig(engine_name="kasal", enabled=True)

        with patch.object(
            engine_config_repository, "find_by_engine_name", return_value=config
        ):
            result = await engine_config_repository.toggle_enabled("kasal", False)

            assert result is True
            assert config.enabled is False
            mock_async_session.flush.assert_called_once()

    @pytest.mark.asyncio
    async def test_toggle_enabled_database_error(
        self, engine_config_repository, mock_async_session
    ):
        """Test toggle enabled with database error."""
        config = MockEngineConfig(engine_name="kasal")

        with patch.object(
            engine_config_repository, "find_by_engine_name", return_value=config
        ):
            mock_async_session.flush.side_effect = Exception("Flush failed")

            with pytest.raises(Exception, match="Flush failed"):
                await engine_config_repository.toggle_enabled("kasal", True)

            mock_async_session.rollback.assert_called_once()


class TestEngineConfigRepositoryUpdateConfigValue:
    """Test cases for update_config_value method."""

    @pytest.mark.asyncio
    async def test_update_config_value_success(
        self, engine_config_repository, mock_async_session
    ):
        """Test successful config value update."""
        config = MockEngineConfig(
            engine_name="kasal", config_key="flow_enabled", config_value="false"
        )

        with patch.object(
            engine_config_repository, "find_by_engine_and_key", return_value=config
        ):
            result = await engine_config_repository.update_config_value(
                "kasal", "flow_enabled", "true"
            )

            assert result is True
            assert config.config_value == "true"
            mock_async_session.flush.assert_called_once()

    @pytest.mark.asyncio
    async def test_update_config_value_not_found(
        self, engine_config_repository, mock_async_session
    ):
        """Test config value update when config not found."""
        with patch.object(
            engine_config_repository, "find_by_engine_and_key", return_value=None
        ):
            result = await engine_config_repository.update_config_value(
                "kasal", "nonexistent", "value"
            )

            assert result is False
            mock_async_session.commit.assert_not_called()

    @pytest.mark.asyncio
    async def test_update_config_value_database_error(
        self, engine_config_repository, mock_async_session
    ):
        """Test config value update with database error."""
        config = MockEngineConfig(engine_name="kasal", config_key="flow_enabled")

        with patch.object(
            engine_config_repository, "find_by_engine_and_key", return_value=config
        ):
            mock_async_session.flush.side_effect = Exception("Update failed")

            with pytest.raises(Exception, match="Update failed"):
                await engine_config_repository.update_config_value(
                    "kasal", "flow_enabled", "true"
                )

            mock_async_session.rollback.assert_called_once()


class TestEngineConfigRepositoryCrewAIFlowMethods:
    """Test cases for CrewAI flow specific methods."""

    @pytest.mark.asyncio
    async def test_get_kasal_flow_enabled_true(
        self, engine_config_repository, mock_async_session
    ):
        """Test get CrewAI flow enabled when config exists and is true."""
        config = MockEngineConfig(
            engine_name="kasal", config_key="flow_enabled", config_value="true"
        )

        with patch.object(
            engine_config_repository, "find_by_engine_and_key", return_value=config
        ):
            result = await engine_config_repository.get_kasal_flow_enabled()

            assert result is True

    @pytest.mark.asyncio
    async def test_get_kasal_flow_enabled_false(
        self, engine_config_repository, mock_async_session
    ):
        """Test get CrewAI flow enabled when config exists and is false."""
        config = MockEngineConfig(
            engine_name="kasal", config_key="flow_enabled", config_value="false"
        )

        with patch.object(
            engine_config_repository, "find_by_engine_and_key", return_value=config
        ):
            result = await engine_config_repository.get_kasal_flow_enabled()

            assert result is False

    @pytest.mark.asyncio
    async def test_get_kasal_flow_enabled_case_insensitive(
        self, engine_config_repository, mock_async_session
    ):
        """Test get CrewAI flow enabled with different case values."""
        # Test uppercase TRUE
        config_upper = MockEngineConfig(config_value="TRUE")
        with patch.object(
            engine_config_repository,
            "find_by_engine_and_key",
            return_value=config_upper,
        ):
            result = await engine_config_repository.get_kasal_flow_enabled()
            assert result is True

        # Test mixed case False
        config_mixed = MockEngineConfig(config_value="False")
        with patch.object(
            engine_config_repository,
            "find_by_engine_and_key",
            return_value=config_mixed,
        ):
            result = await engine_config_repository.get_kasal_flow_enabled()
            assert result is False

    @pytest.mark.asyncio
    async def test_get_kasal_flow_enabled_not_found_defaults_true(
        self, engine_config_repository, mock_async_session
    ):
        """Test get CrewAI flow enabled when config not found (defaults to True)."""
        with patch.object(
            engine_config_repository, "find_by_engine_and_key", return_value=None
        ):
            result = await engine_config_repository.get_kasal_flow_enabled()

            assert result is True

    @pytest.mark.asyncio
    async def test_set_kasal_flow_enabled_update_existing(
        self, engine_config_repository, mock_async_session
    ):
        """Test set CrewAI flow enabled by updating existing config."""
        with patch.object(
            engine_config_repository, "update_config_value", return_value=True
        ) as mock_update:
            result = await engine_config_repository.set_kasal_flow_enabled(False)

            assert result is True
            mock_update.assert_called_once_with("kasal", "flow_enabled", "false")

    @pytest.mark.asyncio
    async def test_set_kasal_flow_enabled_create_new(
        self, engine_config_repository, mock_async_session
    ):
        """Test set CrewAI flow enabled by creating new config when none exists."""
        with patch.object(
            engine_config_repository, "update_config_value", return_value=False
        ):
            with patch.object(
                engine_config_repository, "create", return_value=MockEngineConfig()
            ) as mock_create:
                result = await engine_config_repository.set_kasal_flow_enabled(True)

                assert result is True
                mock_create.assert_called_once()

                # Verify the config data passed to create
                create_call_args = mock_create.call_args[0][0]
                assert create_call_args["engine_name"] == "kasal"
                assert create_call_args["config_key"] == "flow_enabled"
                assert create_call_args["config_value"] == "true"
                assert create_call_args["enabled"] is True

    @pytest.mark.asyncio
    async def test_set_kasal_flow_enabled_create_error(
        self, engine_config_repository, mock_async_session
    ):
        """Test set CrewAI flow enabled with error during creation."""
        with patch.object(
            engine_config_repository, "update_config_value", return_value=False
        ):
            with patch.object(
                engine_config_repository,
                "create",
                side_effect=Exception("Create failed"),
            ):
                with pytest.raises(Exception, match="Create failed"):
                    await engine_config_repository.set_kasal_flow_enabled(True)

                mock_async_session.rollback.assert_called_once()
