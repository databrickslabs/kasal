"""EngineConfigRepository: multi-step workflows, database errors and edge cases."""

from unittest.mock import patch

import pytest

from .support import MockEngineConfig, MockResult


class TestEngineConfigRepositoryIntegration:
    """Integration test cases testing method interactions."""

    @pytest.mark.asyncio
    async def test_create_then_find_by_engine_and_key(
        self, engine_config_repository, mock_async_session
    ):
        """Test creating config then finding it by engine and key."""
        config_data = {
            "engine_name": "integration_engine",
            "engine_type": "test",
            "config_key": "test_key",
            "config_value": "test_value",
            "enabled": True,
        }

        with patch(
            "src.repositories.engine_config_repository.EngineConfig"
        ) as mock_config_class:
            created_config = MockEngineConfig(**config_data)
            mock_config_class.return_value = created_config

            # Mock find_by_engine_and_key for retrieval
            mock_result = MockResult([created_config])
            mock_async_session.execute.return_value = mock_result

            # Create config using inherited create method
            with patch.object(
                engine_config_repository, "create", return_value=created_config
            ) as mock_create:
                create_result = await engine_config_repository.create(config_data)

                # Find config by engine and key
                find_result = await engine_config_repository.find_by_engine_and_key(
                    "integration_engine", "test_key"
                )

                assert create_result == created_config
                assert find_result == created_config
                mock_create.assert_called_once_with(config_data)
                mock_async_session.execute.assert_called_once()

    @pytest.mark.asyncio
    async def test_toggle_enabled_then_find_enabled_configs(
        self, engine_config_repository, mock_async_session
    ):
        """Test toggling config enabled then finding enabled configs."""
        config = MockEngineConfig(engine_name="test_engine", enabled=False)

        # Toggle enabled
        with patch.object(
            engine_config_repository, "find_by_engine_name", return_value=config
        ):
            toggle_result = await engine_config_repository.toggle_enabled(
                "test_engine", True
            )

            assert toggle_result is True
            assert config.enabled is True

            # Find enabled configs
            mock_result = MockResult([config])
            mock_async_session.execute.return_value = mock_result

            enabled_configs = await engine_config_repository.find_enabled_configs()

            assert len(enabled_configs) == 1
            assert enabled_configs[0].enabled is True

    @pytest.mark.asyncio
    async def test_crewai_flow_configuration_workflow(
        self, engine_config_repository, mock_async_session
    ):
        """Test the complete workflow of CrewAI flow configuration."""
        # Initially not configured (should default to True - flow enabled by default)
        with patch.object(
            engine_config_repository, "find_by_engine_and_key", return_value=None
        ):
            initial_status = await engine_config_repository.get_kasal_flow_enabled()
            assert initial_status is True

        # Set to False (creates new config)
        with patch.object(
            engine_config_repository, "update_config_value", return_value=False
        ):
            with patch.object(
                engine_config_repository, "create", return_value=MockEngineConfig()
            ) as mock_create:
                result = await engine_config_repository.set_kasal_flow_enabled(False)
                assert result is True
                mock_create.assert_called_once()

        # Get status (should be False now)
        false_config = MockEngineConfig(config_value="false")
        with patch.object(
            engine_config_repository,
            "find_by_engine_and_key",
            return_value=false_config,
        ):
            current_status = await engine_config_repository.get_kasal_flow_enabled()
            assert current_status is False

        # Set back to True (updates existing config)
        with patch.object(
            engine_config_repository, "update_config_value", return_value=True
        ) as mock_update:
            result = await engine_config_repository.set_kasal_flow_enabled(True)
            assert result is True
            mock_update.assert_called_once_with("kasal", "flow_enabled", "true")


class TestEngineConfigRepositoryErrorHandling:
    """Test cases for error handling scenarios."""

    @pytest.mark.asyncio
    async def test_find_by_engine_name_database_error(
        self, engine_config_repository, mock_async_session
    ):
        """Test find by engine name with database error."""
        mock_async_session.execute.side_effect = Exception("Connection lost")

        with pytest.raises(Exception, match="Connection lost"):
            await engine_config_repository.find_by_engine_name("kasal")

    @pytest.mark.asyncio
    async def test_find_enabled_configs_database_error(
        self, engine_config_repository, mock_async_session
    ):
        """Test find enabled configs with database error."""
        mock_async_session.execute.side_effect = Exception("Query timeout")

        with pytest.raises(Exception, match="Query timeout"):
            await engine_config_repository.find_enabled_configs()

    @pytest.mark.asyncio
    async def test_toggle_enabled_find_error(
        self, engine_config_repository, mock_async_session
    ):
        """Test toggle enabled when find_by_engine_name fails."""
        with patch.object(
            engine_config_repository,
            "find_by_engine_name",
            side_effect=Exception("Find failed"),
        ):
            with pytest.raises(Exception, match="Find failed"):
                await engine_config_repository.toggle_enabled("kasal", True)

            mock_async_session.rollback.assert_called_once()

    @pytest.mark.asyncio
    async def test_update_config_value_find_error(
        self, engine_config_repository, mock_async_session
    ):
        """Test update config value when find_by_engine_and_key fails."""
        with patch.object(
            engine_config_repository,
            "find_by_engine_and_key",
            side_effect=Exception("Find failed"),
        ):
            with pytest.raises(Exception, match="Find failed"):
                await engine_config_repository.update_config_value(
                    "kasal", "flow_enabled", "true"
                )

            mock_async_session.rollback.assert_called_once()


class TestEngineConfigRepositoryEdgeCases:
    """Test cases for edge cases and boundary conditions."""

    @pytest.mark.asyncio
    async def test_config_value_variations(
        self, engine_config_repository, mock_async_session
    ):
        """Test various config value formats for boolean conversion."""
        test_cases = [
            ("true", True),
            ("TRUE", True),
            ("True", True),
            ("false", False),
            ("FALSE", False),
            ("False", False),
            ("yes", False),  # Should be False for non-"true" values
            ("1", False),
            ("", False),
        ]

        for config_value, expected in test_cases:
            config = MockEngineConfig(config_value=config_value)
            with patch.object(
                engine_config_repository, "find_by_engine_and_key", return_value=config
            ):
                result = await engine_config_repository.get_kasal_flow_enabled()
                assert result is expected, f"Failed for config_value='{config_value}'"

    @pytest.mark.asyncio
    async def test_set_kasal_flow_enabled_boolean_to_string_conversion(
        self, engine_config_repository, mock_async_session
    ):
        """Test that boolean values are correctly converted to strings."""
        with patch.object(
            engine_config_repository, "update_config_value"
        ) as mock_update:
            mock_update.return_value = True

            # Test True -> "true"
            await engine_config_repository.set_kasal_flow_enabled(True)
            mock_update.assert_called_with("kasal", "flow_enabled", "true")

            # Test False -> "false"
            await engine_config_repository.set_kasal_flow_enabled(False)
            mock_update.assert_called_with("kasal", "flow_enabled", "false")

    @pytest.mark.asyncio
    async def test_find_by_engine_type_multiple_engines(
        self, engine_config_repository, mock_async_session
    ):
        """Test finding configs by engine type with multiple matching engines."""
        workflow_configs = [
            MockEngineConfig(engine_name="kasal", engine_type="workflow"),
            MockEngineConfig(engine_name="langchain", engine_type="workflow"),
            MockEngineConfig(engine_name="custom_engine", engine_type="workflow"),
        ]

        mock_result = MockResult(workflow_configs)
        mock_async_session.execute.return_value = mock_result

        result = await engine_config_repository.find_by_engine_type("workflow")

        assert len(result) == 3
        assert all(config.engine_type == "workflow" for config in result)

        # Verify different engine names
        engine_names = {config.engine_name for config in result}
        assert engine_names == {"kasal", "langchain", "custom_engine"}

    @pytest.mark.asyncio
    async def test_multiple_configs_same_engine_different_keys(
        self, engine_config_repository, mock_async_session
    ):
        """Test handling multiple configs for the same engine with different keys."""
        crewai_configs = [
            MockEngineConfig(engine_name="kasal", config_key="flow_enabled"),
            MockEngineConfig(engine_name="kasal", config_key="max_iterations"),
            MockEngineConfig(engine_name="kasal", config_key="temperature"),
        ]

        # Test that find_by_engine_name returns first match
        mock_result = MockResult([crewai_configs[0]])  # Returns first match
        mock_async_session.execute.return_value = mock_result

        result = await engine_config_repository.find_by_engine_name("kasal")

        assert result == crewai_configs[0]
        assert result.config_key == "flow_enabled"

    @pytest.mark.asyncio
    async def test_empty_string_engine_name(
        self, engine_config_repository, mock_async_session
    ):
        """Test handling of empty string engine name."""
        mock_result = MockResult([])
        mock_async_session.execute.return_value = mock_result

        result = await engine_config_repository.find_by_engine_name("")

        assert result is None
        mock_async_session.execute.assert_called_once()

    @pytest.mark.asyncio
    async def test_none_config_value_handling(
        self, engine_config_repository, mock_async_session
    ):
        """Test handling of None config values."""
        config = MockEngineConfig(config_value=None)

        with patch.object(
            engine_config_repository, "find_by_engine_and_key", return_value=config
        ):
            # This should raise an AttributeError when trying to call .lower() on None
            with pytest.raises(AttributeError):
                await engine_config_repository.get_kasal_flow_enabled()
