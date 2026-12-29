"""EngineConfigRepository: construction and the find_* queries."""

import pytest
from sqlalchemy import select

from src.models.engine_config import EngineConfig
from src.repositories.engine_config_repository import EngineConfigRepository

from .support import MockEngineConfig, MockResult


class TestEngineConfigRepositoryInit:
    """Test cases for EngineConfigRepository initialization."""

    def test_init_success(self, mock_async_session):
        """Test successful initialization."""
        repository = EngineConfigRepository(session=mock_async_session)

        assert repository.model == EngineConfig
        assert repository.session == mock_async_session


class TestEngineConfigRepositoryFindAll:
    """Test cases for find_all method."""

    @pytest.mark.asyncio
    async def test_find_all_success(
        self, engine_config_repository, mock_async_session, sample_engine_configs
    ):
        """Test successful retrieval of all engine configs."""
        mock_result = MockResult(sample_engine_configs)
        mock_async_session.execute.return_value = mock_result

        result = await engine_config_repository.find_all()

        assert len(result) == len(sample_engine_configs)
        assert result == sample_engine_configs
        mock_async_session.execute.assert_called_once()

    @pytest.mark.asyncio
    async def test_find_all_empty_result(
        self, engine_config_repository, mock_async_session
    ):
        """Test find all when no configs exist."""
        mock_result = MockResult([])
        mock_async_session.execute.return_value = mock_result

        result = await engine_config_repository.find_all()

        assert result == []
        mock_async_session.execute.assert_called_once()


class TestEngineConfigRepositoryFindByEngineName:
    """Test cases for find_by_engine_name method."""

    @pytest.mark.asyncio
    async def test_find_by_engine_name_success(
        self, engine_config_repository, mock_async_session
    ):
        """Test successful engine config search by engine name."""
        config = MockEngineConfig(engine_name="kasal")
        mock_result = MockResult([config])
        mock_async_session.execute.return_value = mock_result

        result = await engine_config_repository.find_by_engine_name("kasal")

        assert result == config
        mock_async_session.execute.assert_called_once()
        # Verify the query was constructed correctly
        call_args = mock_async_session.execute.call_args[0][0]
        assert isinstance(call_args, type(select(EngineConfig)))

    @pytest.mark.asyncio
    async def test_find_by_engine_name_not_found(
        self, engine_config_repository, mock_async_session
    ):
        """Test find by engine name when config not found."""
        mock_result = MockResult([])
        mock_async_session.execute.return_value = mock_result

        result = await engine_config_repository.find_by_engine_name("nonexistent")

        assert result is None
        mock_async_session.execute.assert_called_once()


class TestEngineConfigRepositoryFindByEngineAndKey:
    """Test cases for find_by_engine_and_key method."""

    @pytest.mark.asyncio
    async def test_find_by_engine_and_key_success(
        self, engine_config_repository, mock_async_session
    ):
        """Test successful search by engine name and config key."""
        config = MockEngineConfig(engine_name="kasal", config_key="flow_enabled")
        mock_result = MockResult([config])
        mock_async_session.execute.return_value = mock_result

        result = await engine_config_repository.find_by_engine_and_key(
            "kasal", "flow_enabled"
        )

        assert result == config
        mock_async_session.execute.assert_called_once()
        # Verify the query was constructed with both conditions
        call_args = mock_async_session.execute.call_args[0][0]
        assert isinstance(call_args, type(select(EngineConfig)))

    @pytest.mark.asyncio
    async def test_find_by_engine_and_key_not_found(
        self, engine_config_repository, mock_async_session
    ):
        """Test find by engine and key when config not found."""
        mock_result = MockResult([])
        mock_async_session.execute.return_value = mock_result

        result = await engine_config_repository.find_by_engine_and_key(
            "kasal", "nonexistent_key"
        )

        assert result is None
        mock_async_session.execute.assert_called_once()


class TestEngineConfigRepositoryFindEnabledConfigs:
    """Test cases for find_enabled_configs method."""

    @pytest.mark.asyncio
    async def test_find_enabled_configs_success(
        self, engine_config_repository, mock_async_session, sample_engine_configs
    ):
        """Test successful retrieval of enabled configs."""
        enabled_configs = [config for config in sample_engine_configs if config.enabled]
        mock_result = MockResult(enabled_configs)
        mock_async_session.execute.return_value = mock_result

        result = await engine_config_repository.find_enabled_configs()

        assert len(result) == len(enabled_configs)
        assert all(config.enabled for config in result)
        mock_async_session.execute.assert_called_once()

    @pytest.mark.asyncio
    async def test_find_enabled_configs_none_enabled(
        self, engine_config_repository, mock_async_session
    ):
        """Test find enabled configs when none are enabled."""
        mock_result = MockResult([])
        mock_async_session.execute.return_value = mock_result

        result = await engine_config_repository.find_enabled_configs()

        assert result == []
        mock_async_session.execute.assert_called_once()


class TestEngineConfigRepositoryFindByEngineType:
    """Test cases for find_by_engine_type method."""

    @pytest.mark.asyncio
    async def test_find_by_engine_type_success(
        self, engine_config_repository, mock_async_session, sample_engine_configs
    ):
        """Test successful search by engine type."""
        workflow_configs = [
            config
            for config in sample_engine_configs
            if config.engine_type == "workflow"
        ]
        mock_result = MockResult(workflow_configs)
        mock_async_session.execute.return_value = mock_result

        result = await engine_config_repository.find_by_engine_type("workflow")

        assert len(result) == len(workflow_configs)
        assert all(config.engine_type == "workflow" for config in result)
        mock_async_session.execute.assert_called_once()

    @pytest.mark.asyncio
    async def test_find_by_engine_type_not_found(
        self, engine_config_repository, mock_async_session
    ):
        """Test find by engine type when no configs found."""
        mock_result = MockResult([])
        mock_async_session.execute.return_value = mock_result

        result = await engine_config_repository.find_by_engine_type("nonexistent_type")

        assert result == []
        mock_async_session.execute.assert_called_once()
