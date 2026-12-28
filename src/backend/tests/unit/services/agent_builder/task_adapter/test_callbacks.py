"""create_task callbacks: from a string, as a callable, and the automatic Databricks volume callback."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.agent_builder.task_adapter import (
    create_callback_from_string,
    create_task,
)

from .support import base_task_config, make_agent, task_deps


class TestCreateCallbackFromString:
    def test_databricks_volume_callback(self):
        with patch(
            "src.services.databricks.volumes.volume_callback.DatabricksVolumeCallback"
        ) as mock_cb_cls:
            mock_cb_instance = AsyncMock()
            mock_cb_instance.execute = AsyncMock(return_value=None)
            mock_cb_cls.return_value = mock_cb_instance

            callback = create_callback_from_string(
                "DatabricksVolumeCallback",
                task_key="task1",
                callback_config={
                    "volume_path": "/Volumes/test",
                    "file_format": "json",
                    "create_date_dirs": True,
                    "workspace_url": "https://example.com",
                    "token": "tok",
                },
                execution_name="exec1",
            )
        assert callable(callback)

    def test_databricks_volume_callback_default_config(self):
        with patch(
            "src.services.databricks.volumes.volume_callback.DatabricksVolumeCallback"
        ) as mock_cb_cls:
            mock_cb_cls.return_value = AsyncMock()
            callback = create_callback_from_string(
                "DatabricksVolumeCallback",
                task_key="task1",
                callback_config=None,
            )
        assert callable(callback)

    def test_databricks_volume_callback_import_error(self):
        with patch(
            "src.services.databricks.volumes.volume_callback.DatabricksVolumeCallback",
            side_effect=ImportError("no module"),
        ):
            callback = create_callback_from_string(
                "DatabricksVolumeCallback",
                task_key="task1",
            )
        assert callback is None

    def test_unknown_callback_returns_none(self):
        result = create_callback_from_string("UnknownCallback", task_key="task1")
        assert result is None

    def test_callback_wrapper_executes_async(self):
        """Test that the wrapper runs the async callback."""
        mock_cb_instance = MagicMock()
        mock_cb_instance.execute = AsyncMock(return_value=None)

        with patch(
            "src.services.databricks.volumes.volume_callback.DatabricksVolumeCallback",
            return_value=mock_cb_instance,
        ):
            callback = create_callback_from_string(
                "DatabricksVolumeCallback",
                task_key="task_cb_test",
                callback_config={"volume_path": "/tmp/test"},
            )

        assert callback is not None
        mock_output = MagicMock()
        result = callback(mock_output)
        # Should return the original output
        assert result is mock_output


class TestCreateTaskCallbacks:
    """create_task: a task callback given as a string or a callable, without a guardrail."""

    @pytest.mark.asyncio
    async def test_callback_without_guardrail_string_callback(self):
        agent = make_agent()
        task_config = base_task_config(
            callback="DatabricksVolumeCallback",
            callback_config={"volume_path": "/Volumes/data"},
        )

        with (
            task_deps(agent),
            patch(
                "src.services.databricks.volumes.volume_callback.DatabricksVolumeCallback"
            ) as mock_dvcb,
        ):

            mock_dvcb.return_value = AsyncMock()

            task = await create_task(
                task_key="callback-only-task",
                task_config=task_config,
                agent=agent,
            )
        assert task is not None

    @pytest.mark.asyncio
    async def test_callable_callback_set_directly(self):
        agent = make_agent()
        my_callback = MagicMock()
        task_config = base_task_config(callback=my_callback)

        with (task_deps(agent) as deps,):

            await create_task(
                task_key="callable-cb-task",
                task_config=task_config,
                agent=agent,
            )

        call_kwargs = deps.task_cls.call_args[1]
        assert call_kwargs.get("callback") is my_callback


class TestCreateTaskDatabricksVolumeAutoCallback:
    """Test auto-adding DatabricksVolumeCallback when backend is Databricks."""

    @pytest.mark.asyncio
    async def test_auto_adds_databricks_callback_when_active_backend_is_databricks(
        self,
    ):
        agent = make_agent()
        task_config = base_task_config()

        with (
            task_deps(agent) as deps,
            patch(
                "src.services.databricks.volumes.volume_callback.DatabricksVolumeCallback"
            ) as mock_dvcb,
        ):

            # Databricks config with volume enabled
            mock_db_config = MagicMock()
            mock_db_config.volume_enabled = True
            mock_db_config.volume_path = "/Volumes/test/outputs"
            mock_db_config.volume_file_format = "json"
            mock_db_config.volume_create_date_dirs = True
            deps.databricks_service.return_value.get_databricks_config = AsyncMock(
                return_value=mock_db_config
            )

            # Active config is Databricks
            mock_active_config = MagicMock()
            mock_active_config.enable_short_term = True
            mock_active_config.enable_long_term = True
            mock_active_config.enable_entity = True
            mock_active_config.backend_type = MagicMock()
            mock_active_config.backend_type.value = "databricks"
            deps.memory_service.return_value.get_active_config = AsyncMock(
                return_value=mock_active_config
            )
            mock_dvcb.return_value = AsyncMock()

            task = await create_task(
                task_key="auto-cb-task",
                task_config=task_config,
                agent=agent,
                config={"group_id": "grp-1"},
            )
        assert task is not None

    @pytest.mark.asyncio
    async def test_skips_auto_callback_when_backend_not_databricks(self):
        agent = make_agent()
        task_config = base_task_config()

        with (task_deps(agent) as deps,):

            mock_db_config = MagicMock()
            mock_db_config.volume_enabled = True
            mock_db_config.volume_path = "/Volumes/test"
            deps.databricks_service.return_value.get_databricks_config = AsyncMock(
                return_value=mock_db_config
            )

            mock_active_config = MagicMock()
            mock_active_config.enable_short_term = True
            mock_active_config.backend_type = MagicMock()
            mock_active_config.backend_type.value = "chromadb"  # Not Databricks
            deps.memory_service.return_value.get_active_config = AsyncMock(
                return_value=mock_active_config
            )

            await create_task(
                task_key="no-auto-cb",
                task_config=task_config,
                agent=agent,
                config={"group_id": "grp-1"},
            )

        call_kwargs = deps.task_cls.call_args[1]
        assert "callback" not in call_kwargs
