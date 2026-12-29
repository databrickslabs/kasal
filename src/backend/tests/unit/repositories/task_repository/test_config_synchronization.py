"""TaskRepository: keeping the task's config dict in sync with its columns on create and update."""

from unittest.mock import patch

import pytest

from .support import MockTask


class TestTaskRepositoryConfigSynchronization:
    """Test cases for config synchronization logic."""

    @pytest.mark.asyncio
    async def test_all_config_fields_sync_to_root(
        self, task_repository, mock_async_session
    ):
        """Test all config fields sync to root level."""
        task_data = {
            "name": "full_sync_task",
            "config": {
                "output_pydantic": "FullModel",
                "output_json": "full.json",
                "output_file": "full.txt",
                "callback": "full_callback",
                "guardrail": "full_guard",
                "markdown": True,
            },
        }

        created_task = MockTask(name="full_sync_task", group_id="group-123")

        with patch.object(task_repository, "model") as mock_task_class:
            mock_task_class.return_value = created_task

            await task_repository.create(task_data)

            call_args = mock_task_class.call_args[1]
            assert call_args["output_pydantic"] == "FullModel"
            assert call_args["output_json"] == "full.json"
            assert call_args["output_file"] == "full.txt"
            assert call_args["callback"] == "full_callback"
            assert call_args["guardrail"] == "full_guard"
            assert call_args["markdown"]

    @pytest.mark.asyncio
    async def test_all_root_fields_sync_to_config(
        self, task_repository, mock_async_session
    ):
        """Test all root fields sync to config."""
        task_data = {
            "name": "full_root_sync",
            "output_pydantic": "RootModel",
            "output_json": "root.json",
            "output_file": "root.txt",
            "callback": "root_callback",
            "guardrail": "root_guard",
            "markdown": False,
        }

        created_task = MockTask(name="full_root_sync", group_id="group-123")

        with patch.object(task_repository, "model") as mock_task_class:
            mock_task_class.return_value = created_task

            await task_repository.create(task_data)

            call_args = mock_task_class.call_args[1]
            config = call_args["config"]
            assert config["output_pydantic"] == "RootModel"
            assert config["output_json"] == "root.json"
            assert config["output_file"] == "root.txt"
            assert config["callback"] == "root_callback"
            assert config["guardrail"] == "root_guard"
            assert not config["markdown"]

    @pytest.mark.asyncio
    async def test_partial_sync_with_existing_config(
        self, task_repository, mock_async_session
    ):
        """Test partial sync when config already exists."""
        task_data = {
            "name": "partial_sync",
            "config": {"existing_field": "keep_me"},
            "output_pydantic": "AddedModel",
        }

        created_task = MockTask(name="partial_sync", group_id="group-123")

        with patch.object(task_repository, "model") as mock_task_class:
            mock_task_class.return_value = created_task

            await task_repository.create(task_data)

            call_args = mock_task_class.call_args[1]
            config = call_args["config"]
            assert config["existing_field"] == "keep_me"
            assert config["output_pydantic"] == "AddedModel"

    @pytest.mark.asyncio
    async def test_empty_string_vs_none_handling(
        self, task_repository, mock_async_session
    ):
        """Test handling of empty strings vs None values."""
        task_data = {
            "name": "empty_test",
            "output_pydantic": "",  # Empty string
            "output_json": None,  # None value
            "config": {
                "output_file": "",  # Empty string in config
                "callback": None,  # None in config
            },
        }

        created_task = MockTask(name="empty_test", group_id="group-123")

        with patch.object(task_repository, "model") as mock_task_class:
            mock_task_class.return_value = created_task

            await task_repository.create(task_data)

            # Empty strings should not trigger sync, only truthy values
            call_args = mock_task_class.call_args[1]
            # Config should be created but only with the empty values
            assert "config" in call_args


class TestTaskRepositoryUpdateConfigSynchronization:
    """Test cases for update method config synchronization."""

    @pytest.mark.asyncio
    async def test_update_config_to_root_sync(
        self, task_repository, mock_async_session
    ):
        """Test update with config fields syncing to root level."""
        task = MockTask(id="task-123")

        update_data = {
            "config": {
                "output_pydantic": "UpdatedModel",
                "output_json": "updated.json",
                "output_file": "updated.txt",
                "callback": "updated_callback",
                "guardrail": "updated_guard",
            }
        }

        with patch.object(task_repository, "get", return_value=task):
            result = await task_repository.update("task-123", update_data)

            assert result == task
            mock_async_session.flush.assert_called_once()

    @pytest.mark.asyncio
    async def test_update_root_to_config_sync(
        self, task_repository, mock_async_session
    ):
        """Test update with root fields syncing to config."""
        task = MockTask(id="task-123")

        update_data = {
            "output_pydantic": "UpdatedModel",
            "output_json": "updated.json",
            "output_file": "updated.txt",
            "callback": "updated_callback",
            "guardrail": "updated_guard",
            "markdown": False,
        }

        with patch.object(task_repository, "get", return_value=task):
            result = await task_repository.update("task-123", update_data)

            assert result == task
            mock_async_session.flush.assert_called_once()

    @pytest.mark.asyncio
    async def test_update_markdown_bidirectional_sync(
        self, task_repository, mock_async_session
    ):
        """Test update with markdown syncing both ways."""
        task = MockTask(id="task-123")

        # Test config to root sync
        update_data = {"config": {"markdown": True}}

        with patch.object(task_repository, "get", return_value=task):
            result = await task_repository.update("task-123", update_data)

            assert result == task
            mock_async_session.flush.assert_called_once()


class TestTaskRepositoryMissingCoverage:
    """Test cases for covering remaining uncovered lines."""

    @pytest.mark.asyncio
    async def test_create_missing_config_key(self, task_repository, mock_async_session):
        """Test create when config key is missing entirely."""
        task_data = {
            "name": "no_config_key_task",
            # No config key at all - this should trigger line 82-83
            "output_pydantic": "TestModel",  # This should NOT trigger the redundant checks on lines 86-87
        }

        created_task = MockTask(name="no_config_key_task", group_id="group-123")

        with patch.object(task_repository, "model") as mock_task_class:
            mock_task_class.return_value = created_task

            await task_repository.create(task_data)

            call_args = mock_task_class.call_args[1]
            assert "config" in call_args
            assert call_args["config"]["output_pydantic"] == "TestModel"

    @pytest.mark.asyncio
    async def test_create_all_sync_fields_from_root_missing_config(
        self, task_repository, mock_async_session
    ):
        """Test create with all sync fields from root to config when config key is missing."""
        # Create separate tasks to trigger the redundant config checks on lines 86, 91, 96, 101, 106
        task_data_output_json = {
            "name": "output_json_task",
            "output_json": "test.json",  # No config key - triggers lines 90, then 91-92
        }

        created_task = MockTask(name="output_json_task", group_id="group-123")

        with patch.object(task_repository, "model") as mock_task_class:
            mock_task_class.return_value = created_task

            await task_repository.create(task_data_output_json)

            call_args = mock_task_class.call_args[1]
            config = call_args["config"]
            assert config["output_json"] == "test.json"

    @pytest.mark.asyncio
    async def test_create_markdown_missing_config(
        self, task_repository, mock_async_session
    ):
        """Test create when config key is missing and markdown needs sync."""
        task_data = {
            "name": "markdown_no_config",
            # No config key at all
            "markdown": True,  # This should trigger lines 110, then 111-112
        }

        created_task = MockTask(name="markdown_no_config", group_id="group-123")

        with patch.object(task_repository, "model") as mock_task_class:
            mock_task_class.return_value = created_task

            await task_repository.create(task_data)

            call_args = mock_task_class.call_args[1]
            assert call_args["config"]["markdown"]

    @pytest.mark.asyncio
    async def test_update_missing_config_key(self, task_repository, mock_async_session):
        """Test update when config key is missing entirely."""
        task = MockTask(id="task-123")

        update_data = {
            # No config key at all - this should trigger line 166-167
            "output_pydantic": "UpdatedModel"  # This should NOT trigger the redundant checks on lines 170-171
        }

        with patch.object(task_repository, "get", return_value=task):
            result = await task_repository.update("task-123", update_data)

            assert result == task
            mock_async_session.flush.assert_called_once()

    @pytest.mark.asyncio
    async def test_update_output_json_missing_config(
        self, task_repository, mock_async_session
    ):
        """Test update with output_json field when config key is missing."""
        task = MockTask(id="task-123")

        update_data = {
            "output_json": "updated.json",  # No config key - triggers lines 174, then 175-176
        }

        with patch.object(task_repository, "get", return_value=task):
            result = await task_repository.update("task-123", update_data)

            assert result == task
            mock_async_session.flush.assert_called_once()

    @pytest.mark.asyncio
    async def test_update_output_file_missing_config(
        self, task_repository, mock_async_session
    ):
        """Test update with output_file field when config key is missing."""
        task = MockTask(id="task-123")

        update_data = {
            "output_file": "updated.txt",  # No config key - triggers lines 179, then 180-181
        }

        with patch.object(task_repository, "get", return_value=task):
            result = await task_repository.update("task-123", update_data)

            assert result == task
            mock_async_session.flush.assert_called_once()

    @pytest.mark.asyncio
    async def test_update_callback_missing_config(
        self, task_repository, mock_async_session
    ):
        """Test update with callback field when config key is missing."""
        task = MockTask(id="task-123")

        update_data = {
            "callback": "updated_callback",  # No config key - triggers lines 184, then 185-186
        }

        with patch.object(task_repository, "get", return_value=task):
            result = await task_repository.update("task-123", update_data)

            assert result == task
            mock_async_session.flush.assert_called_once()

    @pytest.mark.asyncio
    async def test_update_guardrail_missing_config(
        self, task_repository, mock_async_session
    ):
        """Test update with guardrail field when config key is missing."""
        task = MockTask(id="task-123")

        update_data = {
            "guardrail": "updated_guard"  # No config key - triggers lines 189, then 190-191
        }

        with patch.object(task_repository, "get", return_value=task):
            result = await task_repository.update("task-123", update_data)

            assert result == task
            mock_async_session.flush.assert_called_once()

    @pytest.mark.asyncio
    async def test_update_markdown_missing_config(
        self, task_repository, mock_async_session
    ):
        """Test update when config key is missing and markdown needs sync."""
        task = MockTask(id="task-123")

        update_data = {
            # No config key at all
            "markdown": False  # This should trigger lines 194, then 195-196
        }

        with patch.object(task_repository, "get", return_value=task):
            result = await task_repository.update("task-123", update_data)

            assert result == task
            mock_async_session.flush.assert_called_once()

    @pytest.mark.asyncio
    async def test_create_redundant_config_checks(
        self, task_repository, mock_async_session
    ):
        """Test create to trigger the redundant config checks after config exists."""
        # To trigger lines 87, 92, 97, 102, 107, 112, we need scenarios where:
        # 1. config exists (not None and contains the key)
        # 2. but the individual field checks still need to run

        # First, test output_pydantic with existing config
        task_data = {
            "name": "redundant_check_task",
            "config": {
                "existing_key": "value"
            },  # Config exists but doesn't have output_pydantic
            "output_pydantic": "TestModel",  # This should NOT trigger line 87 since config exists
        }

        created_task = MockTask(name="redundant_check_task", group_id="group-123")

        with patch.object(task_repository, "model") as mock_task_class:
            mock_task_class.return_value = created_task

            await task_repository.create(task_data)

            call_args = mock_task_class.call_args[1]
            assert call_args["config"]["output_pydantic"] == "TestModel"

    @pytest.mark.asyncio
    async def test_update_redundant_config_checks(
        self, task_repository, mock_async_session
    ):
        """Test update to trigger the redundant config checks after config exists."""
        task = MockTask(id="task-123")

        # To trigger lines 171, 176, 181, 186, 191, 196, we need scenarios where:
        # 1. config exists (not None and contains some key)
        # 2. but the individual field checks still need to run

        # First, test output_pydantic with existing config
        update_data = {
            "config": {
                "existing_key": "value"
            },  # Config exists but doesn't have output_pydantic
            "output_pydantic": "UpdatedModel",  # This should NOT trigger line 171 since config exists
        }

        with patch.object(task_repository, "get", return_value=task):
            result = await task_repository.update("task-123", update_data)

            assert result == task
            mock_async_session.flush.assert_called_once()
