"""TaskRepository: construction, get, create, update and delete."""

from unittest.mock import patch

import pytest
from sqlalchemy import select

from src.models.task import Task
from src.repositories.task_repository import TaskRepository

from .support import MockResult, MockTask


class TestTaskRepositoryInit:
    """Test cases for TaskRepository initialization."""

    def test_init_success(self, mock_async_session):
        """Test successful initialization."""
        repository = TaskRepository(session=mock_async_session)

        assert repository.model == Task
        assert repository.session == mock_async_session


class TestTaskRepositoryGet:
    """Test cases for get method."""

    @pytest.mark.asyncio
    async def test_get_success(self, task_repository, mock_async_session):
        """Test successful task retrieval."""
        task = MockTask(id="task-123")
        mock_result = MockResult([task])
        mock_async_session.execute.return_value = mock_result

        result = await task_repository.get("task-123")

        assert result == task
        mock_async_session.execute.assert_called_once()
        # Verify the query was constructed correctly
        call_args = mock_async_session.execute.call_args[0][0]
        assert isinstance(call_args, type(select(Task)))

    @pytest.mark.asyncio
    async def test_get_not_found(self, task_repository, mock_async_session):
        """Test get when task not found."""
        mock_result = MockResult([])
        mock_async_session.execute.return_value = mock_result

        result = await task_repository.get("nonexistent")

        assert result is None
        mock_async_session.execute.assert_called_once()

    @pytest.mark.asyncio
    async def test_get_exception_handling(self, task_repository, mock_async_session):
        """Test get with database exception."""
        mock_async_session.execute.side_effect = Exception("Database error")

        with pytest.raises(Exception, match="Database error"):
            await task_repository.get("task-123")

        mock_async_session.rollback.assert_called_once()


class TestTaskRepositoryCreate:
    """Test cases for create method."""

    @pytest.mark.asyncio
    async def test_create_success(
        self, task_repository, mock_async_session, sample_task_data
    ):
        """Test successful task creation."""
        # Create expected task data after synchronization
        expected_data = sample_task_data.copy()
        expected_data["output_pydantic"] = "UserModel"
        expected_data["output_json"] = "output.json"
        expected_data["callback"] = "my_callback"

        created_task = MockTask(
            name=sample_task_data["name"], description=sample_task_data["description"]
        )

        with patch.object(task_repository, "model") as mock_task_class:
            mock_task_class.return_value = created_task

            result = await task_repository.create(sample_task_data)

            assert result == created_task
            mock_task_class.assert_called_once()
            mock_async_session.add.assert_called_once_with(created_task)
            mock_async_session.flush.assert_called_once()

    @pytest.mark.asyncio
    async def test_create_config_to_root_sync(
        self, task_repository, mock_async_session
    ):
        """Test creation with config fields syncing to root level."""
        task_data = {
            "name": "sync_task",
            "config": {
                "output_pydantic": "UserModel",
                "output_json": "output.json",
                "output_file": "result.txt",
                "callback": "my_callback",
                "guardrail": "safety_check",
            },
        }

        created_task = MockTask(name="sync_task", group_id="group-123")

        with patch.object(task_repository, "model") as mock_task_class:
            mock_task_class.return_value = created_task

            await task_repository.create(task_data)

            # Verify config fields were synced to root level
            call_args = mock_task_class.call_args[1]
            assert call_args["output_pydantic"] == "UserModel"
            assert call_args["output_json"] == "output.json"
            assert call_args["output_file"] == "result.txt"
            assert call_args["callback"] == "my_callback"
            assert call_args["guardrail"] == "safety_check"

    @pytest.mark.asyncio
    async def test_create_root_to_config_sync(
        self, task_repository, mock_async_session
    ):
        """Test creation with root fields syncing to config."""
        task_data = {
            "name": "sync_task",
            "output_pydantic": "UserModel",
            "output_json": "output.json",
            "output_file": "result.txt",
            "callback": "my_callback",
            "guardrail": "safety_check",
            "markdown": True,
        }

        created_task = MockTask(name="sync_task", group_id="group-123")

        with patch.object(task_repository, "model") as mock_task_class:
            mock_task_class.return_value = created_task

            await task_repository.create(task_data)

            # Verify root fields were synced to config
            call_args = mock_task_class.call_args[1]
            config = call_args["config"]
            assert config["output_pydantic"] == "UserModel"
            assert config["output_json"] == "output.json"
            assert config["output_file"] == "result.txt"
            assert config["callback"] == "my_callback"
            assert config["guardrail"] == "safety_check"
            assert config["markdown"]

    @pytest.mark.asyncio
    async def test_create_markdown_bidirectional_sync(
        self, task_repository, mock_async_session
    ):
        """Test creation with markdown syncing both ways."""
        # Test config to root sync
        task_data_config_to_root = {
            "name": "markdown_task",
            "config": {"markdown": True},
        }

        created_task = MockTask(name="markdown_task", group_id="group-123")

        with patch.object(task_repository, "model") as mock_task_class:
            mock_task_class.return_value = created_task

            await task_repository.create(task_data_config_to_root)

            call_args = mock_task_class.call_args[1]
            assert call_args["markdown"]

    @pytest.mark.asyncio
    async def test_create_empty_config_handling(
        self, task_repository, mock_async_session
    ):
        """Test creation when config doesn't exist."""
        task_data = {"name": "no_config_task", "output_pydantic": "UserModel"}

        created_task = MockTask(name="no_config_task", group_id="group-123")

        with patch.object(task_repository, "model") as mock_task_class:
            mock_task_class.return_value = created_task

            await task_repository.create(task_data)

            # Verify config was created and field was synced
            call_args = mock_task_class.call_args[1]
            assert "config" in call_args
            assert call_args["config"]["output_pydantic"] == "UserModel"

    @pytest.mark.asyncio
    async def test_create_none_values_handling(
        self, task_repository, mock_async_session
    ):
        """Test creation with None values for optional fields."""
        task_data = {
            "name": "none_task",
            "agent_id": None,  # Should not be converted to empty string
            "output_pydantic": None,
            "config": None,
        }

        created_task = MockTask(name="none_task", group_id="group-123")

        with patch.object(task_repository, "model") as mock_task_class:
            mock_task_class.return_value = created_task

            await task_repository.create(task_data)

            # Verify None agent_id is preserved (for PostgreSQL foreign key constraints)
            call_args = mock_task_class.call_args[1]
            assert call_args["agent_id"] is None

    @pytest.mark.asyncio
    async def test_create_exception_handling(self, task_repository, mock_async_session):
        """Test create with database exception."""
        task_data = {"name": "error_task"}

        created_task = MockTask()

        with patch.object(task_repository, "model") as mock_task_class:
            mock_task_class.return_value = created_task
            mock_async_session.flush.side_effect = Exception("Create error")

            with pytest.raises(Exception, match="Create error"):
                await task_repository.create(task_data)

            mock_async_session.rollback.assert_called_once()


class TestTaskRepositoryUpdate:
    """Test cases for update method."""

    @pytest.mark.asyncio
    async def test_update_success(self, task_repository, mock_async_session):
        """Test successful task update."""
        task = MockTask(id="task-123", name="Old Name", group_id="group-123")
        mock_result = MockResult([task])
        mock_async_session.execute.return_value = mock_result

        update_data = {"name": "New Name", "description": "Updated description"}
        result = await task_repository.update("task-123", update_data)

        assert result == task
        assert task.name == "New Name"
        assert task.description == "Updated description"
        mock_async_session.flush.assert_called_once()

    @pytest.mark.asyncio
    async def test_update_config_sync(self, task_repository, mock_async_session):
        """Test update with config synchronization."""
        task = MockTask(id="task-123")
        mock_result = MockResult([task])
        mock_async_session.execute.return_value = mock_result

        update_data = {
            "config": {"output_pydantic": "NewModel", "output_json": "new_output.json"}
        }

        with patch.object(task_repository, "get", return_value=task):
            result = await task_repository.update("task-123", update_data)

            # The actual synchronization logic would be applied during update
            # This test verifies the method completes successfully
            assert result == task
            mock_async_session.flush.assert_called_once()

    @pytest.mark.asyncio
    async def test_update_not_found(self, task_repository, mock_async_session):
        """Test update when task not found."""
        mock_result = MockResult([])
        mock_async_session.execute.return_value = mock_result

        with patch.object(task_repository, "get", return_value=None):
            update_data = {"name": "New Name"}
            result = await task_repository.update("nonexistent", update_data)

            assert result is None

    @pytest.mark.asyncio
    async def test_update_exception_handling(self, task_repository, mock_async_session):
        """Test update with database exception."""
        task = MockTask(id="task-123")

        with patch.object(task_repository, "get", return_value=task):
            mock_async_session.flush.side_effect = Exception("Update error")

            with pytest.raises(Exception, match="Update error"):
                await task_repository.update("task-123", {"name": "New Name"})

            mock_async_session.rollback.assert_called_once()


class TestTaskRepositoryDelete:
    """Test cases for delete method."""

    @pytest.mark.asyncio
    async def test_delete_success(self, task_repository, mock_async_session):
        """Test successful task deletion."""
        task = MockTask(id="task-123", name="Test Task")

        with patch.object(task_repository, "get", return_value=task):
            result = await task_repository.delete("task-123")

            assert result is True
            mock_async_session.delete.assert_called_once_with(task)
            mock_async_session.flush.assert_called_once()

    @pytest.mark.asyncio
    async def test_delete_not_found(self, task_repository, mock_async_session):
        """Test delete when task not found."""
        with patch.object(task_repository, "get", return_value=None):
            result = await task_repository.delete("nonexistent")

            assert result is False
            mock_async_session.delete.assert_not_called()
            mock_async_session.flush.assert_not_called()

    @pytest.mark.asyncio
    async def test_delete_exception_handling(self, task_repository, mock_async_session):
        """Test delete with database exception."""
        task = MockTask(id="task-123")

        with patch.object(task_repository, "get", return_value=task):
            mock_async_session.flush.side_effect = Exception("Delete error")

            with pytest.raises(Exception, match="Delete error"):
                await task_repository.delete("task-123")

            mock_async_session.rollback.assert_called_once()


class TestTaskRepositoryIntegration:
    """Integration test cases testing method interactions."""

    @pytest.mark.asyncio
    async def test_create_then_get_flow(self, task_repository, mock_async_session):
        """Test the flow from create to get."""
        task_data = {"name": "integration_task", "agent_id": "agent-123"}

        created_task = MockTask(name="integration_task", group_id="group-123")

        with patch.object(task_repository, "model") as mock_task_class:
            mock_task_class.return_value = created_task

            # Create task
            create_result = await task_repository.create(task_data)

            # Mock get for retrieval using patch.object for get method
            with patch.object(
                task_repository, "get", return_value=created_task
            ) as mock_get:
                get_result = await task_repository.get("integration_task")

                assert create_result == created_task
                assert get_result == created_task
                mock_async_session.add.assert_called_once()
                mock_get.assert_called_once_with("integration_task")

    @pytest.mark.asyncio
    async def test_get_then_update_flow(self, task_repository, mock_async_session):
        """Test the flow from get to update."""
        task = MockTask(id="task-123", name="Original Name", group_id="group-123")
        mock_result = MockResult([task])
        mock_async_session.execute.return_value = mock_result

        # The update method calls get internally
        update_data = {"name": "Updated Name"}
        result = await task_repository.update("task-123", update_data)

        assert result == task
        assert task.name == "Updated Name"
        # Should call execute for the get operation in update
        mock_async_session.execute.assert_called()
        mock_async_session.flush.assert_called_once()
