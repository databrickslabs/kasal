"""TaskRepository: the find/delete-all queries and database error handling."""

from unittest.mock import patch

import pytest

from .support import MockResult, MockTask


class TestTaskRepositoryFindByName:
    """Test cases for find_by_name method."""

    @pytest.mark.asyncio
    async def test_find_by_name_success(self, task_repository, mock_async_session):
        """Test successful find by name."""
        task = MockTask(name="Test Task")
        mock_result = MockResult([task])
        mock_async_session.execute.return_value = mock_result

        result = await task_repository.find_by_name("Test Task")

        assert result == task
        mock_async_session.execute.assert_called_once()

    @pytest.mark.asyncio
    async def test_find_by_name_not_found(self, task_repository, mock_async_session):
        """Test find by name when task not found."""
        mock_result = MockResult([])
        mock_async_session.execute.return_value = mock_result

        result = await task_repository.find_by_name("Nonexistent Task")

        assert result is None
        mock_async_session.execute.assert_called_once()


class TestTaskRepositoryFindByAgentId:
    """Test cases for find_by_agent_id method."""

    @pytest.mark.asyncio
    async def test_find_by_agent_id_success(
        self, task_repository, mock_async_session, sample_tasks
    ):
        """Test successful find by agent ID."""
        agent_tasks = [sample_tasks[0], sample_tasks[2]]  # Tasks with agent-1
        mock_result = MockResult(agent_tasks)
        mock_async_session.execute.return_value = mock_result

        result = await task_repository.find_by_agent_id("agent-1")

        assert result == agent_tasks
        mock_async_session.execute.assert_called_once()

    @pytest.mark.asyncio
    async def test_find_by_agent_id_empty(self, task_repository, mock_async_session):
        """Test find by agent ID when no tasks found."""
        mock_result = MockResult([])
        mock_async_session.execute.return_value = mock_result

        result = await task_repository.find_by_agent_id("nonexistent-agent")

        assert result == []
        mock_async_session.execute.assert_called_once()


class TestTaskRepositoryFindAll:
    """Test cases for find_all method."""

    @pytest.mark.asyncio
    async def test_find_all_success(
        self, task_repository, mock_async_session, sample_tasks
    ):
        """Test successful find all tasks."""
        mock_result = MockResult(sample_tasks)
        mock_async_session.execute.return_value = mock_result

        result = await task_repository.find_all()

        assert result == sample_tasks
        mock_async_session.execute.assert_called_once()

    @pytest.mark.asyncio
    async def test_find_all_empty(self, task_repository, mock_async_session):
        """Test find all when no tasks exist."""
        mock_result = MockResult([])
        mock_async_session.execute.return_value = mock_result

        result = await task_repository.find_all()

        assert result == []
        mock_async_session.execute.assert_called_once()


class TestTaskRepositoryDeleteAll:
    """Test cases for delete_all method."""

    @pytest.mark.asyncio
    async def test_delete_all_success(self, task_repository, mock_async_session):
        """Test successful delete all tasks."""
        await task_repository.delete_all()

        mock_async_session.execute.assert_called_once()
        mock_async_session.flush.assert_called_once()


class TestTaskRepositoryErrorHandling:
    """Test cases for error handling scenarios."""

    @pytest.mark.asyncio
    async def test_get_session_error(self, task_repository, mock_async_session):
        """Test get when session raises an error."""
        mock_async_session.execute.side_effect = Exception("Session error")

        with pytest.raises(Exception, match="Session error"):
            await task_repository.get("task-123")

        mock_async_session.rollback.assert_called_once()

    @pytest.mark.asyncio
    async def test_create_model_instantiation_error(
        self, task_repository, mock_async_session
    ):
        """Test create when model instantiation fails."""
        task_data = {"name": "error_task"}

        with patch.object(task_repository, "model") as mock_task_class:
            mock_task_class.side_effect = Exception("Model error")

            with pytest.raises(Exception, match="Model error"):
                await task_repository.create(task_data)

            mock_async_session.rollback.assert_called_once()

    @pytest.mark.asyncio
    async def test_update_get_error(self, task_repository, mock_async_session):
        """Test update when internal get fails."""
        with patch.object(task_repository, "get", side_effect=Exception("Get error")):
            with pytest.raises(Exception, match="Get error"):
                await task_repository.update("task-123", {"name": "New Name"})

    @pytest.mark.asyncio
    async def test_config_processing_error(self, task_repository, mock_async_session):
        """Test handling of config processing errors."""
        # This test simulates an error during config synchronization
        task_data = {"name": "config_error_task", "config": {"invalid": "data"}}

        with patch.object(task_repository, "model") as mock_task_class:
            # Simulate an error during object creation after config processing
            mock_task_class.side_effect = Exception("Config processing error")

            with pytest.raises(Exception, match="Config processing error"):
                await task_repository.create(task_data)

            mock_async_session.rollback.assert_called_once()
