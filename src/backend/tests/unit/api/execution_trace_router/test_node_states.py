"""Execution trace router: crew node and task state endpoints."""

from datetime import datetime
from unittest.mock import MagicMock, patch


class TestNodeStates:
    """Crew node and task state endpoints derived from traces."""

    # Test get_current_crew_node_states endpoint
    def test_get_crew_node_states_success(self, client, mock_group_context):
        """Test successful retrieval of crew node states with task events."""
        mock_trace_started = MagicMock()
        mock_trace_started.event_type = "task_started"
        mock_trace_started.trace_metadata = {
            "crew_name": "research_crew",
            "agent_role": "Researcher",
        }
        mock_trace_started.event_context = "Research Task"
        mock_trace_started.created_at = datetime(2024, 1, 1, 10, 0, 0)

        mock_trace_completed = MagicMock()
        mock_trace_completed.event_type = "task_completed"
        mock_trace_completed.trace_metadata = {
            "crew_name": "research_crew",
            "agent_role": "Researcher",
        }
        mock_trace_completed.event_context = "Research Task"
        mock_trace_completed.created_at = datetime(2024, 1, 1, 10, 5, 0)

        # The crew node only turns "completed" on the crew-level CREW_COMPLETED
        # event, which fires after ALL of the crew's tasks finish.
        mock_trace_crew_done = MagicMock()
        mock_trace_crew_done.event_type = "crew_completed"
        mock_trace_crew_done.trace_metadata = {"crew_name": "research_crew"}
        mock_trace_crew_done.event_context = ""
        mock_trace_crew_done.created_at = datetime(2024, 1, 1, 10, 6, 0)

        mock_result = MagicMock()
        mock_result.traces = [
            mock_trace_started,
            mock_trace_completed,
            mock_trace_crew_done,
        ]

        with patch(
            "src.api.execution_trace_router.ExecutionTraceService.get_state_events_by_job_id"
        ) as mock_get_traces:
            mock_get_traces.return_value = mock_result.traces

            response = client.get("/traces/job/job-123/crew-node-states")

            assert response.status_code == 200
            data = response.json()
            assert "research_crew" in data
            assert data["research_crew"]["status"] == "completed"

    def test_crew_stays_running_until_all_tasks_done(self, client, mock_group_context):
        """A crew node with multiple tasks must NOT turn completed when only the
        first task finishes. Tasks run sequentially, so at that point task_count
        reflects one started task and the old completed_count >= task_count check
        fired prematurely. Completion is gated on CREW_COMPLETED instead."""

        def _trace(event_type, ts):
            m = MagicMock()
            m.event_type = event_type
            m.trace_metadata = {"crew_name": "news_crew"}
            m.event_context = ""
            m.created_at = datetime(2024, 1, 1, 10, 0, ts)
            return m

        # Task 1 starts + completes; Task 2 has started but not completed.
        traces = [
            _trace("task_started", 0),
            _trace("task_completed", 5),
            _trace("task_started", 6),
        ]
        mock_result = MagicMock()
        mock_result.traces = traces

        with patch(
            "src.api.execution_trace_router.ExecutionTraceService.get_state_events_by_job_id"
        ) as mock_get_traces:
            mock_get_traces.return_value = mock_result.traces
            data = client.get("/traces/job/job-123/crew-node-states").json()

        assert data["news_crew"]["status"] == "running"
        assert data["news_crew"]["completed_count"] == 1
        assert data["news_crew"]["task_count"] == 2

        # Now the crew emits CREW_COMPLETED → the node turns completed.
        traces.append(_trace("task_completed", 9))
        traces.append(_trace("crew_completed", 10))
        with patch(
            "src.api.execution_trace_router.ExecutionTraceService.get_state_events_by_job_id"
        ) as mock_get_traces:
            mock_get_traces.return_value = mock_result.traces
            data = client.get("/traces/job/job-123/crew-node-states").json()

        assert data["news_crew"]["status"] == "completed"

    def test_get_crew_node_states_with_failure(self, client, mock_group_context):
        """Test crew node states when a task fails."""
        mock_trace_started = MagicMock()
        mock_trace_started.event_type = "task_started"
        mock_trace_started.trace_metadata = {
            "crew_name": "data_crew",
            "agent_role": "Analyst",
        }
        mock_trace_started.event_context = "Analysis Task"
        mock_trace_started.created_at = datetime(2024, 1, 1, 10, 0, 0)

        mock_trace_failed = MagicMock()
        mock_trace_failed.event_type = "task_failed"
        mock_trace_failed.trace_metadata = {
            "crew_name": "data_crew",
            "agent_role": "Analyst",
            "error": "Context window overflow",
        }
        mock_trace_failed.event_context = "Analysis Task"
        mock_trace_failed.output = None
        mock_trace_failed.created_at = datetime(2024, 1, 1, 10, 3, 0)

        mock_result = MagicMock()
        mock_result.traces = [mock_trace_started, mock_trace_failed]

        with patch(
            "src.api.execution_trace_router.ExecutionTraceService.get_state_events_by_job_id"
        ) as mock_get_traces:
            mock_get_traces.return_value = mock_result.traces

            response = client.get("/traces/job/job-123/crew-node-states")

            assert response.status_code == 200
            data = response.json()
            assert "data_crew" in data
            assert data["data_crew"]["status"] == "failed"
            assert data["data_crew"]["error"] == "Context window overflow"

    def test_get_crew_node_states_not_found(self, client, mock_group_context):
        """Test crew node states when job not found."""
        with patch(
            "src.api.execution_trace_router.ExecutionTraceService.get_state_events_by_job_id"
        ) as mock_get_traces:
            mock_get_traces.return_value = None

            response = client.get("/traces/job/nonexistent/crew-node-states")

            assert response.status_code == 404

    def test_get_crew_node_states_error_from_output(self, client, mock_group_context):
        """Test crew node states extracts error from output.extra_data when trace_metadata has no error."""
        mock_trace_started = MagicMock()
        mock_trace_started.event_type = "task_started"
        mock_trace_started.trace_metadata = {"crew_name": "my_crew"}
        mock_trace_started.event_context = "Task1"
        mock_trace_started.created_at = datetime(2024, 1, 1, 10, 0, 0)

        mock_trace_failed = MagicMock()
        mock_trace_failed.event_type = "task_failed"
        mock_trace_failed.trace_metadata = {"crew_name": "my_crew"}
        mock_trace_failed.event_context = "Task1"
        mock_trace_failed.output = {"extra_data": {"error": "LLM rate limit exceeded"}}
        mock_trace_failed.created_at = datetime(2024, 1, 1, 10, 1, 0)

        mock_result = MagicMock()
        mock_result.traces = [mock_trace_started, mock_trace_failed]

        with patch(
            "src.api.execution_trace_router.ExecutionTraceService.get_state_events_by_job_id"
        ) as mock_get_traces:
            mock_get_traces.return_value = mock_result.traces

            response = client.get("/traces/job/job-123/crew-node-states")

            assert response.status_code == 200
            data = response.json()
            assert data["my_crew"]["status"] == "failed"
            assert data["my_crew"]["error"] == "LLM rate limit exceeded"

    # Test get_current_task_states endpoint
    def test_get_task_states_success(self, client, mock_group_context):
        """Test successful retrieval of task states."""
        mock_trace_started = MagicMock()
        mock_trace_started.event_type = "task_started"
        mock_trace_started.trace_metadata = {"task_id": "task-uuid-1"}
        mock_trace_started.event_context = "Research Task"
        mock_trace_started.created_at = datetime(2024, 1, 1, 10, 0, 0)

        mock_trace_completed = MagicMock()
        mock_trace_completed.event_type = "task_completed"
        mock_trace_completed.trace_metadata = {"task_id": "task-uuid-1"}
        mock_trace_completed.event_context = "Research Task"
        mock_trace_completed.created_at = datetime(2024, 1, 1, 10, 5, 0)

        mock_result = MagicMock()
        mock_result.traces = [mock_trace_started, mock_trace_completed]

        with patch(
            "src.api.execution_trace_router.ExecutionTraceService.get_state_events_by_job_id"
        ) as mock_get_traces:
            mock_get_traces.return_value = mock_result.traces

            response = client.get("/traces/job/job-123/task-states")

            assert response.status_code == 200
            data = response.json()
            assert "task-uuid-1" in data
            assert data["task-uuid-1"]["status"] == "completed"
            assert data["task-uuid-1"]["task_name"] == "Research Task"

    def test_get_task_states_with_failure(self, client, mock_group_context):
        """Test task states when a task fails."""
        mock_trace_started = MagicMock()
        mock_trace_started.event_type = "task_started"
        mock_trace_started.trace_metadata = {"task_id": "task-uuid-2"}
        mock_trace_started.event_context = "Analysis Task"
        mock_trace_started.created_at = datetime(2024, 1, 1, 10, 0, 0)

        mock_trace_failed = MagicMock()
        mock_trace_failed.event_type = "task_failed"
        mock_trace_failed.trace_metadata = {"task_id": "task-uuid-2"}
        mock_trace_failed.event_context = "Analysis Task"
        mock_trace_failed.created_at = datetime(2024, 1, 1, 10, 3, 0)

        mock_result = MagicMock()
        mock_result.traces = [mock_trace_started, mock_trace_failed]

        with patch(
            "src.api.execution_trace_router.ExecutionTraceService.get_state_events_by_job_id"
        ) as mock_get_traces:
            mock_get_traces.return_value = mock_result.traces

            response = client.get("/traces/job/job-123/task-states")

            assert response.status_code == 200
            data = response.json()
            assert "task-uuid-2" in data
            assert data["task-uuid-2"]["status"] == "failed"

    def test_get_task_states_not_found(self, client, mock_group_context):
        """Test task states when job not found."""
        with patch(
            "src.api.execution_trace_router.ExecutionTraceService.get_state_events_by_job_id"
        ) as mock_get_traces:
            mock_get_traces.return_value = None

            response = client.get("/traces/job/nonexistent/task-states")

            assert response.status_code == 404

    def test_get_task_states_fallback_task_id(self, client, mock_group_context):
        """Test task states generates fallback task_id from event_context when no task_id in metadata."""
        mock_trace_started = MagicMock()
        mock_trace_started.event_type = "task_started"
        mock_trace_started.trace_metadata = {}
        mock_trace_started.event_context = "Unnamed Task"
        mock_trace_started.created_at = datetime(2024, 1, 1, 10, 0, 0)

        mock_result = MagicMock()
        mock_result.traces = [mock_trace_started]

        with patch(
            "src.api.execution_trace_router.ExecutionTraceService.get_state_events_by_job_id"
        ) as mock_get_traces:
            mock_get_traces.return_value = mock_result.traces

            response = client.get("/traces/job/job-123/task-states")

            assert response.status_code == 200
            data = response.json()
            # Should have a generated task_id based on hash of event_context
            assert len(data) == 1
            task_data = list(data.values())[0]
            assert task_data["status"] == "running"
            assert task_data["task_name"] == "Unnamed Task"
