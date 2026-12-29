"""Execution trace router: the retired POST and the delete endpoints."""

from unittest.mock import patch

from fastapi import HTTPException


class TestTraceDeletes:
    """Trace write endpoints: POST is gone; delete by run id, job id, trace id, and all."""

    # POST /traces/ was an unused endpoint and has been removed; runs write
    # their own traces.
    def test_post_traces_is_gone(self, client, mock_group_context):
        trace_data = {"job_id": "job-123", "event_type": "execution"}

        response = client.post("/traces/", json=trace_data)

        assert response.status_code in (404, 405)

    # Test delete_traces_by_run_id endpoint
    @patch(
        "src.api.execution_trace_router.ExecutionTraceService.delete_traces_by_run_id_with_group_check"
    )
    def test_delete_traces_by_run_id_success(
        self, mock_delete_traces, client, mock_group_context
    ):
        """Test successful deletion of traces by run_id."""
        mock_delete_traces.return_value = {
            "message": "Traces deleted successfully",
            "deleted_traces": 3,
        }

        response = client.delete("/traces/execution/456")

        assert response.status_code == 200
        data = response.json()
        assert data["message"] == "Traces deleted successfully"
        assert data["deleted_traces"] == 3

    @patch(
        "src.api.execution_trace_router.ExecutionTraceService.delete_traces_by_run_id_with_group_check"
    )
    def test_delete_traces_by_run_id_exception(
        self, mock_delete_traces, client, mock_group_context
    ):
        """Test exception handling in delete_traces_by_run_id."""
        mock_delete_traces.side_effect = Exception("Database error")

        response = client.delete("/traces/execution/456")

        assert response.status_code == 500
        assert "Internal server error" in response.json()["detail"]

    # Test delete_traces_by_job_id endpoint
    @patch(
        "src.api.execution_trace_router.ExecutionTraceService.delete_traces_by_job_id_with_group_check"
    )
    def test_delete_traces_by_job_id_success(
        self, mock_delete_traces, client, mock_group_context
    ):
        """Test successful deletion of traces by job_id."""
        mock_delete_traces.return_value = {
            "message": "Traces deleted successfully",
            "deleted_traces": 2,
        }

        response = client.delete("/traces/job/job-123")

        assert response.status_code == 200
        data = response.json()
        assert data["message"] == "Traces deleted successfully"
        assert data["deleted_traces"] == 2

    @patch(
        "src.api.execution_trace_router.ExecutionTraceService.delete_traces_by_job_id_with_group_check"
    )
    def test_delete_traces_by_job_id_exception(
        self, mock_delete_traces, client, mock_group_context
    ):
        """Test exception handling in delete_traces_by_job_id."""
        mock_delete_traces.side_effect = Exception("Database error")

        response = client.delete("/traces/job/job-123")

        assert response.status_code == 500
        assert "Internal server error" in response.json()["detail"]

    # Test delete_trace endpoint
    @patch(
        "src.api.execution_trace_router.ExecutionTraceService.delete_trace_with_group_check"
    )
    def test_delete_trace_success(self, mock_delete_trace, client, mock_group_context):
        """Test successful deletion of a single trace."""
        mock_delete_trace.return_value = {
            "message": "Trace deleted successfully",
            "deleted_trace_id": 123,
        }

        response = client.delete("/traces/123")

        assert response.status_code == 200
        data = response.json()
        assert data["message"] == "Trace deleted successfully"
        assert data["deleted_trace_id"] == 123

    @patch(
        "src.api.execution_trace_router.ExecutionTraceService.delete_trace_with_group_check"
    )
    def test_delete_trace_not_found(
        self, mock_delete_trace, client, mock_group_context
    ):
        """Test deletion of non-existent trace."""
        mock_delete_trace.return_value = None

        response = client.delete("/traces/999")

        assert response.status_code == 404
        assert "Trace with ID 999 not found" in response.json()["detail"]

    @patch(
        "src.api.execution_trace_router.ExecutionTraceService.delete_trace_with_group_check"
    )
    def test_delete_trace_http_exception_reraise(
        self, mock_delete_trace, client, mock_group_context
    ):
        """Test HTTP exception re-raising in delete_trace."""
        mock_delete_trace.side_effect = HTTPException(
            status_code=404, detail="Not found"
        )

        response = client.delete("/traces/123")

        assert response.status_code == 404
        assert "Not found" in response.json()["detail"]

    @patch(
        "src.api.execution_trace_router.ExecutionTraceService.delete_trace_with_group_check"
    )
    def test_delete_trace_exception(
        self, mock_delete_trace, client, mock_group_context
    ):
        """Test exception handling in delete_trace."""
        mock_delete_trace.side_effect = Exception("Database error")

        response = client.delete("/traces/123")

        assert response.status_code == 500
        assert "Internal server error" in response.json()["detail"]

    # Test delete_all_traces endpoint
    @patch(
        "src.api.execution_trace_router.ExecutionTraceService.delete_all_traces_for_group"
    )
    def test_delete_all_traces_success(
        self, mock_delete_all_traces, client, mock_group_context
    ):
        """Test successful deletion of all traces."""
        mock_delete_all_traces.return_value = {
            "message": "All traces deleted successfully",
            "deleted_traces": 10,
        }

        response = client.delete("/traces/")

        assert response.status_code == 200
        data = response.json()
        assert data["message"] == "All traces deleted successfully"
        assert data["deleted_traces"] == 10

    @patch(
        "src.api.execution_trace_router.ExecutionTraceService.delete_all_traces_for_group"
    )
    def test_delete_all_traces_exception(
        self, mock_delete_all_traces, client, mock_group_context
    ):
        """Test exception handling in delete_all_traces."""
        mock_delete_all_traces.side_effect = Exception("Database error")

        response = client.delete("/traces/")

        assert response.status_code == 500
        assert "Internal server error" in response.json()["detail"]
