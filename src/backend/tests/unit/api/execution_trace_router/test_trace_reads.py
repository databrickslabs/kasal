"""Execution trace router: trace read endpoints and their query params."""

from unittest.mock import patch

from fastapi import HTTPException


class TestTraceReads:
    """Trace read endpoints: all traces, by run id, by job id, by trace id, and their query params."""

    # Test get_all_traces endpoint
    @patch(
        "src.api.execution_trace_router.ExecutionTraceService.get_all_traces_for_group"
    )
    def test_get_all_traces_success(
        self, mock_get_all_traces, client, mock_group_context
    ):
        """Test successful retrieval of all traces."""
        mock_get_all_traces.return_value = {
            "traces": [
                {
                    "id": 1,
                    "run_id": 456,
                    "job_id": "job-123",
                    "timestamp": "2024-01-01T00:00:00",
                    "event_source": "agent",
                    "event_type": "execution",
                }
            ],
            "total": 1,
            "limit": 100,
            "offset": 0,
        }

        response = client.get("/traces/")

        assert response.status_code == 200
        data = response.json()
        assert len(data["traces"]) == 1
        assert data["total"] == 1

    @patch(
        "src.api.execution_trace_router.ExecutionTraceService.get_all_traces_for_group"
    )
    def test_get_all_traces_exception(
        self, mock_get_all_traces, client, mock_group_context
    ):
        """Test exception handling in get_all_traces."""
        mock_get_all_traces.side_effect = Exception("Database error")

        response = client.get("/traces/")

        assert response.status_code == 500
        assert "Internal server error" in response.json()["detail"]

    # Test get_traces_by_run_id endpoint
    @patch("src.api.execution_trace_router.ExecutionTraceService.get_traces_by_run_id")
    def test_get_traces_by_run_id_success(
        self, mock_get_traces, client, mock_group_context
    ):
        """Test successful retrieval of traces by run_id."""
        mock_get_traces.return_value = {
            "run_id": 456,
            "traces": [
                {
                    "id": 1,
                    "run_id": 456,
                    "job_id": "job-123",
                    "timestamp": "2024-01-01T00:00:00",
                    "event_source": "agent",
                    "event_type": "execution",
                }
            ],
        }

        response = client.get("/traces/execution/456")

        assert response.status_code == 200
        data = response.json()
        assert data["run_id"] == 456
        assert len(data["traces"]) == 1

    @patch("src.api.execution_trace_router.ExecutionTraceService.get_traces_by_run_id")
    def test_get_traces_by_run_id_not_found(
        self, mock_get_traces, client, mock_group_context
    ):
        """Test traces by run_id not found."""
        mock_get_traces.return_value = None

        response = client.get("/traces/execution/999")

        assert response.status_code == 404
        assert "Execution with ID 999 not found" in response.json()["detail"]

    @patch("src.api.execution_trace_router.ExecutionTraceService.get_traces_by_run_id")
    def test_get_traces_by_run_id_http_exception_reraise(
        self, mock_get_traces, client, mock_group_context
    ):
        """Test HTTP exception re-raising in get_traces_by_run_id."""
        mock_get_traces.side_effect = HTTPException(status_code=404, detail="Not found")

        response = client.get("/traces/execution/456")

        assert response.status_code == 404
        assert "Not found" in response.json()["detail"]

    @patch("src.api.execution_trace_router.ExecutionTraceService.get_traces_by_run_id")
    def test_get_traces_by_run_id_exception(
        self, mock_get_traces, client, mock_group_context
    ):
        """Test exception handling in get_traces_by_run_id."""
        mock_get_traces.side_effect = Exception("Database error")

        response = client.get("/traces/execution/456")

        assert response.status_code == 500
        assert "Internal server error" in response.json()["detail"]

    # Test get_traces_by_job_id endpoint
    @patch("src.api.execution_trace_router.ExecutionTraceService.get_traces_by_job_id")
    def test_get_traces_by_job_id_success(
        self, mock_get_traces, client, mock_group_context
    ):
        """Test successful retrieval of traces by job_id."""
        mock_get_traces.return_value = {
            "job_id": "job-123",
            "traces": [
                {
                    "id": 1,
                    "run_id": 456,
                    "job_id": "job-123",
                    "timestamp": "2024-01-01T00:00:00",
                    "event_source": "agent",
                    "event_type": "execution",
                }
            ],
        }

        response = client.get("/traces/job/job-123")

        assert response.status_code == 200
        data = response.json()
        assert data["job_id"] == "job-123"
        assert len(data["traces"]) == 1

    @patch("src.api.execution_trace_router.ExecutionTraceService.get_traces_by_job_id")
    def test_get_traces_by_job_id_not_found(
        self, mock_get_traces, client, mock_group_context
    ):
        """Test traces by job_id not found."""
        mock_get_traces.return_value = None

        response = client.get("/traces/job/nonexistent-job")

        assert response.status_code == 404
        assert (
            "Execution with job_id nonexistent-job not found"
            in response.json()["detail"]
        )

    @patch("src.api.execution_trace_router.ExecutionTraceService.get_traces_by_job_id")
    def test_get_traces_by_job_id_http_exception_reraise(
        self, mock_get_traces, client, mock_group_context
    ):
        """Test HTTP exception re-raising in get_traces_by_job_id."""
        mock_get_traces.side_effect = HTTPException(status_code=404, detail="Not found")

        response = client.get("/traces/job/job-123")

        assert response.status_code == 404
        assert "Not found" in response.json()["detail"]

    @patch("src.api.execution_trace_router.ExecutionTraceService.get_traces_by_job_id")
    def test_get_traces_by_job_id_exception(
        self, mock_get_traces, client, mock_group_context
    ):
        """Test exception handling in get_traces_by_job_id."""
        mock_get_traces.side_effect = Exception("Database error")

        response = client.get("/traces/job/job-123")

        assert response.status_code == 500
        assert "Internal server error" in response.json()["detail"]

    # Test get_trace_by_id endpoint
    @patch(
        "src.api.execution_trace_router.ExecutionTraceService.get_trace_by_id_with_group_check"
    )
    def test_get_trace_by_id_success(self, mock_get_trace, client, mock_group_context):
        """Test successful execution trace retrieval by ID."""
        mock_get_trace.return_value = {
            "id": 123,
            "run_id": 456,
            "job_id": "job-123",
            "timestamp": "2024-01-01T00:00:00",
            "event_source": "agent",
            "event_type": "execution",
            "input_data": {"step": 1, "action": "start"},
            "output_data": {"result": "success"},
        }

        response = client.get("/traces/123")

        assert response.status_code == 200
        data = response.json()
        assert data["id"] == 123
        assert data["run_id"] == 456
        assert data["job_id"] == "job-123"
        assert data["event_source"] == "agent"

    @patch(
        "src.api.execution_trace_router.ExecutionTraceService.get_trace_by_id_with_group_check"
    )
    def test_get_trace_by_id_not_found(
        self, mock_get_trace, client, mock_group_context
    ):
        """Test execution trace retrieval for non-existent trace."""
        mock_get_trace.return_value = None

        response = client.get("/traces/999")

        assert response.status_code == 404
        assert "Trace with ID 999 not found" in response.json()["detail"]

    @patch(
        "src.api.execution_trace_router.ExecutionTraceService.get_trace_by_id_with_group_check"
    )
    def test_get_trace_by_id_http_exception_reraise(
        self, mock_get_trace, client, mock_group_context
    ):
        """Test HTTP exception re-raising in get_trace_by_id."""
        mock_get_trace.side_effect = HTTPException(status_code=404, detail="Not found")

        response = client.get("/traces/123")

        assert response.status_code == 404
        assert "Not found" in response.json()["detail"]

    @patch(
        "src.api.execution_trace_router.ExecutionTraceService.get_trace_by_id_with_group_check"
    )
    def test_get_trace_by_id_exception(
        self, mock_get_trace, client, mock_group_context
    ):
        """Test exception handling in get_trace_by_id."""
        mock_get_trace.side_effect = Exception("Database error")

        response = client.get("/traces/123")

        assert response.status_code == 500
        assert "Internal server error" in response.json()["detail"]

    # Test query parameter validation
    @patch(
        "src.api.execution_trace_router.ExecutionTraceService.get_all_traces_for_group"
    )
    def test_get_all_traces_with_custom_params(
        self, mock_get_all_traces, client, mock_group_context
    ):
        """Test get_all_traces with custom limit and offset parameters."""
        mock_get_all_traces.return_value = {
            "traces": [],
            "total": 0,
            "limit": 50,
            "offset": 10,
        }

        response = client.get("/traces/?limit=50&offset=10")

        assert response.status_code == 200
        data = response.json()
        assert data["limit"] == 50
        assert data["offset"] == 10

    def test_get_traces_by_run_id_with_custom_params(self, client, mock_group_context):
        """Test get_traces_by_run_id with custom limit and offset parameters."""
        with patch(
            "src.api.execution_trace_router.ExecutionTraceService.get_traces_by_run_id"
        ) as mock_get_traces:
            mock_get_traces.return_value = {"run_id": 456, "traces": []}

            response = client.get("/traces/execution/456?limit=25&offset=5")

            assert response.status_code == 200
            mock_get_traces.assert_called_once_with(
                group_context=mock_group_context, run_id=456, limit=25, offset=5
            )

    def test_get_traces_by_job_id_with_custom_params(self, client, mock_group_context):
        """Test get_traces_by_job_id with custom limit and offset parameters."""
        with patch(
            "src.api.execution_trace_router.ExecutionTraceService.get_traces_by_job_id"
        ) as mock_get_traces:
            mock_get_traces.return_value = {"job_id": "job-123", "traces": []}

            response = client.get("/traces/job/job-123?limit=25&offset=5")

            assert response.status_code == 200
            mock_get_traces.assert_called_once_with(
                group_context=mock_group_context,
                job_id="job-123",
                limit=25,
                offset=5,
                # Incremental-polling params: the router always forwards them, so
                # they are part of the call even at their defaults. since_id=0 is
                # "from the beginning"; preview_chars=0 is "do not trim".
                since_id=0,
                preview_chars=0,
                event_type_prefix=None,
            )

    def test_get_traces_by_job_id_forwards_event_type_prefix(
        self, client, mock_group_context
    ):
        """The memory views fetch a run's memory_* rows only, uncapped."""
        with patch(
            "src.api.execution_trace_router.ExecutionTraceService.get_traces_by_job_id"
        ) as mock_get_traces:
            mock_get_traces.return_value = {"job_id": "job-123", "traces": []}

            response = client.get(
                "/traces/job/job-123?event_type_prefix=memory_&limit=15000"
            )

            assert response.status_code == 200
            mock_get_traces.assert_called_once_with(
                group_context=mock_group_context,
                job_id="job-123",
                limit=15000,
                offset=0,
                since_id=0,
                preview_chars=0,
                event_type_prefix="memory_",
            )

    # Test high limit acceptance (limit up to 15000)
    def test_get_traces_accepts_high_limit(self, client, mock_group_context):
        """Test that trace endpoints accept limit values up to 15000."""
        with patch(
            "src.api.execution_trace_router.ExecutionTraceService.get_traces_by_job_id"
        ) as mock_get_traces:
            mock_get_traces.return_value = {"job_id": "job-123", "traces": []}

            response = client.get("/traces/job/job-123?limit=1500")
            assert response.status_code == 200
            mock_get_traces.assert_called_once_with(
                group_context=mock_group_context,
                job_id="job-123",
                limit=1500,
                offset=0,
                since_id=0,
                preview_chars=0,
                event_type_prefix=None,
            )

    def test_get_traces_rejects_limit_over_max(self, client, mock_group_context):
        """Test that trace endpoints reject limit values over 15000."""
        response = client.get("/traces/job/job-123?limit=20000")
        assert response.status_code == 422
