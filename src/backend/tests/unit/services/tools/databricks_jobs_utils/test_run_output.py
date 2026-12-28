"""get_output on a multi-task run asks for each task run's output."""

import asyncio

from src.services.tools.databricks_jobs_tool import DatabricksJobsTool
from src.services.tools.databricks_jobs_utils import fetch_run_outputs
from src.services.tools.databricks_jobs_utils.run_formatting import format_run_output


class _Api:
    def __init__(self, run, outputs):
        self.run = run
        self.outputs = outputs
        self.calls = []

    async def __call__(self, method, endpoint, params=None):
        self.calls.append((endpoint, params["run_id"]))
        if endpoint.endswith("/runs/get"):
            return self.run
        output = self.outputs[params["run_id"]]
        if isinstance(output, Exception):
            raise output
        return output


def test_a_multi_task_run_is_read_per_task_run_never_as_the_parent():
    api = _Api(
        {
            "run_id": 1,
            "tasks": [{"task_key": "a", "run_id": 11}, {"task_key": "b", "run_id": 12}],
        },
        {
            11: {"notebook_output": {"result": "A done"}},
            12: Exception("API call failed with status 500"),
        },
    )
    outputs = asyncio.run(fetch_run_outputs(api, 1))

    assert ("/api/2.2/jobs/runs/get-output", 1) not in api.calls
    assert [(key, run) for key, run, _ in outputs] == [("a", 11), ("b", 12)]
    assert outputs[0][2] == {"notebook_output": {"result": "A done"}}
    assert "status 500" in outputs[1][2]


def test_a_run_without_task_runs_is_read_as_itself():
    api = _Api({"run_id": 5}, {5: {"error": "boom"}})
    outputs = asyncio.run(fetch_run_outputs(api, 5))
    assert outputs == [("", 5, {"error": "boom"})]


def test_format_run_output_says_when_a_task_produced_nothing():
    assert "No output data available" in format_run_output({})
    assert "Result: ok" in format_run_output({"notebook_output": {"result": "ok"}})


def test_the_tool_combines_every_task_runs_output():
    from unittest.mock import patch

    api = _Api(
        {
            "tasks": [
                {"task_key": "load", "run_id": 21},
                {"task_key": "report", "run_id": 22},
            ]
        },
        {
            21: {"notebook_output": {"result": "loaded"}},
            22: {"notebook_output": {"result": "reported"}},
        },
    )
    tool = DatabricksJobsTool(
        tool_config={"DATABRICKS_HOST": "example.com", "DATABRICKS_API_KEY": "k"}
    )
    with patch.object(DatabricksJobsTool, "_make_api_call", api):
        result = asyncio.run(tool._get_run_output(2))

    assert "Task load (run 21)" in result and "loaded" in result
    assert "Task report (run 22)" in result and "reported" in result
