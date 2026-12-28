"""Task and flow-data builders shared by the FlowBuilder suites."""

from unittest.mock import MagicMock

MODULE = "src.services.flow_builder.modules.flow_builder"


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def make_task(task_id="t1", agent_role="Agent1"):
    t = MagicMock()
    t.agent = MagicMock()
    t.agent.role = agent_role
    t.description = "do stuff"
    t.expected_output = "done"
    t.async_execution = False
    return t


def make_flow_data(starting_points=None, edges=None):
    data = {
        "flow_config": {
            "startingPoints": starting_points or [{"taskId": "t1"}],
            "listeners": [],
            "routers": [],
        }
    }
    if edges:
        data["edges"] = edges
    return data
