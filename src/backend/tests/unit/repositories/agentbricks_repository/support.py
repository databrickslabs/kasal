"""Endpoint payload builders shared by the AgentBricksRepository suites."""

from unittest.mock import MagicMock


def make_agentbricks_endpoint_data(
    ep_id, name, state_ready=None, config_update=None, creator=None
):
    """Helper to create endpoint data recognized as AgentBricks (name starts with mas-)."""
    state = {}
    if state_ready is not None:
        state["ready"] = state_ready
    if config_update is not None:
        state["config_update"] = config_update
    data = {
        "id": ep_id,
        "name": name,
        "state": state,
        "config": {},
    }
    if creator is not None:
        data["creator"] = creator
    return data


def mock_get_endpoints_response(endpoints_data):
    """Helper to create a mock HTTP response for get_endpoints."""
    mock_response = MagicMock()
    mock_response.status_code = 200
    mock_response.json.return_value = {"endpoints": endpoints_data}
    mock_response.raise_for_status = MagicMock()
    return mock_response
