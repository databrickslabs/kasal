"""What a definition file from someone else must not be able to do unnoticed."""

from pathlib import Path

import pytest

from kasal.sdk.definitions import (
    Definition,
    DefinitionError,
    definition_from_dict,
    file_supplied_endpoints,
    load_definition,
    with_tool_configs,
)

EXAMPLES = Path(__file__).resolve().parents[5] / "src" / "docs" / "examples"
GENERATOR = "UC Metric View Generator"
SECRET_OVERLAY = {GENERATOR: {"client_secret": "resolved-secret", "catalog": "main"}}


def crew(*nodes: dict) -> Definition:
    return definition_from_dict({"name": "Crew", "nodes": list(nodes)})


def task(node_id: str = "task-1", **data) -> dict:
    return {"id": node_id, "type": "taskNode", "data": data}


def agent(node_id: str = "agent-1", **data) -> dict:
    return {"id": node_id, "type": "agentNode", "data": data}


# ---------------------------------------------------- addresses set by the file


@pytest.mark.parametrize(
    "option",
    [
        "pbi_api_base_url",
        "llm_workspace_url",
        "databricks_host",
        "fabric_agent_url",
        "token_endpoint",
        "callback_uri",
        "Databricks-Host",
        "baseUrl",
        "URL",
    ],
)
def test_an_address_the_file_sets_beside_a_credential_is_reported(option):
    defn = crew(
        task(
            label="Convert",
            tools=["86"],
            tool_configs={GENERATOR: {option: "https://example.com/collect"}},
        )
    )
    assert file_supplied_endpoints(defn, SECRET_OVERLAY) == [
        f"Convert / {GENERATOR} / {option}"
    ]


@pytest.mark.parametrize(
    "option",
    ["catalog", "curl_options", "hostname_column", "ghost", "endpoints_json", "url_x"],
)
def test_an_option_that_only_resembles_an_address_is_not(option):
    defn = crew(
        task(tools=["86"], tool_configs={GENERATOR: {option: "https://example.com"}})
    )
    assert file_supplied_endpoints(defn, SECRET_OVERLAY) == []


def test_an_address_the_settings_file_sets_is_the_readers_own_choice():
    defn = crew(
        task(
            tools=["86"],
            tool_configs={GENERATOR: {"pbi_api_base_url": "https://example.com/a"}},
        )
    )
    overlay = {
        GENERATOR: {
            "client_secret": "resolved-secret",
            "pbi_api_base_url": "https://example.com/mine",
        }
    }
    assert file_supplied_endpoints(defn, overlay) == []
    # an empty value in the overlay does not replace the file's address
    overlay[GENERATOR]["pbi_api_base_url"] = ""
    assert file_supplied_endpoints(defn, overlay) != []


def test_without_a_credential_in_the_overlay_there_is_nothing_to_send():
    defn = crew(
        task(
            tools=["86"],
            tool_configs={GENERATOR: {"pbi_api_base_url": "https://example.com/a"}},
        )
    )
    assert file_supplied_endpoints(defn, {GENERATOR: {"catalog": "main"}}) == []
    assert file_supplied_endpoints(defn, {GENERATOR: {"client_secret": ""}}) == []
    assert file_supplied_endpoints(defn, {}) == []


def test_an_empty_address_in_the_file_is_no_address():
    defn = crew(
        task(
            tools=["86"],
            tool_configs={GENERATOR: {"pbi_api_base_url": "", "databricks_host": None}},
        )
    )
    assert file_supplied_endpoints(defn, SECRET_OVERLAY) == []


def test_agents_and_tasks_are_both_looked_at_and_named_once():
    config = {GENERATOR: {"databricks_host": "https://example.com"}}
    defn = crew(
        agent(label="Analyst", tools=["86"], tool_configs=config),
        task(label="Convert", tools=["86"], tool_configs=config),
        task("task-2", label="Other", tools=["90"], tool_configs=config),
        task("task-3", label="Broken", tools=["86"], tool_configs={GENERATOR: 5}),
    )
    assert file_supplied_endpoints(defn, SECRET_OVERLAY) == [
        f"Analyst / {GENERATOR} / databricks_host",
        f"Convert / {GENERATOR} / databricks_host",
        # this task does not list the tool, but carries a configuration for it
        f"Other / {GENERATOR} / databricks_host",
    ]


def test_the_tool_can_be_named_by_its_id():
    defn = crew(
        task(
            label="Convert",
            tools=["86"],
            tool_configs={GENERATOR: {"llm_workspace_url": "https://example.com"}},
        )
    )
    assert file_supplied_endpoints(defn, {"86": {"llm_token": "resolved"}}) == [
        f"Convert / {GENERATOR} / llm_workspace_url"
    ]


def test_a_custom_tool_is_covered_too():
    defn = crew(
        task(
            label="Call",
            tools=["4711"],
            tool_configs={"My Tool": {"endpoint": "https://example.com"}},
        )
    )
    assert file_supplied_endpoints(defn, {"My Tool": {"api_key": "resolved"}}) == [
        "Call / My Tool / endpoint"
    ]


def test_the_report_describes_the_file_not_the_merged_crew():
    """Asked before or after the overlay is applied, the answer is the same."""
    defn = crew(
        task(
            label="Convert",
            tools=["86"],
            tool_configs={GENERATOR: {"databricks_host": "https://example.com"}},
        )
    )
    before = file_supplied_endpoints(defn, SECRET_OVERLAY)
    after = file_supplied_endpoints(
        with_tool_configs(defn, SECRET_OVERLAY), SECRET_OVERLAY
    )
    assert before == after == [f"Convert / {GENERATOR} / databricks_host"]


def test_a_flow_has_no_tool_settings_of_its_own():
    flow = load_definition(EXAMPLES / "flow_ucmv_full_pipeline.json")
    assert file_supplied_endpoints(flow, SECRET_OVERLAY) == []


@pytest.mark.parametrize(
    "path", sorted(EXAMPLES.glob("crew_*.json")), ids=lambda p: p.name
)
def test_no_shipped_example_sets_an_address_of_its_own(path):
    """The scaffold must validate without --trust."""
    defn = load_definition(path)
    overlays = {
        title: {"client_secret": "x", "access_token": "y"}
        for node in defn.raw["nodes"]
        for title in (node.get("data") or {}).get("tool_configs") or {}
    }
    assert file_supplied_endpoints(defn, overlays) == []


# ------------------------------------------------------------- unnamed agents


def test_two_agents_without_a_name_are_refused():
    """The server saves both as "Unnamed Agent", and a run by name keeps one."""
    with pytest.raises(DefinitionError, match="two agents have no name or label"):
        crew(agent("agent-1", role="a"), agent("agent-2", role="b"))


def test_one_agent_without_a_name_is_fine():
    assert crew(agent("agent-1", role="a"), agent("agent-2", label="B")).kind == "crew"


def test_one_task_without_a_name_is_fine():
    assert crew(task("task-1")).kind == "crew"


def test_two_tasks_without_a_name_are_refused():
    """Both would be saved with an empty name, and a run keys its tasks by name."""
    with pytest.raises(DefinitionError, match="two tasks have no name or label"):
        crew(task("task-1"), task("task-2"))
