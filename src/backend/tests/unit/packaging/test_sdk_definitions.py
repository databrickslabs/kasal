"""Crew and flow definitions, checked against the example files the docs ship."""

import copy
import json
from pathlib import Path

import pytest

from kasal.sdk.definitions import (
    TOOL_OPTIONS,
    TOOL_TITLES,
    Definition,
    DefinitionError,
    definition_from_dict,
    flow_gates,
    input_names,
    load_definition,
    nearest_tool_title,
    placeholders,
    referenced_crew_ids,
    required_tool_ids,
    unknown_options,
    unknown_tool_titles,
    unverified_tool_titles,
    uses_code_execution,
    with_tool_configs,
)

EXAMPLES = Path(__file__).resolve().parents[5] / "src" / "docs" / "examples"
CREW_FILES = sorted(EXAMPLES.glob("crew_*.json"))
FLOW_FILES = sorted(EXAMPLES.glob("flow_*.json"))
CONFIG_GENERATOR = EXAMPLES / "crew_ucmv_pipeline_config_generator.json"
UCMV_GENERATOR = EXAMPLES / "crew_uc_metric_view_generator.json"
DEPLOYER = EXAMPLES / "crew_metric_view_deployer.json"
THREE_STEP = EXAMPLES / "crew_ucmv_deploy_genie_space_pipeline.json"
FULL_FLOW = EXAMPLES / "flow_ucmv_full_pipeline.json"


def crew(*nodes: dict, name: str = "Crew", **extra) -> Definition:
    return definition_from_dict({"name": name, "nodes": list(nodes), **extra})


def task(node_id: str = "task-1", **data) -> dict:
    return {"id": node_id, "type": "taskNode", "data": data}


def agent(node_id: str = "agent-1", **data) -> dict:
    return {"id": node_id, "type": "agentNode", "data": data}


def node_configs(defn: Definition, node_type: str) -> list[dict]:
    return [
        node["data"].get("tool_configs") or {}
        for node in defn.raw["nodes"]
        if node["type"] == node_type
    ]


def task_configs(defn: Definition) -> list[dict]:
    return node_configs(defn, "taskNode")


def agent_configs(defn: Definition) -> list[dict]:
    return node_configs(defn, "agentNode")


# -- the example files -----------------------------------------------------


def test_the_examples_are_there():
    assert len(CREW_FILES) >= 10
    assert len(FLOW_FILES) >= 3


@pytest.mark.parametrize("path", CREW_FILES, ids=lambda p: p.name)
def test_every_example_crew_loads_as_a_crew(path):
    defn = load_definition(path)

    assert defn.kind == "crew"
    assert defn.path == path
    assert defn.name == json.loads(path.read_text(encoding="utf-8"))["name"]
    assert referenced_crew_ids(defn) == []
    assert flow_gates(defn) == 0
    # Every tool an example crew uses is one this package knows by title.
    assert required_tool_ids(defn)
    assert set(required_tool_ids(defn)) <= set(TOOL_TITLES)


@pytest.mark.parametrize("path", FLOW_FILES, ids=lambda p: p.name)
def test_every_example_flow_loads_as_a_flow(path):
    defn = load_definition(path)

    assert defn.kind == "flow"
    assert len(referenced_crew_ids(defn)) >= 3
    assert required_tool_ids(defn) == []
    assert placeholders(defn) == []
    assert input_names(defn) == []


@pytest.mark.parametrize(
    "name",
    ["genie_space_config_example_iom004.json", "pbi_report_references_pe002_demo.json"],
)
def test_reference_data_files_are_not_definitions(name):
    with pytest.raises(DefinitionError):
        load_definition(EXAMPLES / name)


def test_config_generator_example():
    defn = load_definition(CONFIG_GENERATOR)

    assert required_tool_ids(defn) == ["90"]
    label = "Generate Pipeline Config from PBI APIs"
    assert placeholders(defn) == [
        f"{label} / Pipeline Config Generator / {key}"
        for key in (
            "tenant_id",
            "client_id",
            "client_secret",
            "admin_client_id",
            "admin_client_secret",
        )
    ]


def test_metric_view_generator_example_asks_for_no_databricks_token():
    # The generator's translation model is called with the run's own Databricks
    # sign-in, so the example carries neither a workspace URL nor a token for it.
    defn = load_definition(UCMV_GENERATOR)
    label = "Generate UC Metric Views"

    assert placeholders(defn) == [
        f"{label} / UC Metric View Generator / {key}"
        for key in ("tenant_id", "client_id", "client_secret")
    ]


def test_full_flow_example():
    defn = load_definition(FULL_FLOW)

    assert referenced_crew_ids(defn) == [
        "d294f4ef-8666-4f97-afbe-8b665f71b527",
        "3a7c247d-5412-4902-9453-c3fe6afa6823",
        "76ccfc9c-7afa-4cc0-b7c6-26cfad608491",
        # A Genie space reads only views that exist: the flow deploys them first.
        "metric-view-deployer-crew",
        "genie-space-gen-crew-001",
    ]
    assert flow_gates(defn) == 2


def test_overlay_fills_the_config_generator_placeholders():
    defn = load_definition(CONFIG_GENERATOR)
    before = copy.deepcopy(defn.raw)
    overlay = {
        "Pipeline Config Generator": {
            "tenant_id": "t",
            "client_id": "c",
            "client_secret": "s",
            "admin_client_id": "ac",
            "admin_client_secret": "as",
            "catalog": "dev",
        }
    }

    filled = with_tool_configs(defn, overlay)

    assert defn.raw == before  # the original is not touched
    assert filled.raw is not defn.raw
    assert (filled.kind, filled.name, filled.path) == (defn.kind, defn.name, defn.path)
    assert placeholders(filled) == []
    (config,) = task_configs(filled)
    merged = config["Pipeline Config Generator"]
    assert merged["catalog"] == "dev"
    assert merged["client_secret"] == "s"
    # Keys the overlay does not name are kept.
    original = task_configs(defn)[0]["Pipeline Config Generator"]
    assert merged["workspace_id"] == original["workspace_id"]
    assert merged["dataset_id"] == original["dataset_id"]
    assert unknown_tool_titles(defn, overlay) == []


def test_overlay_reaches_a_task_that_lists_the_tool_but_has_no_config_yet():
    defn = load_definition(DEPLOYER)
    assert task_configs(defn) == [{}]

    filled = with_tool_configs(defn, {"Metric View Deployer": {"dry_run": True}})

    assert task_configs(filled) == [{"Metric View Deployer": {"dry_run": True}}]


def test_overlay_goes_only_to_the_tasks_of_that_tool():
    defn = load_definition(THREE_STEP)
    overlay = {
        "Metric View Deployer": {"warehouse_id": "w"},
        "Genie Space Generator": {"space_title": "Sales"},
    }

    filled = with_tool_configs(defn, overlay)

    expected = [
        {},
        {"Metric View Deployer": {"warehouse_id": "w"}},
        {"Genie Space Generator": {"space_title": "Sales"}},
    ]
    assert task_configs(filled) == expected
    # The agent that lists the tool gets the same settings: an import sends the
    # agents' configuration too, and the server reads whichever the tool runs on.
    assert agent_configs(filled) == expected
    assert unknown_tool_titles(defn, overlay) == []


def test_a_known_tool_the_crew_does_not_use_is_reported_and_changes_nothing():
    defn = load_definition(CONFIG_GENERATOR)
    overlay = {"Metric View Deployer": {"dry_run": True}, "88": {"dry_run": True}}

    assert unknown_tool_titles(defn, overlay) == ["Metric View Deployer", "88"]
    assert unverified_tool_titles(defn, overlay) == []
    assert with_tool_configs(defn, overlay).raw == defn.raw


def test_a_title_this_copy_does_not_know_is_unverified_not_unknown():
    """A custom tool is a legitimate thing to configure: a warning at most."""
    defn = load_definition(CONFIG_GENERATOR)
    overlay = {"Pipeline Config Generater": {"catalog": "dev"}, "My Tool": {"a": 1}}

    assert unknown_tool_titles(defn, overlay) == []
    assert unverified_tool_titles(defn, overlay) == [
        "Pipeline Config Generater",
        "My Tool",
    ]
    # No task of this crew lists a tool outside the known ones: nothing to write to.
    assert with_tool_configs(defn, overlay).raw == defn.raw
    assert (
        nearest_tool_title("Pipeline Config Generater") == "Pipeline Config Generator"
    )
    assert nearest_tool_title("My Tool") is None


def test_a_custom_tool_is_configured_by_title_or_by_id():
    defn = crew(
        agent(label="Analyst", tools=["500"]),
        task("task-1", label="Extract", tools=["500", "90"]),
        task("task-2", label="Deploy", tools=["88"]),
    )

    by_title = with_tool_configs(defn, {"My Tool": {"a": 1}})
    by_id = with_tool_configs(defn, {"500": {"a": 1}})

    # By title the tool cannot be matched to an id, so every node that lists a
    # tool outside the known ones gets it; a node without that tool never reads it.
    assert agent_configs(by_title) == [{"My Tool": {"a": 1}}]
    assert task_configs(by_title) == [{"My Tool": {"a": 1}}, {}]
    assert unverified_tool_titles(defn, {"My Tool": {"a": 1}}) == ["My Tool"]
    # By id there is no doubt.
    assert agent_configs(by_id) == [{"500": {"a": 1}}]
    assert task_configs(by_id) == [{"500": {"a": 1}}, {}]
    assert unverified_tool_titles(defn, {"500": {"a": 1}}) == []
    assert unknown_tool_titles(defn, {"500": {"a": 1}, "My Tool": {}}) == []
    assert unverified_tool_titles(defn, {"501": {"a": 1}}) == ["501"]


def test_a_known_tool_named_by_id_is_written_under_its_title():
    """The server prefers an id entry; under the title it merges with the file's."""
    defn = load_definition(CONFIG_GENERATOR)
    original = task_configs(defn)[0]["Pipeline Config Generator"]

    filled = with_tool_configs(defn, {"90": {"catalog": "dev"}})

    (config,) = task_configs(filled)
    assert list(config) == ["Pipeline Config Generator"]
    assert config["Pipeline Config Generator"] == {**original, "catalog": "dev"}
    assert unknown_tool_titles(defn, {"90": {"catalog": "dev"}}) == []


def test_tool_configs_on_a_flow_are_refused():
    flow = load_definition(FULL_FLOW)

    with pytest.raises(DefinitionError, match="is a flow"):
        with_tool_configs(flow, {"UC Metric View Generator": {}})
    with pytest.raises(DefinitionError, match="is a flow"):
        unknown_tool_titles(flow, {"UC Metric View Generator": {}})
    with pytest.raises(DefinitionError, match="is a flow"):
        unverified_tool_titles(flow, {"My Tool": {}})


# -- option names ----------------------------------------------------------


def test_every_known_tool_has_its_options():
    assert set(TOOL_OPTIONS) == set(TOOL_TITLES.values())
    assert all("result_as_answer" in options for options in TOOL_OPTIONS.values())
    assert {"dry_run", "warehouse_id", "yaml_specs_json"} <= TOOL_OPTIONS[
        "Metric View Deployer"
    ]
    assert {"config_json", "client_secret"} <= TOOL_OPTIONS["UC Metric View Generator"]


def test_a_misspelt_option_is_reported_with_the_one_that_was_meant():
    """`dryrun: true` would be ignored and the deployer would deploy for real."""
    defn = load_definition(DEPLOYER)
    overlay = {
        "Metric View Deployer": {
            "dryrun": True,
            "dry-run": True,
            "dry_run": True,
            "warehouse": "w",
            "zzz": 1,
        },
        "88": {"catalogue": "main"},
    }

    assert unknown_options(defn, overlay) == [
        "Metric View Deployer: 'dryrun' is not an option of this tool "
        "(did you mean 'dry_run'?)",
        "Metric View Deployer: 'dry-run' is not an option of this tool "
        "(did you mean 'dry_run'?)",
        "Metric View Deployer: 'warehouse' is not an option of this tool "
        "(did you mean 'warehouse_id'?)",
        "Metric View Deployer: 'zzz' is not an option of this tool",
        "Metric View Deployer: 'catalogue' is not an option of this tool "
        "(did you mean 'catalog'?)",
    ]


def test_options_of_tools_this_copy_does_not_know_are_not_judged():
    defn = crew(task(tools=["500"]))

    assert unknown_options(defn, {"My Tool": {"anything": 1}, "500": {"x": 1}}) == []
    assert unknown_options(defn, {}) == []


def test_an_option_is_not_valid_because_the_definition_file_sets_it():
    """The file is not where a tool's options are decided: it may be someone else's."""
    defn = crew(
        task(tools=["88"], tool_configs={"Metric View Deployer": {"new_switch": 1}}),
        task(
            "task-2",
            label="Other",
            tools=["88"],
            tool_configs={"Metric View Deployer": 5},
        ),
    )
    overlay = {"Metric View Deployer": {"new_switch": 2, "dry_run": True}}

    assert unknown_options(defn, overlay) == [
        "Metric View Deployer: 'new_switch' is not an option of this tool"
    ]


def test_a_tool_this_copy_does_not_know_is_not_judged():
    defn = crew(task(tools=["4711"], tool_configs={"My Tool": {"a": 1}}))

    assert unknown_options(defn, {"My Tool": {"anything": 1}, "4711": {"x": 1}}) == []


def test_unknown_options_also_checks_the_crews_of_a_flow_run():
    """A flow's overlay is applied to its crews; the option check needs no crew."""
    flow = load_definition(FULL_FLOW)

    assert unknown_options(flow, {"Metric View Deployer": {"dryrun": True}}) == [
        "Metric View Deployer: 'dryrun' is not an option of this tool "
        "(did you mean 'dry_run'?)"
    ]


def test_the_scaffold_examples_use_real_options_only():
    for path in CREW_FILES:
        defn = load_definition(path)
        for node in defn.raw["nodes"]:
            for title, config in (node["data"].get("tool_configs") or {}).items():
                assert set(config) <= TOOL_OPTIONS[title], (path.name, title)


# -- code execution --------------------------------------------------------


def test_code_execution_is_seen_on_any_agent():
    assert uses_code_execution(crew(agent(), task())) is False
    assert uses_code_execution(crew(agent(allow_code_execution=False), task())) is False
    assert (
        uses_code_execution(crew(agent(allow_code_execution="true"), task())) is False
    )
    assert (
        uses_code_execution(
            crew(agent(), agent("agent-2", label="B", allow_code_execution=True))
        )
        is True
    )
    assert not any(uses_code_execution(load_definition(path)) for path in CREW_FILES)
    assert uses_code_execution(load_definition(FULL_FLOW)) is False


# -- duplicate names -------------------------------------------------------


def test_two_tasks_with_one_label_are_refused():
    with pytest.raises(DefinitionError) as raised:
        crew(
            agent(label="Analyst"),
            task("task-1", label="Extract"),
            task("task-2", label=" Extract "),
        )

    assert "two tasks are called 'Extract'" in str(raised.value)
    assert "give each its own label" in str(raised.value)


def test_two_agents_with_one_name_are_refused(tmp_path):
    raw = {
        "name": "Crew",
        "nodes": [
            # An agent is saved under `name`, falling back to `label`.
            agent("agent-1", name="Analyst", label="First"),
            agent("agent-2", label="Analyst"),
            task(label="Extract"),
        ],
    }
    path = tmp_path / "crew.json"
    path.write_text(json.dumps(raw), encoding="utf-8")

    with pytest.raises(DefinitionError) as raised:
        load_definition(path)

    assert "two agents are called 'Analyst'" in str(raised.value)
    assert str(path) in str(raised.value)


def test_two_tasks_without_a_name_are_one_name_and_refused():
    with pytest.raises(DefinitionError, match="two tasks have no name or label"):
        crew(task("task-1"), task("task-2"))


def test_names_are_compared_per_kind_and_unnamed_nodes_are_left_alone():
    defn = crew(
        agent("agent-1", label="Extract"),
        task("task-1", label="Extract"),  # an agent and a task may share a label
        task("task-2"),  # one task without a label is fine
        # A task is saved under `label`, so two that differ there do not collide.
        task("task-4", label="Deploy", name="same"),
        task("task-5", label="Validate", name="same"),
    )

    assert defn.kind == "crew"


def test_duplicate_crew_labels_in_a_flow_are_not_this_rule():
    flow = definition_from_dict(
        {
            "name": "Flow",
            "nodes": [
                {
                    "id": "a",
                    "type": "crewNode",
                    "data": {"label": "Same", "crewId": "1"},
                },
                {
                    "id": "b",
                    "type": "crewNode",
                    "data": {"label": "Same", "crewId": "2"},
                },
            ],
        }
    )

    assert flow.kind == "flow"


# -- loading ---------------------------------------------------------------


def test_load_reports_a_missing_file(tmp_path):
    with pytest.raises(DefinitionError, match="cannot be read"):
        load_definition(tmp_path / "absent.json")


@pytest.mark.parametrize("content", [b"{not json", b"\xff\xfe\x00"])
def test_load_reports_invalid_json_without_quoting_it(tmp_path, content):
    path = tmp_path / "crew.json"
    path.write_bytes(content)

    with pytest.raises(DefinitionError, match="is not valid JSON") as raised:
        load_definition(path)
    assert "not json" not in str(raised.value)


@pytest.mark.parametrize(
    ("raw", "fragment"),
    [
        ([], "no 'nodes' list"),
        ({"name": "x"}, "no 'nodes' list"),
        ({"name": "x", "nodes": {}}, "no 'nodes' list"),
        ({"name": "x", "nodes": []}, "no agent, task or crew nodes"),
        ({"name": "x", "nodes": ["text", {"type": "noteNode"}]}, "no agent, task"),
        (
            {"name": "x", "nodes": [{"type": "crewNode"}, {"type": "taskNode"}]},
            "mixes crew nodes",
        ),
        ({"nodes": [{"type": "taskNode"}]}, "has no 'name'"),
        ({"name": "  ", "nodes": [{"type": "taskNode"}]}, "has no 'name'"),
        ({"name": 5, "nodes": [{"type": "taskNode"}]}, "has no 'name'"),
    ],
)
def test_definition_from_dict_rejects(raw, fragment):
    with pytest.raises(DefinitionError, match=fragment):
        definition_from_dict(raw)


def test_file_name_stands_in_for_a_missing_name(tmp_path):
    path = tmp_path / "my_crew.json"
    path.write_text(json.dumps({"nodes": [task()]}), encoding="utf-8")

    assert load_definition(path).name == "my_crew"


def test_name_is_trimmed():
    assert crew(task(), name="  Sales  ").name == "Sales"


@pytest.mark.parametrize(
    "raw",
    [
        {"name": "f", "nodes": [{"type": "crewNode", "data": {"crewId": "c"}}]},
        {"name": "f", "nodes": [], "flow_config": {}},
        {"name": "f", "nodes": [], "flowConfig": {}},
    ],
)
def test_flow_detection(raw):
    assert definition_from_dict(raw).kind == "flow"


# -- questions about a definition ------------------------------------------


def test_required_tool_ids_are_strings_once_in_file_order():
    defn = crew(
        agent(tools=[90, "86"]),
        task("task-1", label="One", tools=["86", 88]),
        task("task-2", label="Two", tools="90"),
        task("task-3", label="Three"),
        {"id": "task-4", "type": "taskNode", "data": {"label": "Four"}},
        {"id": "task-5", "type": "taskNode", "data": "broken"},
    )

    assert required_tool_ids(defn) == ["90", "86", "88"]


def test_placeholders_look_into_nested_values_and_name_the_task():
    defn = crew(
        task(
            "task-1",
            label="Extract",
            tool_configs={
                "Tool A": {
                    "url": "https://<YOUR_WORKSPACE>/serving",
                    "ok": "main",
                    "nested": {"deep": ["<YOUR_TOKEN>", 5]},
                    "lower": "<not a placeholder>",
                    "count": 3,
                }
            },
        ),
        task("task-2", name="Deploy", tool_configs={"Tool B": {"k": "<X1_Y>"}}),
        task(
            "task-3",
            label="Three",
            tool_configs={"Tool C": {"k": "<A>"}, "Tool D": "broken"},
        ),
        task("task-4", tool_configs="broken"),
        agent(tool_configs={"Tool A": {"token": "<YOUR_TOKEN>"}}),
    )

    # Agents first, then tasks: an import sends both, so both are checked.
    assert placeholders(defn) == [
        "agent-1 / Tool A / token",
        "Extract / Tool A / url",
        "Extract / Tool A / nested.deep",
        "Deploy / Tool B / k",
        "Three / Tool C / k",
    ]


def test_an_overlay_clears_a_placeholder_on_the_agent_too():
    defn = crew(
        agent(
            label="Analyst",
            tools=["90"],
            tool_configs={
                "Pipeline Config Generator": {"client_secret": "<YOUR_SECRET>"}
            },
        ),
        task(label="Extract", tools=["90"]),
    )
    assert placeholders(defn) == ["Analyst / Pipeline Config Generator / client_secret"]

    filled = with_tool_configs(
        defn, {"Pipeline Config Generator": {"client_secret": "resolved"}}
    )

    assert placeholders(filled) == []
    assert agent_configs(filled) == task_configs(filled)


def test_placeholders_fall_back_to_a_generic_label():
    defn = crew(
        {"type": "taskNode", "data": {"tool_configs": {"T": {"k": "<A>"}}}},
        {"type": "agentNode", "data": {"tool_configs": {"T": {"k": "<A>"}}}},
    )

    assert placeholders(defn) == ["agent / T / k", "task / T / k"]


def test_input_names_find_identifiers_only():
    defn = crew(
        agent(
            role="Analyst for {region}",
            goal="Explain {topic} and {topic}",
            backstory='Returns {"key": "value"} and {{literal}} and {not valid}',
            label="{ignored_field}",
        ),
        task(
            description="Summarise {report_name} for {region}; {1x} {} { spaced }",
            expected_output="A table with {_columns}",
            name="{ignored_too}",
        ),
        task("task-2", description=None),
    )

    assert input_names(defn) == [
        "region",
        "topic",
        "report_name",
        "_columns",
    ]


def test_referenced_crew_ids_skip_empty_and_repeat_once():
    flow = definition_from_dict(
        {
            "name": "f",
            "nodes": [
                {"type": "crewNode", "data": {"crewId": "a"}},
                {"type": "crewNode", "data": {"crewId": 7}},
                {"type": "crewNode", "data": {"crewId": "a"}},
                {"type": "crewNode", "data": {"crewId": ""}},
                {"type": "crewNode"},
            ],
        }
    )

    assert referenced_crew_ids(flow) == ["a", "7"]


def test_flow_gates_count_only_enabled_gates():
    flow = definition_from_dict(
        {
            "name": "f",
            "nodes": [{"type": "crewNode", "data": {"crewId": "a"}}],
            "edges": [
                {"data": {"hitl": {"enabled": True}}},
                {"data": {"hitl": {"enabled": False}}},
                {"data": {"hitl": {"enabled": "true"}}},
                {"data": {"hitl": "yes"}},
                {"data": {}},
                {"data": None},
                {},
                "broken",
            ],
        }
    )

    assert flow_gates(flow) == 1
    assert (
        flow_gates(definition_from_dict({"name": "f", "nodes": [], "flow_config": {}}))
        == 0
    )


# -- overlays on hand-built crews ------------------------------------------


def test_overlay_uses_a_title_a_task_already_configures_even_if_unknown():
    defn = crew(task(tools=["500"], tool_configs={"Custom Tool": {"a": 1, "b": 2}}))
    overlay = {"Custom Tool": {"b": 3, "c": {"deep": [1]}}}

    filled = with_tool_configs(defn, overlay)

    assert task_configs(filled) == [
        {"Custom Tool": {"a": 1, "b": 3, "c": {"deep": [1]}}}
    ]
    assert unknown_tool_titles(defn, overlay) == []
    # The overlay's nested values are copied, not shared.
    overlay["Custom Tool"]["c"]["deep"].append(2)
    assert task_configs(filled)[0]["Custom Tool"]["c"] == {"deep": [1]}


def test_overlay_creates_data_and_replaces_broken_configs():
    defn = crew(
        task("task-1", label="One", tools=[90], tool_configs="broken"),
        task(
            "task-2",
            label="Two",
            tools=["90"],
            tool_configs={"Pipeline Config Generator": "broken"},
        ),
        task("task-3", label="Three", tools=["86"]),
    )

    filled = with_tool_configs(defn, {"Pipeline Config Generator": {"catalog": "dev"}})

    assert task_configs(filled) == [
        {"Pipeline Config Generator": {"catalog": "dev"}},
        {"Pipeline Config Generator": {"catalog": "dev"}},
        {},
    ]


def test_empty_overlays_return_an_equal_copy():
    defn = load_definition(CONFIG_GENERATOR)

    filled = with_tool_configs(defn, {})

    assert filled.raw == defn.raw
    assert filled.raw is not defn.raw
    assert unknown_tool_titles(defn, {}) == []


# ------------------------------------------------ a file nested too deeply


def test_a_definition_nested_past_the_limit_is_a_definition_error(tmp_path):
    path = tmp_path / "deep.json"
    path.write_text('{"name": "Deep", "nodes": [' + "[" * 150 + "]" * 150 + "]}")

    with pytest.raises(DefinitionError, match="nested too deeply"):
        load_definition(path)


def test_a_definition_past_the_python_recursion_limit_is_a_definition_error(tmp_path):
    path = tmp_path / "deeper.json"
    path.write_text('{"name": "Deeper", "nodes": [' + "[" * 5000 + "]" * 5000 + "]}")

    with pytest.raises(DefinitionError, match="nested too deeply"):
        load_definition(path)
