"""Importing crew and flow files, against a fake server as strict as the real one."""

import asyncio
import copy
import json
from pathlib import Path
from typing import Any

import httpx
import pytest

from kasal.sdk.client import ImportedCrew, KasalClient
from kasal.sdk.definitions import Definition, DefinitionError, load_definition
from kasal.sdk.errors import ExistsError, KasalError
from kasal.sdk.flow_imports import _repointed
from kasal.sdk.imports import _agent_body, _task_body
from tests.unit.packaging.fake_kasal import FakeKasal

EXAMPLES = Path(__file__).resolve().parents[5] / "src" / "docs" / "examples"
CONFIG_CREW = EXAMPLES / "crew_ucmv_pipeline_config_generator.json"
GENERATOR_CREW = EXAMPLES / "crew_uc_metric_view_generator.json"
VALIDATOR_CREW = EXAMPLES / "crew_ucmv_quality_validator.json"
GENIE_CREW = EXAMPLES / "crew_genie_space_generator.json"
DEPLOYER_CREW = EXAMPLES / "crew_metric_view_deployer.json"
PIPELINE_CREW = EXAMPLES / "crew_ucmv_deploy_genie_space_pipeline.json"
FULL_FLOW = EXAMPLES / "flow_ucmv_full_pipeline.json"
VALIDATION_FLOW = EXAMPLES / "flow_ucmv_plus_validation.json"
DASHBOARD_FLOW = EXAMPLES / "flow_pbi_to_dashboard_pipeline.json"
FLOW_CREWS = {
    FULL_FLOW: [CONFIG_CREW, GENERATOR_CREW, VALIDATOR_CREW, DEPLOYER_CREW, GENIE_CREW],
    VALIDATION_FLOW: [CONFIG_CREW, GENERATOR_CREW, VALIDATOR_CREW],
    DASHBOARD_FLOW: [
        EXAMPLES / "crew_pbi_report_references.json",
        EXAMPLES / "crew_pbi_visual_ucmv_mapper.json",
        EXAMPLES / "crew_databricks_dashboard_creator.json",
    ],
}


@pytest.fixture
def server() -> FakeKasal:
    return FakeKasal()


@pytest.fixture
async def client(server: FakeKasal):
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(server.handler), base_url="https://example.com"
    ) as http:
        yield KasalClient(http)


def _node(node_id: str, kind: str, label: str, **data: Any) -> dict:
    return {
        "id": node_id,
        "type": kind,
        "position": {"x": 0, "y": 0},
        "data": {"label": label, **data},
    }


def _agent(node_id: str, label: str, **data: Any) -> dict:
    return _node(node_id, "agentNode", label, role="r", goal="g", backstory="b", **data)


def _task(node_id: str, label: str, **data: Any) -> dict:
    return _node(
        node_id, "taskNode", label, description="d", expected_output="e", **data
    )


def _edge(source: str, target: str) -> dict:
    return {"id": f"{source}>{target}", "source": source, "target": target}


def _crew(name: str, nodes: list[dict], edges: list[dict], **top: Any) -> Definition:
    return Definition(
        kind="crew",
        name=name,
        path=None,
        raw={"id": f"file-{name}", "name": name, "nodes": nodes, "edges": edges, **top},
    )


def _two_step(name: str = "Two steps") -> Definition:
    """Writer drafts, reviewer reviews the draft."""
    return _crew(
        name,
        [
            _agent("agent-w", "Writer"),
            _agent("agent-r", "Reviewer"),
            _task("task-draft", "Draft"),
            _task("task-review", "Review"),
        ],
        [
            _edge("agent-w", "task-draft"),
            _edge("agent-r", "task-review"),
            _edge("task-draft", "task-review"),
        ],
    )


def _by_name(rows: dict[str, dict]) -> dict[str, dict]:
    return {row["name"]: row for row in rows.values()}


def _strings(value: Any) -> list[str]:
    if isinstance(value, str):
        return [value]
    if isinstance(value, list):
        return [s for item in value for s in _strings(item)]
    if isinstance(value, dict):
        return [s for item in value.values() for s in _strings(item)]
    return []


# ------------------------------------------------------------------ crew import


async def test_import_crew_creates_rows_and_repoints_the_canvas(client, server):
    defn = load_definition(CONFIG_CREW)
    imported = await client.import_crew(defn)

    (agent_id,) = server.agents
    (task_id,) = server.tasks
    crew = server.crews[imported.crew_id]
    assert crew["agent_ids"] == [agent_id] and crew["task_ids"] == [task_id]
    assert {n["id"] for n in crew["nodes"]} == {f"agent-{agent_id}", f"task-{task_id}"}
    task_node = next(n for n in crew["nodes"] if n["type"] == "taskNode")
    assert task_node["data"]["taskId"] == task_id
    assert crew["edges"][0]["source"] == f"agent-{agent_id}"
    assert crew["edges"][0]["target"] == f"task-{task_id}"

    # the task runs on the agent its edge comes from, and carries its tool configuration
    assert server.tasks[task_id]["agent_id"] == agent_id
    assert "Pipeline Config Generator" in server.tasks[task_id]["tool_configs"]
    assert server.tasks[task_id]["tools"] == ["90"]

    # every way the file named the rows resolves to the new ones
    old_task = defn.raw["task_ids"][0]
    assert imported.task_ids[old_task] == task_id
    assert imported.task_ids[f"task-{old_task}"] == task_id
    assert imported.agent_ids[defn.raw["agent_ids"][0]] == agent_id
    assert imported.source_id == defn.raw["id"]
    assert imported.task_names[server.tasks[task_id]["name"]] == task_id


async def test_import_crew_saves_a_new_crew_without_overwrite(client, server):
    await client.import_crew(_two_step())
    crew_posts = [
        q for path, q in server.queries if path == "/crews" and "overwrite" in q
    ]
    assert crew_posts == []


async def test_import_crew_passes_the_crew_settings_of_the_file(client, server):
    defn = _two_step()
    defn.raw.update(
        process="hierarchical", manager_llm="some-model", reasoning=True, planning=True
    )
    imported = await client.import_crew(defn)
    crew = server.crews[imported.crew_id]
    assert crew["process"] == "hierarchical" and crew["manager_llm"] == "some-model"
    assert crew["reasoning"] is True
    assert "planning" not in crew  # no such crew setting on the server


def test_agent_row_holds_what_the_file_sets_and_nothing_else():
    body = _agent_body(
        {
            "label": "Writer",
            "role": "r",
            "goal": "g",
            "backstory": "b",
            "llm": None,
            "max_iter": None,
            "max_execution_time": None,
            "memory": None,
            "max_retry_limit": None,
            "code_execution_mode": None,
            "function_calling_llm": "",
            "tools": [86, "90"],
        }
    )
    assert body == {
        "name": "Writer",
        "role": "r",
        "goal": "g",
        "backstory": "b",
        "tools": ["86", "90"],
    }


def test_agent_row_carries_every_setting_the_file_does_set():
    body = _agent_body(
        {
            "label": "Writer",
            "role": "r",
            "goal": "g",
            "backstory": "b",
            "llm": "some-model",
            "max_execution_time": 7200,
            "verbose": False,
            "temperature": 20,
            "reasoning_effort": "low",
            "thinking_budget_tokens": 2048,
            "execution_effort": {"level": "high"},
            "inject_date": False,
            "date_format": "%Y",
            "skills": ["sql"],
            "tool_configs": {"Tool": {"k": "v"}},
            "max_tokens": 2000,
        }
    )
    assert body["max_execution_time"] == 7200
    assert body["verbose"] is False and body["inject_date"] is False
    assert body["temperature"] == 20 and body["reasoning_effort"] == "low"
    assert body["thinking_budget_tokens"] == 2048
    assert body["execution_effort"] == {"level": "high"}
    assert body["date_format"] == "%Y" and body["skills"] == ["sql"]
    assert body["tool_configs"] == {"Tool": {"k": "v"}}
    assert "max_tokens" not in body  # see AGENT_FIELDS_NOT_SENT


def test_task_row_holds_what_the_file_sets_and_nothing_else():
    body = _task_body(
        {"label": "Draft", "description": "d", "expected_output": "e"}, None
    )
    assert body == {
        "name": "Draft",
        "description": "d",
        "expected_output": "e",
        "tools": [],
        "config": {},
    }


def test_task_row_carries_guardrails_outputs_and_callbacks():
    body = _task_body(
        {
            "label": "Draft",
            "description": "d",
            "expected_output": "e",
            "tools": [90],
            "tool_configs": {"Pipeline Config Generator": {"catalog": "main"}},
            "async_execution": True,
            "converter_cls": "Conv",
            "llm_guardrail": {"description": "must be JSON"},
            "config": {
                "output_json": "Model",
                "callback_config": {"a": 1},
                "guardrail_max_retries": 4,
                "markdown": "true",
                "condition": {"type": "is_data_missing"},
                "max_retries": 3,  # a canvas setting the task row does not have
                "timeout": None,
            },
        },
        "agent-row",
    )
    assert body["agent_id"] == "agent-row"
    assert body["async_execution"] is True and body["converter_cls"] == "Conv"
    assert body["markdown"] is True
    assert body["tool_configs"] == {"Pipeline Config Generator": {"catalog": "main"}}
    assert body["config"] == {
        "output_json": "Model",
        "callback_config": {"a": 1},
        "guardrail_max_retries": 4,
        "markdown": True,
        "llm_guardrail": {"description": "must be JSON"},
        "condition": {"type": "is_data_missing"},
    }


async def test_import_crew_sends_an_agents_tool_configuration_with_its_row(
    client, server
):
    defn = _crew(
        "Agent tools",
        [
            _agent("agent-a", "A", tools=["86"], tool_configs={"T": {"k": "v"}}),
            _task("task-t", "T"),
        ],
        [_edge("agent-a", "task-t")],
    )
    await client.import_crew(defn)
    (agent,) = server.agents.values()
    assert agent["tool_configs"] == {"T": {"k": "v"}} and agent["tools"] == ["86"]


async def test_import_crew_writes_task_dependencies_to_the_rows(client, server):
    imported = await client.import_crew(load_definition(PIPELINE_CREW))
    crew = server.crews[imported.crew_id]
    tasks = _by_name(server.tasks)
    generate = tasks["Generate UC Metric Views"]["id"]
    deploy = tasks["Deploy UC Metric Views"]["id"]
    genie = tasks["Deploy Genie Space"]["id"]
    assert tasks["Deploy UC Metric Views"]["context"] == [generate]
    assert tasks["Deploy Genie Space"]["context"] == [deploy]
    assert not tasks["Generate UC Metric Views"].get("context")
    assert crew["task_ids"] == [generate, deploy, genie]


async def test_a_task_listed_before_the_task_it_reads_runs_after_it(client, server):
    # The server runs a saved crew's tasks in the order of task_ids.
    defn = _crew(
        "Out of order",
        [
            _agent("agent-a", "A"),
            _task("task-publish", "Publish"),
            _task("task-review", "Review"),
            _task("task-draft", "Draft"),
            _task("task-notes", "Notes"),
        ],
        [
            _edge("agent-a", "task-publish"),
            _edge("task-review", "task-publish"),
            _edge("task-draft", "task-review"),
        ],
    )
    imported = await client.import_crew(defn)
    names = {row["id"]: row["name"] for row in server.tasks.values()}
    order = [names[t] for t in server.crews[imported.crew_id]["task_ids"]]
    assert order == ["Draft", "Review", "Publish", "Notes"]


async def test_tasks_that_read_each_other_in_a_circle_keep_file_order(client, server):
    defn = _crew(
        "Circle",
        [_agent("agent-a", "A"), _task("task-1", "One"), _task("task-2", "Two")],
        [_edge("task-1", "task-2"), _edge("task-2", "task-1")],
    )
    imported = await client.import_crew(defn)
    names = {row["id"]: row["name"] for row in server.tasks.values()}
    assert [names[t] for t in server.crews[imported.crew_id]["task_ids"]] == [
        "One",
        "Two",
    ]


@pytest.mark.parametrize(
    "nodes, kind",
    [
        ([_agent("agent-1", "Same"), _agent("agent-2", "Same")], "agents"),
        ([_task("task-1", "Same"), _task("task-2", "Same")], "tasks"),
    ],
)
async def test_two_rows_with_one_name_are_refused_before_anything_is_saved(
    client, server, nodes, kind
):
    with pytest.raises(DefinitionError, match=f"{kind} of the crew share a name") as e:
        await client.import_crew(_crew("Duplicates", nodes, []))
    assert "'Same'" in str(e.value)
    assert server.calls == []


async def test_import_crew_needs_a_name(client):
    defn = load_definition(CONFIG_CREW)
    nameless = type(defn)(kind="crew", name="", path=None, raw={**defn.raw, "name": ""})
    with pytest.raises(KasalError, match="no name"):
        await client.import_crew(nameless)


# ------------------------------------------------------------------- re-import


async def test_reimport_updates_the_crew_and_its_rows_in_place(client, server):
    first = await client.import_crew(_two_step())
    agents, tasks = set(server.agents), set(server.tasks)
    crew_before = copy.deepcopy(server.crews[first.crew_id])

    changed = _two_step()
    changed.raw["nodes"][2]["data"]["description"] = "a new description"
    second = await client.import_crew(changed)

    assert second.crew_id == first.crew_id and len(server.crews) == 1
    assert set(server.agents) == agents and set(server.tasks) == tasks
    assert second.task_ids == first.task_ids and second.agent_ids == first.agent_ids
    assert _by_name(server.tasks)["Draft"]["description"] == "a new description"
    assert server.crews[first.crew_id]["task_ids"] == crew_before["task_ids"]
    assert ("POST", "/agents") not in server.calls[-12:]
    assert not any(method == "DELETE" for method, _ in server.calls)
    overwrites = [q for path, q in server.queries if q.get("overwrite") == "true"]
    assert len(overwrites) == 1


async def test_a_saved_flow_still_finds_the_crews_tasks_after_a_reimport(
    client, server
):
    crews = [
        await client.import_crew(load_definition(p)) for p in FLOW_CREWS[FULL_FLOW]
    ]
    flow_id = await client.import_flow(load_definition(FULL_FLOW), crews)

    await client.import_crew(load_definition(GENERATOR_CREW))  # the crew alone, again

    flow = server.flows[flow_id]
    for point in flow["flow_config"]["startingPoints"]:
        assert point["crewId"] in server.crews and point["taskId"] in server.tasks
    for listener in flow["flow_config"]["listeners"]:
        assert listener["crewId"] in server.crews
        assert {t["id"] for t in listener["tasks"]} <= set(server.tasks)
        assert set(listener["listenToTaskIds"]) <= set(server.tasks)


async def test_reimport_clears_what_the_file_no_longer_sets(client, server):
    first = _crew(
        "Clears",
        [
            _agent("agent-a", "A", temperature=20, tool_configs={"T": {"k": "v"}}),
            _task("task-1", "One", tool_configs={"T": {"k": "v"}}),
            _task("task-2", "Two"),
        ],
        [_edge("task-1", "task-2")],
    )
    await client.import_crew(first)
    assert _by_name(server.tasks)["Two"]["context"]

    second = _crew(
        "Clears",
        [_agent("agent-a", "A"), _task("task-1", "One"), _task("task-2", "Two")],
        [],
    )
    await client.import_crew(second)
    agent = _by_name(server.agents)["A"]
    assert agent["temperature"] is None and agent["tool_configs"] == {}
    assert _by_name(server.tasks)["One"]["tool_configs"] == {}
    assert _by_name(server.tasks)["Two"]["context"] == []


async def test_reimport_deletes_a_row_the_file_dropped_and_adds_a_new_one(
    client, server
):
    await client.import_crew(_two_step())
    review = _by_name(server.tasks)["Review"]["id"]
    draft = _by_name(server.tasks)["Draft"]["id"]

    changed = _two_step()
    changed.raw["nodes"][3] = _task("task-review", "Proofread")  # Review is renamed
    imported = await client.import_crew(changed)

    tasks = _by_name(server.tasks)
    assert set(tasks) == {"Draft", "Proofread"}
    assert tasks["Draft"]["id"] == draft and review not in server.tasks
    assert server.crews[imported.crew_id]["task_ids"] == [
        draft,
        tasks["Proofread"]["id"],
    ]


async def test_reimport_keeps_a_dropped_row_that_a_flow_still_names(client, server):
    await client.import_crew(_two_step())
    review = _by_name(server.tasks)["Review"]["id"]
    server.flows["f"] = {
        "id": "f",
        "name": "Someone's flow",
        "flow_config": {"listeners": [{"tasks": [{"id": review}]}]},
    }
    changed = _two_step()
    del changed.raw["nodes"][3]
    changed.raw["edges"] = changed.raw["edges"][:1]
    await client.import_crew(changed)
    assert review in server.tasks


async def test_reimport_keeps_a_dropped_row_another_crew_still_uses(client, server):
    await client.import_crew(_two_step())
    reviewer = _by_name(server.agents)["Reviewer"]["id"]
    server.crews["other"] = {
        "id": "other",
        "name": "Someone else's crew",
        "agent_ids": [reviewer],
        "task_ids": [],
    }
    changed = _two_step()
    del changed.raw["nodes"][1]
    changed.raw["edges"] = [e for e in changed.raw["edges"] if e["source"] != "agent-r"]
    await client.import_crew(changed)
    assert reviewer in server.agents


async def test_reimport_does_not_rewrite_a_row_another_crew_shares(client, server):
    await client.import_crew(_two_step())
    writer = _by_name(server.agents)["Writer"]
    server.crews["other"] = {
        "id": "other",
        "name": "Someone else's crew",
        "agent_ids": [writer["id"]],
        "task_ids": [],
    }
    changed = _two_step()
    changed.raw["nodes"][0]["data"]["goal"] = "a different goal"
    imported = await client.import_crew(changed)

    assert server.agents[writer["id"]]["goal"] == "g"  # the shared row is untouched
    own = [a for a in server.agents.values() if a["goal"] == "a different goal"]
    assert len(own) == 1 and own[0]["id"] in server.crews[imported.crew_id]["agent_ids"]


async def test_reimport_makes_a_new_row_when_the_old_one_is_gone(client, server):
    first = await client.import_crew(_two_step())
    draft = _by_name(server.tasks)["Draft"]["id"]
    del server.tasks[draft]
    second = await client.import_crew(_two_step())
    assert second.crew_id == first.crew_id
    assert set(_by_name(server.tasks)) == {"Draft", "Review"}


# ------------------------------------------------- replacing only when allowed


async def test_an_existing_crew_is_left_alone_when_replacing_is_not_allowed(
    client, server
):
    first = await client.import_crew(_two_step())
    before = (
        copy.deepcopy(server.crews),
        copy.deepcopy(server.agents),
        copy.deepcopy(server.tasks),
    )
    server.calls.clear()

    with pytest.raises(ExistsError) as caught:
        await client.import_crew(_two_step(), replace=False)

    assert caught.value.kind == "crew" and caught.value.name == "Two steps"
    assert caught.value.existing_id == first.crew_id
    assert (server.crews, server.agents, server.tasks) == before
    assert server.calls == [("GET", "/crews")]


async def test_a_new_crew_is_imported_when_replacing_is_not_allowed(client, server):
    imported = await client.import_crew(_two_step(), replace=False)
    assert imported.crew_id in server.crews


async def test_a_crew_that_appears_meanwhile_is_not_overwritten(client, server):
    # Nobody has the name when the list is read; somebody has it at the save.
    server.fail[("POST", "/crews")] = httpx.Response(
        409, json={"detail": "A crew with the name 'Two steps' already exists."}
    )
    with pytest.raises(ExistsError):
        await client.import_crew(_two_step(), replace=False)
    assert server.agents == {} and server.tasks == {}


# ------------------------------------------------------------------- failures


async def test_failed_crew_save_removes_the_rows_it_created(client, server):
    server.fail[("POST", "/crews")] = httpx.Response(
        403, json={"detail": "Only editors and admins can create crews"}
    )
    with pytest.raises(KasalError, match="Only editors"):
        await client.import_crew(load_definition(CONFIG_CREW))
    assert server.agents == {} and server.tasks == {}


async def test_a_canvas_the_server_refuses_leaves_no_rows_behind(client, server):
    defn = _two_step()
    del defn.raw["nodes"][0]["position"]
    with pytest.raises(KasalError) as caught:
        await client.import_crew(defn)
    assert caught.value.status_code == 422
    assert server.agents == {} and server.tasks == {}


@pytest.mark.parametrize(
    "interruption", [asyncio.CancelledError(), KeyboardInterrupt()]
)
async def test_an_interrupted_import_removes_the_rows_it_created(
    client, server, interruption
):
    server.fail[("POST", "/crews")] = interruption
    with pytest.raises(type(interruption)):
        await client.import_crew(_two_step())
    assert server.agents == {} and server.tasks == {}


async def test_a_failed_reimport_keeps_the_rows_the_crew_already_had(client, server):
    await client.import_crew(_two_step())
    rows = set(server.agents) | set(server.tasks)
    changed = _two_step()
    changed.raw["nodes"].append(_task("task-extra", "Extra"))
    server.fail[("POST", "/crews")] = httpx.Response(500, json={"detail": "boom"})
    with pytest.raises(KasalError):
        await client.import_crew(changed)
    assert set(server.agents) | set(server.tasks) == rows  # "Extra" is gone again


# ------------------------------------------------------------------ flow import


@pytest.mark.parametrize("flow_path", sorted(FLOW_CREWS), ids=lambda p: p.name)
async def test_every_example_flow_points_at_rows_of_this_server(
    client, server, flow_path
):
    crews = [
        await client.import_crew(load_definition(p)) for p in FLOW_CREWS[flow_path]
    ]
    flow = load_definition(flow_path)
    flow_id = await client.import_flow(flow, crews)

    saved = server.flows[flow_id]
    new_crews = {crew.crew_id for crew in crews}
    old_crews = {str(n["data"]["crewId"]) for n in flow.raw["nodes"]}
    old_tasks = {
        t
        for e in flow.raw["edges"]
        for t in e["data"]["listenToTaskIds"] + e["data"]["targetTaskIds"]
    }
    everything = _strings(saved)
    for old in old_crews | old_tasks:
        assert not any(old in text for text in everything), f"{old} still referenced"

    assert {str(n["data"]["crewId"]) for n in saved["nodes"]} == new_crews
    config = saved["flow_config"]
    for point in config["startingPoints"]:
        assert point["crewId"] in server.crews and point["taskId"] in server.tasks
    for listener in config["listeners"]:
        assert listener["crewId"] in server.crews
        assert {t["id"] for t in listener["tasks"]} <= set(server.tasks)
        assert set(listener["listenToTaskIds"]) <= set(server.tasks)
    for action in config["actions"]:
        assert action["crewId"] in server.crews and action["taskId"] in server.tasks
    for edge in saved["edges"]:
        assert set(edge["data"]["listenToTaskIds"]) <= set(server.tasks)
        assert set(edge["data"]["targetTaskIds"]) <= set(server.tasks)
    # canvas ids stay consistent between nodes and the edges that name them
    node_ids = {n["id"] for n in saved["nodes"]}
    assert all(
        e["source"] in node_ids and e["target"] in node_ids for e in saved["edges"]
    )
    assert saved["crew_id"] in new_crews


def test_an_id_built_from_two_crew_ids_has_both_replaced():
    crew_ids = {"aaa-111": "NEW-A", "bbb-222": "NEW-B"}
    pointed = _repointed(
        {
            "id": "action-crew-aaa-111-17-crew-bbb-222-18",
            "source": "crew-aaa-111-17",
            "label": "about aaa-111",
            "crewId": "bbb-222",
        },
        crew_ids,
        {},
    )
    assert pointed == {
        "id": "action-crew-NEW-A-17-crew-NEW-B-18",
        "source": "crew-NEW-A-17",
        "label": "about aaa-111",  # prose is not an id
        "crewId": "NEW-B",
    }


def test_a_task_id_inside_an_action_id_is_replaced_too():
    pointed = _repointed(
        {"id": "action-crew-aaa-111-17-task-9", "taskId": "task-9"},
        {"aaa-111": "NEW-A"},
        {"task-9": "NEW-T"},
    )
    assert pointed == {"id": "action-crew-NEW-A-17-NEW-T", "taskId": "NEW-T"}


def test_a_new_id_is_never_taken_for_an_old_one():
    # the new id of one crew is the old id of another
    pointed = _repointed({"id": "crew-a-1-crew-b-2"}, {"a": "b", "b": "c"}, {})
    assert pointed == {"id": "crew-b-1-crew-c-2"}


async def test_import_flow_names_the_crew_it_cannot_find(client):
    config = await client.import_crew(load_definition(CONFIG_CREW))
    with pytest.raises(KasalError) as caught:
        await client.import_flow(load_definition(FULL_FLOW), [config])
    assert "is not among the imported crews" in str(caught.value)
    assert caught.value.status_code is None


async def test_import_flow_finds_a_crew_by_name_when_the_ids_differ(client, server):
    crews = [
        await client.import_crew(load_definition(p)) for p in FLOW_CREWS[FULL_FLOW]
    ]
    elsewhere = [
        ImportedCrew(c.crew_id, c.name, c.agent_ids, c.task_ids, "", c.task_names)
        for c in crews
    ]
    flow_id = await client.import_flow(load_definition(FULL_FLOW), elsewhere)
    saved = server.flows[flow_id]
    assert {str(n["data"]["crewId"]) for n in saved["nodes"]} == {
        c.crew_id for c in crews
    }


async def test_import_flow_names_the_task_it_cannot_find(client):
    flow = load_definition(FULL_FLOW)
    names = {
        str(n["data"]["crewId"]): n["data"].get("crewName") or n["data"]["label"]
        for n in flow.raw["nodes"]
    }
    crews = [
        ImportedCrew(f"c{i}", name, {}, {"a": f"t{i}a", "b": f"t{i}b"}, source, {})
        for i, (source, name) in enumerate(names.items())
    ]
    with pytest.raises(KasalError, match="has no task with that id or name"):
        await client.import_flow(flow, crews)


async def test_reimport_of_a_flow_updates_it(client, server):
    crews = [
        await client.import_crew(load_definition(p)) for p in FLOW_CREWS[FULL_FLOW]
    ]
    first = await client.import_flow(load_definition(FULL_FLOW), crews)
    second = await client.import_flow(load_definition(FULL_FLOW), crews)
    assert first == second and len(server.flows) == 1
    assert ("PUT", f"/flows/{first}") in server.calls


async def test_an_existing_flow_is_left_alone_when_replacing_is_not_allowed(
    client, server
):
    crews = [
        await client.import_crew(load_definition(p)) for p in FLOW_CREWS[FULL_FLOW]
    ]
    first = await client.import_flow(load_definition(FULL_FLOW), crews)
    before = json.dumps(server.flows, sort_keys=True)
    with pytest.raises(ExistsError) as caught:
        await client.import_flow(load_definition(FULL_FLOW), crews, replace=False)
    assert caught.value.kind == "flow" and caught.value.existing_id == first
    assert json.dumps(server.flows, sort_keys=True) == before
    assert not any(
        method == "PUT" and "/flows" in path for method, path in server.calls
    )


async def test_import_flow_needs_a_name(client):
    flow = load_definition(FULL_FLOW)
    nameless = Definition(kind="flow", name="", path=None, raw={**flow.raw, "name": ""})
    with pytest.raises(KasalError, match="no name"):
        await client.import_flow(nameless, [])


# ------------------------------------------- a garbage answer from the server

GARBAGE_ANSWERS = [
    (("GET", "/api/v1/crews"), "not a list"),
    (("GET", "/api/v1/crews"), [1, 2]),
    (("POST", "/api/v1/agents"), ["not", "an", "object"]),
    (("POST", "/api/v1/tasks"), {"name": "an answer without an id"}),
    (("POST", "/api/v1/crews"), "saved"),
]


@pytest.mark.parametrize("route, answer", GARBAGE_ANSWERS, ids=str)
async def test_a_garbage_answer_to_a_crew_import_is_a_kasal_error(route, answer):
    def handler(request: httpx.Request) -> httpx.Response:
        if (request.method, request.url.path) == route:
            return httpx.Response(200, json=answer)
        if (request.method, request.url.path) == ("GET", "/api/v1/crews"):
            return httpx.Response(200, json=[])
        return httpx.Response(200, json={"id": "row-1", "name": "row"})

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(handler), base_url="https://example.com"
    ) as http:
        with pytest.raises(KasalError):
            await KasalClient(http).import_crew(load_definition(CONFIG_CREW))


@pytest.mark.parametrize(
    "answer", ["not a list", [{"id": "flow-1"}, "stray"]], ids=["text", "mixed"]
)
async def test_a_garbage_flow_list_is_a_kasal_error(answer):
    flow = Definition(
        kind="flow", name="Flow", path=None, raw={"name": "Flow", "nodes": []}
    )

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=answer)

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(handler), base_url="https://example.com"
    ) as http:
        with pytest.raises(KasalError):
            await KasalClient(http).import_flow(flow, [])
