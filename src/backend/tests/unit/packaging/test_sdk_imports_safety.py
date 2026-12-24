"""What an import may never do to an installation, whatever fails on the way.

The server has no transaction across calls and deletes an agent's tasks with
the agent, so the order of an import's calls is what keeps a crew whole. These
tests fail the import at each step and look at what is left.
"""

import asyncio
import copy
from typing import Any

import httpx
import pytest

from kasal.sdk.client import ImportedCrew, KasalClient
from kasal.sdk.definitions import Definition, DefinitionError
from kasal.sdk.errors import KasalError
from kasal.sdk.import_rows import (
    AGENT_NOT_CLEARABLE,
    AGENT_UPDATE_DEFAULTS,
    TASK_NOT_CLEARABLE,
    UNNAMED_AGENT,
    agent_body,
    agent_update,
    check_types,
    task_body,
    task_update,
    typed,
)
from tests.unit.packaging.fake_kasal import FakeKasal
from tests.unit.packaging.test_sdk_imports import (
    _agent,
    _by_name,
    _crew,
    _edge,
    _task,
    _two_step,
)


@pytest.fixture
def server() -> FakeKasal:
    return FakeKasal()


@pytest.fixture
async def client(server: FakeKasal):
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(server.handler), base_url="https://example.com"
    ) as http:
        yield KasalClient(http)


def _renamed_writer() -> Definition:
    """``_two_step`` with its first agent renamed: a new agent row, the old one dropped."""
    changed = _two_step()
    changed.raw["nodes"][0] = _agent("agent-w", "Author")
    return changed


def _whole(server: FakeKasal, crew_id: str) -> None:
    """Every row the crew names exists, and every task's agent exists."""
    crew = server.crews[crew_id]
    assert set(crew["agent_ids"]) <= set(server.agents)
    assert set(crew["task_ids"]) <= set(server.tasks)
    for task_id in crew["task_ids"]:
        agent_id = server.tasks[task_id].get("agent_id")
        assert agent_id is None or agent_id in server.agents


# ------------------------------------------------ nothing older is ever lost


@pytest.mark.parametrize(
    "failure",
    [
        httpx.Response(422, json={"detail": "the canvas is refused"}),
        httpx.Response(500, json={"detail": "boom"}),
        asyncio.CancelledError(),
        KeyboardInterrupt(),
    ],
    ids=["refused", "server-error", "cancelled", "ctrl-c"],
)
async def test_a_failed_save_after_an_agent_was_renamed_loses_no_task(
    client, server, failure
):
    # The defect this order exists for: the renamed agent is a new row, the
    # tasks were moved onto it, the save failed, and deleting the new agent
    # took the crew's old tasks with it (an agent's tasks go with the agent).
    first = await client.import_crew(_two_step())
    before = (
        copy.deepcopy(server.crews),
        copy.deepcopy(server.agents),
        copy.deepcopy(server.tasks),
    )
    server.fail[("POST", "/crews")] = failure

    with pytest.raises((KasalError, asyncio.CancelledError, KeyboardInterrupt)):
        await client.import_crew(_renamed_writer())

    assert (server.crews, server.agents, server.tasks) == before
    _whole(server, first.crew_id)


async def test_no_existing_row_is_changed_before_the_crew_is_saved(client, server):
    await client.import_crew(_two_step())
    server.calls.clear()
    await client.import_crew(_renamed_writer())

    save = server.calls.index(("POST", "/crews"))
    before_save = server.calls[:save]
    assert not [call for call in before_save if call[0] in ("PUT", "DELETE")]
    assert ("POST", "/agents") in before_save  # the new row exists by then
    after_save = server.calls[save + 1 :]
    assert [call for call in after_save if call[0] == "PUT"]


async def test_a_renamed_agent_takes_its_task_and_the_old_agent_goes(client, server):
    first = await client.import_crew(_two_step())
    old_writer = _by_name(server.agents)["Writer"]["id"]
    draft = _by_name(server.tasks)["Draft"]["id"]

    second = await client.import_crew(_renamed_writer())

    agents = _by_name(server.agents)
    assert set(agents) == {"Author", "Reviewer"} and old_writer not in server.agents
    assert server.tasks[draft]["agent_id"] == agents["Author"]["id"]
    assert second.task_ids == first.task_ids  # the task rows are the same rows
    _whole(server, second.crew_id)


async def test_a_dropped_agent_stays_while_a_kept_task_is_assigned_to_it(
    client, server
):
    # The file drops the agent and gives the task no other one. The row keeps
    # its agent (the server cannot be told "none"), so the agent has to stay:
    # deleting it would delete the task.
    await client.import_crew(_two_step())
    writer = _by_name(server.agents)["Writer"]["id"]
    draft = _by_name(server.tasks)["Draft"]["id"]

    changed = _two_step()
    del changed.raw["nodes"][0]
    changed.raw["edges"] = changed.raw["edges"][1:]
    imported = await client.import_crew(changed)

    assert draft in server.tasks and writer in server.agents
    assert server.tasks[draft]["agent_id"] == writer
    assert writer not in server.crews[imported.crew_id]["agent_ids"]


async def test_a_dropped_agent_goes_when_its_only_task_is_dropped_too(client, server):
    await client.import_crew(_two_step())
    writer = _by_name(server.agents)["Writer"]["id"]
    changed = _crew(
        "Two steps",
        [_agent("agent-r", "Reviewer"), _task("task-review", "Review")],
        [_edge("agent-r", "task-review")],
    )
    await client.import_crew(changed)
    assert writer not in server.agents
    assert set(_by_name(server.tasks)) == {"Review"}


async def test_a_dropped_agent_stays_while_another_crews_task_runs_on_it(
    client, server
):
    await client.import_crew(_two_step())
    reviewer = _by_name(server.agents)["Reviewer"]["id"]
    # A task of some other crew that was put on this agent; no crew lists the
    # agent for it, only the task row says so.
    server.tasks["foreign"] = {"id": "foreign", "name": "Other", "agent_id": reviewer}
    changed = _crew(
        "Two steps",
        [_agent("agent-w", "Writer"), _task("task-draft", "Draft")],
        [_edge("agent-w", "task-draft")],
    )
    await client.import_crew(changed)
    assert reviewer in server.agents and "foreign" in server.tasks


async def test_rows_are_judged_against_the_server_as_it_is_when_they_are_deleted(
    client, server
):
    # A flow that names the task is saved while the import runs: it is not in
    # anything the import read at the start.
    await client.import_crew(_two_step())
    review = _by_name(server.tasks)["Review"]["id"]
    changed = _two_step()
    del changed.raw["nodes"][3]
    changed.raw["edges"] = changed.raw["edges"][:1]

    original = server.handler

    def saved_meanwhile(request: httpx.Request) -> httpx.Response:
        if request.method == "POST" and request.url.path.endswith("/crews"):
            server.flows["late"] = {
                "id": "late",
                "name": "Saved meanwhile",
                "edges": [{"data": {"listenToTaskIds": [review]}}],
            }
        return original(request)

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(saved_meanwhile), base_url="https://example.com"
    ) as http:
        await KasalClient(http).import_crew(changed)
    assert review in server.tasks


async def test_a_row_that_cannot_be_deleted_does_not_fail_a_finished_import(
    client, server
):
    await client.import_crew(_two_step())
    review = _by_name(server.tasks)["Review"]["id"]
    server.fail[("DELETE", f"/tasks/{review}")] = httpx.Response(
        403, json={"detail": "Only editors can delete tasks"}
    )
    changed = _two_step()
    del changed.raw["nodes"][3]
    changed.raw["edges"] = changed.raw["edges"][:1]
    imported = await client.import_crew(changed)
    assert server.crews[imported.crew_id]["task_ids"] == [
        _by_name(server.tasks)["Draft"]["id"]
    ]


async def test_a_failed_update_leaves_a_crew_whose_rows_all_exist(client, server):
    first = await client.import_crew(_two_step())
    draft = _by_name(server.tasks)["Draft"]["id"]
    server.fail[("PUT", f"/tasks/{draft}")] = httpx.Response(
        500, json={"detail": "boom"}
    )
    changed = _renamed_writer()
    changed.raw["nodes"].append(_task("task-extra", "Extra"))

    with pytest.raises(KasalError, match="boom"):
        await client.import_crew(changed)

    # The crew is saved and names the new rows, so they are kept, and nothing
    # was deleted: the import can simply be run again.
    assert {"Author", "Writer"} <= set(_by_name(server.agents))
    assert "Extra" in _by_name(server.tasks)
    _whole(server, first.crew_id)

    del server.fail[("PUT", f"/tasks/{draft}")]
    again = await client.import_crew(changed)
    assert again.crew_id == first.crew_id
    crew = server.crews[again.crew_id]
    names = {server.agents[agent_id]["name"] for agent_id in crew["agent_ids"]}
    assert names == {"Author", "Reviewer"}
    assert server.tasks[draft]["agent_id"] == _by_name(server.agents)["Author"]["id"]
    _whole(server, again.crew_id)
    # The old agent is left behind, used by nothing: the crew stopped listing
    # it when it was saved, so the second run cannot know it was this crew's.
    assert "Writer" in _by_name(server.agents)


async def test_a_row_deleted_during_the_import_is_named(client, server):
    await client.import_crew(_two_step())
    draft = _by_name(server.tasks)["Draft"]["id"]
    server.fail[("PUT", f"/tasks/{draft}")] = httpx.Response(
        404, json={"detail": "Task not found"}
    )
    with pytest.raises(KasalError, match="'Draft'.*was deleted while") as caught:
        await client.import_crew(_two_step())
    assert caught.value.status_code == 404
    assert "run the import again" in str(caught.value)


# ----------------------------------------------------- a re-import leaves nothing


async def test_reimport_puts_back_every_setting_the_file_dropped(client, server):
    configured = _agent(
        "agent-a",
        "A",
        max_iter=3,
        max_rpm=1,
        verbose=True,
        allow_delegation=True,
        cache=False,
        memory=False,
        max_retry_limit=9,
        use_system_prompt=False,
        respect_context_window=False,
        inject_date=False,
        code_execution_mode="unsafe",
        system_template="be brief",
        prompt_template="{{ .Prompt }}",
        response_template="{{ .Response }}",
        temperature=20,
        thinking_budget_tokens=2048,
        reasoning_effort="low",
        skills=["sql"],
        knowledge_sources=[{"id": "k"}],
        tool_configs={"T": {"k": "v"}},
    )
    await client.import_crew(_crew("Clears", [configured, _task("task-1", "One")], []))
    row_id = _by_name(server.agents)["A"]["id"]
    server.agents[row_id]["max_tokens"] = 4000  # set in the UI since

    plain = _crew("Clears", [_agent("agent-a", "A"), _task("task-1", "One")], [])
    await client.import_crew(plain)

    again = FakeKasal()
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(again.handler), base_url="https://example.com"
    ) as http:
        await KasalClient(http).import_crew(plain)
    fresh = _by_name(again.agents)["A"]

    row = server.agents[row_id]
    for key in sorted(set(row) - {"id"} - set(AGENT_NOT_CLEARABLE)):
        expected = fresh.get(key)
        if key in ("system_template", "prompt_template", "response_template"):
            assert row[key] == "", key  # empty: a template applies only when set
        else:
            assert row[key] == expected, key
    assert row["max_tokens"] is None


async def test_code_execution_never_survives_a_reimport(client, server):
    await client.import_crew(
        _crew("Code", [_agent("agent-a", "A"), _task("task-1", "One")], [])
    )
    row_id = _by_name(server.agents)["A"]["id"]
    server.agents[row_id]["allow_code_execution"] = True  # switched on some other way
    # the fake forces it off like the real schema; what matters is what is SENT
    await client.import_crew(
        _crew("Code", [_agent("agent-a", "A"), _task("task-1", "One")], [])
    )
    sent = next(
        body
        for method, path, body in reversed(server.bodies)
        if method == "PUT" and path == f"/agents/{row_id}/full"
    )
    assert sent["allow_code_execution"] is False
    assert server.agents[row_id]["allow_code_execution"] is False


def test_an_update_leaves_the_iteration_limit_to_an_effort_profile():
    with_profile = agent_update(
        agent_body({"label": "A", "role": "r", "execution_effort": {"level": "high"}})
    )
    assert "max_iter" not in with_profile  # the server derives it from the profile
    assert agent_update(agent_body({"label": "A"}))["max_iter"] == 25
    assert agent_update(agent_body({"label": "A", "max_iter": 4}))["max_iter"] == 4


def test_update_defaults_are_copies_and_not_the_shared_objects():
    first = agent_update(agent_body({"label": "A"}))
    first["tool_configs"]["x"] = {}
    first["skills"].append("x")
    assert AGENT_UPDATE_DEFAULTS["tool_configs"] == {}
    assert AGENT_UPDATE_DEFAULTS["skills"] == []


def test_an_agent_without_a_name_is_updated_under_the_servers_name():
    assert agent_update(agent_body({"role": "r"}))["name"] == UNNAMED_AGENT


async def test_reimport_clears_a_tasks_settings_guardrail_and_switches(client, server):
    first = _crew(
        "Clears",
        [
            _agent("agent-a", "A"),
            _task(
                "task-1",
                "One",
                async_execution=True,
                markdown=True,
                config={
                    "output_file": "out.md",
                    "timeout": 30,
                    "llm_guardrail": {"description": "must be polite"},
                },
            ),
        ],
        [_edge("agent-a", "task-1")],
    )
    await client.import_crew(first)
    row_id = _by_name(server.tasks)["One"]["id"]
    server.tasks[row_id]["human_input"] = True
    server.tasks[row_id]["llm_guardrail"] = {"description": "must be polite"}

    plain = _crew(
        "Clears",
        [_agent("agent-a", "A"), _task("task-1", "One")],
        [_edge("agent-a", "task-1")],
    )
    await client.import_crew(plain)

    row = server.tasks[row_id]
    assert row["config"] == {}  # replaced as a whole
    assert row["async_execution"] is False and row["markdown"] is False
    assert row["human_input"] is False and row["llm_guardrail"] is None
    assert row["tool_configs"] == {} and row["context"] == []


def test_a_task_update_keeps_a_guardrail_the_file_still_has():
    body = task_body(
        {"label": "T", "config": {"llm_guardrail": {"description": "check it"}}}, None
    )
    update = task_update(body, ["other"])
    assert "llm_guardrail" not in update  # travels inside config
    assert update["config"]["llm_guardrail"] == {"description": "check it"}
    assert update["context"] == ["other"]


def test_what_cannot_be_cleared_is_listed_with_a_reason():
    assert {"llm", "function_calling_llm", "max_execution_time"} <= set(
        AGENT_NOT_CLEARABLE
    )
    assert {"agent_id", "converter_cls"} <= set(TASK_NOT_CLEARABLE)
    assert all(text.strip() for text in AGENT_NOT_CLEARABLE.values())
    assert all(text.strip() for text in TASK_NOT_CLEARABLE.values())
    assert not set(AGENT_NOT_CLEARABLE) & set(AGENT_UPDATE_DEFAULTS)


# ------------------------------------------------------------------------ names


@pytest.mark.parametrize(
    "nodes, kind, shown",
    [
        (
            [_agent("agent-1", ""), _agent("agent-2", "")],
            "agents",
            "'Unnamed Agent' (nodes agent-1, agent-2)",
        ),
        (
            [_agent("agent-1", ""), _agent("agent-2", "Unnamed Agent")],
            "agents",
            "'Unnamed Agent' (nodes agent-1, agent-2)",
        ),
        (
            [_task("task-1", ""), _task("task-2", "  ")],
            "tasks",
            "no name (nodes task-1, task-2)",
        ),
    ],
    ids=["two-unnamed-agents", "unnamed-and-so-named", "two-unnamed-tasks"],
)
async def test_nodes_without_a_name_count_as_sharing_one(
    client, server, nodes, kind, shown
):
    with pytest.raises(DefinitionError, match=f"{kind} of the crew share a name") as e:
        await client.import_crew(_crew("Nameless", nodes, []))
    assert shown in str(e.value)
    assert server.calls == []


async def test_one_agent_without_a_name_is_reused_on_a_reimport(client, server):
    defn = _crew("Nameless", [_agent("agent-1", ""), _task("task-1", "One")], [])
    first = await client.import_crew(defn)
    (agent_id,) = server.agents
    assert server.agents[agent_id]["name"] == UNNAMED_AGENT
    second = await client.import_crew(defn)
    assert list(server.agents) == [agent_id] and second.crew_id == first.crew_id


async def test_two_crews_of_one_name_on_the_server_are_not_chosen_between(
    client, server
):
    for crew_id in ("c1", "c2"):
        server.crews[crew_id] = {"id": crew_id, "name": "Two steps"}
    with pytest.raises(KasalError, match="2 crews on this server are named") as caught:
        await client.import_crew(_two_step())
    assert "c1" in str(caught.value) and "c2" in str(caught.value)
    assert not any(method != "GET" for method, _ in server.calls)


async def test_two_flows_of_one_name_on_the_server_are_not_chosen_between(
    client, server
):
    for flow_id in ("f1", "f2"):
        server.flows[flow_id] = {"id": flow_id, "name": "Twice"}
    flow = Definition(kind="flow", name="Twice", path=None, raw={"name": "Twice"})
    with pytest.raises(KasalError, match="2 flows on this server are named"):
        await client.import_flow(flow, [])
    assert not any(method == "PUT" for method, _ in server.calls)


# ------------------------------------------------------------------------ types


@pytest.mark.parametrize(
    "node, field",
    [
        (_agent("agent-1", "A", temperature=0.7), "temperature"),
        (_agent("agent-1", "A", temperature=140), "temperature"),
        (_agent("agent-1", "A", thinking_budget_tokens=10), "thinking_budget_tokens"),
        (_agent("agent-1", "A", max_iter="many"), "max_iter"),
        (_agent("agent-1", "A", verbose="sometimes"), "verbose"),
        (_agent("agent-1", "A", llm={"name": "m"}), "llm"),
        (_agent("agent-1", "A", tool_configs={"T": "a string"}), "tool_configs"),
        (_agent("agent-1", "A", tool_configs=["T"]), "tool_configs"),
        (_task("task-1", "T", config={"timeout": "soon"}), "timeout"),
        (_task("task-1", "T", config={"output_json": {"a": 1}}), "output_json"),
        (_task("task-1", "T", config={"cache_ttl": 1.5}), "cache_ttl"),
        (_task("task-1", "T", async_execution="maybe"), "async_execution"),
        (_task("task-1", "T", tool_configs={"T": 3}), "tool_configs"),
    ],
)
async def test_a_value_the_server_would_refuse_is_refused_before_any_call(
    client, server, node, field
):
    other = _task("task-9", "Nine") if node["type"] == "agentNode" else _agent("a", "A")
    with pytest.raises(DefinitionError) as caught:
        await client.import_crew(_crew("Typed", [node, other], []))
    message = str(caught.value)
    assert field in message and repr(node["id"]) in message
    assert server.calls == []


async def test_a_type_error_never_shows_the_value(client):
    node = _task("task-1", "T", tool_configs={"Tool": "s3cr3t-value"})
    with pytest.raises(DefinitionError) as caught:
        await client.import_crew(_crew("Typed", [_agent("a", "A"), node], []))
    assert "s3cr3t-value" not in str(caught.value)


@pytest.mark.parametrize(
    "kind, value, expected",
    [
        ("int", "25", 25),
        ("int", 30.0, 30),
        ("bool", "true", True),
        ("bool", "False", False),
        ("str", 7, "7"),
        ("list", ("a",), ["a"]),
    ],
)
def test_values_the_server_coerces_are_sent_in_the_type_it_stores(
    kind, value, expected
):
    assert typed("node", "field", kind, value) == expected


@pytest.mark.parametrize(
    "kind, value",
    [
        ("int", True),
        ("int", "1.5"),
        ("bool", 1),
        ("str", True),
        ("dict", []),
        ("list", {}),
    ],
)
def test_values_of_the_wrong_type_are_refused(kind, value):
    with pytest.raises(DefinitionError):
        typed("node", "field", kind, value)


async def test_the_fake_refuses_the_same_types_as_the_import(server):
    """The import's check is only worth something if the server would refuse too."""
    refused = server.handler(
        httpx.Request(
            "POST",
            "https://example.com/api/v1/agents",
            json={"role": "r", "goal": "g", "backstory": "b", "temperature": 0.7},
        )
    )
    assert refused.status_code == 422
    refused = server.handler(
        httpx.Request(
            "POST",
            "https://example.com/api/v1/tasks",
            json={
                "name": "T",
                "description": "d",
                "expected_output": "e",
                "config": {"timeout": "soon"},
            },
        )
    )
    assert refused.status_code == 422


def test_check_types_passes_nodes_that_are_neither_agent_nor_task():
    check_types([{"id": "m", "type": "managerNode", "data": {"temperature": 0.7}}])


# ------------------------------------------------------------------------ flows


NEW_CREW = {
    "crew-a": "00000000-0000-4000-8000-00000000000a",
    "crew-b": "00000000-0000-4000-8000-00000000000b",
}


def _flow(config: dict[str, Any], edges: list[dict] | None = None) -> Definition:
    return Definition(
        kind="flow",
        name="Routed",
        path=None,
        raw={
            "name": "Routed",
            "nodes": [],
            "edges": edges or [],
            "flow_config": config,
        },
    )


def _imported(source: str, name: str, tasks: dict[str, str]) -> ImportedCrew:
    return ImportedCrew(NEW_CREW[source], name, {}, tasks, source, {})


async def test_a_routers_crew_and_the_tasks_of_its_routes_are_repointed(client, server):
    flow = _flow(
        {
            "routers": [
                {
                    "listenToCrewId": "crew-a",
                    "routes": {
                        "ok": [{"crewId": "crew-b", "id": "task-b1", "name": "B one"}],
                        "bad": {"crewId": "crew-b", "id": "task-b2"},
                    },
                }
            ]
        }
    )
    crews = [
        _imported("crew-a", "A", {"task-a1": "T-A1"}),
        _imported("crew-b", "B", {"task-b1": "T-B1", "task-b2": "T-B2"}),
    ]
    flow_id = await client.import_flow(flow, crews)
    router = server.flows[flow_id]["flow_config"]["routers"][0]
    assert router["listenToCrewId"] == NEW_CREW["crew-a"]
    assert router["routes"]["ok"] == [
        {"crewId": NEW_CREW["crew-b"], "id": "T-B1", "name": "B one"}
    ]
    assert router["routes"]["bad"] == {"crewId": NEW_CREW["crew-b"], "id": "T-B2"}


async def test_a_task_named_only_in_a_list_of_ids_is_found_in_the_crews(client, server):
    flow = _flow(
        {"startingPoints": [{"crewId": "crew-a", "taskId": "task-a1"}]},
        edges=[
            {
                "id": "e",
                "source": "s",
                "target": "t",
                "data": {"listenToTaskIds": ["task-a1"], "targetTaskIds": ["b2"]},
            }
        ],
    )
    crews = [
        _imported("crew-a", "A", {"task-a1": "T-A1"}),
        _imported("crew-b", "B", {"b2": "T-B2", "task-b2": "T-B2"}),
    ]
    flow_id = await client.import_flow(flow, crews)
    data = server.flows[flow_id]["edges"][0]["data"]
    assert data == {"listenToTaskIds": ["T-A1"], "targetTaskIds": ["T-B2"]}


@pytest.mark.parametrize(
    "tasks_b, reason",
    [({}, "no task with that id"), ({"task-a1": "T-B9"}, "more than one task")],
)
async def test_a_bare_task_id_no_crew_or_two_crews_have_is_refused(
    client, server, tasks_b, reason
):
    flow = _flow(
        {"startingPoints": [{"crewId": "crew-b", "crewName": "B"}]},
        edges=[
            {
                "id": "e",
                "source": "s",
                "target": "t",
                "data": {"listenToTaskIds": ["task-a1"]},
            }
        ],
    )
    crews = [_imported("crew-b", "B", tasks_b)]
    if tasks_b:
        flow.raw["flow_config"]["startingPoints"].append({"crewId": "crew-a"})
        crews.append(_imported("crew-a", "A", {"task-a1": "T-A1"}))
    with pytest.raises(KasalError, match=reason) as caught:
        await client.import_flow(flow, crews)
    assert "'task-a1'" in str(caught.value)
    assert server.flows == {}
