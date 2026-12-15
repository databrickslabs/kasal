"""The example flows must be runnable from the example crew files they ship with.

A flow file names its crews and tasks by id. The examples are what `kasal init`
copies and what the UI imports, so a flow that names a crew id, a task id or a
crew name that no example crew file carries cannot be run from the shipped
files: the headless import has nothing to match it to, and a reader of the
files cannot tell which crew was meant. These tests pin the three together.
"""

import json
import re
from pathlib import Path
from typing import Any, Iterator

import pytest

EXAMPLES = Path(__file__).resolve().parents[5] / "src" / "docs" / "examples"
CREW_FILES = sorted(EXAMPLES.glob("crew_*.json"))
FLOW_FILES = sorted(EXAMPLES.glob("flow_*.json"))


def _load(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


def _walk(value: Any) -> Iterator[dict[str, Any]]:
    if isinstance(value, dict):
        yield value
        for item in value.values():
            yield from _walk(item)
    elif isinstance(value, list):
        for item in value:
            yield from _walk(item)


def _crews() -> dict[str, dict[str, Any]]:
    """Example crews by the id their file carries."""
    return {str(crew["id"]): crew for crew in map(_load, CREW_FILES)}


def _task_names(crew: dict[str, Any]) -> dict[str, str]:
    """Task id -> task name, for the tasks of one crew."""
    return {
        str(node["data"]["taskId"]): str(node["data"]["label"])
        for node in crew["nodes"]
        if node["type"] == "taskNode"
    }


def _flow_tasks(flow: dict[str, Any]) -> Iterator[tuple[str, str, str | None]]:
    """(crew id, task id, task name or None) for every task a flow names."""
    for item in _walk(flow):
        crew_id = item.get("crewId")
        if not crew_id:
            continue
        if item.get("taskId"):
            yield str(crew_id), str(item["taskId"]), item.get("taskName")
        for key in ("allTasks", "selectedTasks", "tasks"):
            for task in item.get(key) or []:
                if isinstance(task, dict) and task.get("id"):
                    yield str(crew_id), str(task["id"]), task.get("name")


def test_the_examples_are_there():
    assert len(CREW_FILES) >= 10
    assert len(FLOW_FILES) >= 3


def test_every_example_crew_has_its_own_id():
    ids = [str(_load(path)["id"]) for path in CREW_FILES]

    assert len(set(ids)) == len(ids)


@pytest.mark.parametrize("path", CREW_FILES, ids=lambda p: p.name)
def test_a_crew_lists_the_agents_and_tasks_it_draws(path):
    crew = _load(path)
    nodes = {node["id"]: node for node in crew["nodes"]}
    agents = [n["data"]["agentId"] for n in crew["nodes"] if n["type"] == "agentNode"]
    tasks = [n["data"]["taskId"] for n in crew["nodes"] if n["type"] == "taskNode"]

    assert sorted(crew["agent_ids"]) == sorted(agents)
    assert sorted(crew["task_ids"]) == sorted(tasks)
    for edge in crew["edges"]:
        assert edge["source"] in nodes, edge["source"]
        assert edge["target"] in nodes, edge["target"]


@pytest.mark.parametrize("path", FLOW_FILES, ids=lambda p: p.name)
def test_every_crew_a_flow_names_is_an_example_crew_file(path):
    crews = _crews()

    for item in _walk(_load(path)):
        crew_id = item.get("crewId")
        if not crew_id:
            continue
        assert crew_id in crews, f"{path.name}: no example crew file has id {crew_id!r}"
        if "crewName" in item:
            assert item["crewName"] == crews[crew_id]["name"], (
                f"{path.name}: crew {crew_id!r} is called "
                f"{crews[crew_id]['name']!r} in its file"
            )


@pytest.mark.parametrize("path", FLOW_FILES, ids=lambda p: p.name)
def test_every_task_a_flow_names_is_a_task_of_that_crew(path):
    crews = _crews()
    found = list(_flow_tasks(_load(path)))

    assert found, f"{path.name}: the flow names no task"
    for crew_id, task_id, task_name in found:
        tasks = _task_names(crews[crew_id])
        assert (
            task_id in tasks
        ), f"{path.name}: crew {crews[crew_id]['name']!r} has no task {task_id!r}"
        if task_name:
            assert task_name == tasks[task_id], f"{path.name}: task {task_id!r}"


@pytest.mark.parametrize("path", FLOW_FILES, ids=lambda p: p.name)
def test_every_task_an_edge_listens_to_or_targets_exists(path):
    known = {task for crew in _crews().values() for task in _task_names(crew)}

    for item in _walk(_load(path)):
        for key in ("listenToTaskIds", "targetTaskIds"):
            for task_id in item.get(key) or []:
                assert task_id in known, f"{path.name}: {key} names {task_id!r}"


@pytest.mark.parametrize("path", FLOW_FILES, ids=lambda p: p.name)
def test_a_flow_names_one_of_its_own_crews_as_its_crew(path):
    flow = _load(path)
    named = {str(n["data"]["crewId"]) for n in flow["nodes"] if n["type"] == "crewNode"}

    if flow.get("crew_id"):
        assert str(flow["crew_id"]) in named


def test_the_readme_says_which_crew_files_each_flow_needs():
    readme = (EXAMPLES / "README.md").read_text(encoding="utf-8")
    crews = _crews()
    file_of = {str(_load(path)["id"]): path.name for path in CREW_FILES}

    for path in FLOW_FILES:
        flow = _load(path)
        row = next(
            (line for line in readme.splitlines() if f"`{path.name}`" in line), ""
        )
        assert row, f"README.md has no row for {path.name}"
        for node in flow["nodes"]:
            if node["type"] != "crewNode":
                continue
            crew_id = str(node["data"]["crewId"])
            assert crew_id in crews
            assert (
                f"`{file_of[crew_id]}`" in row
            ), f"README.md: the row for {path.name} does not name {file_of[crew_id]}"


@pytest.mark.parametrize("path", sorted(EXAMPLES.glob("*.json")), ids=lambda p: p.name)
def test_no_example_tells_the_agent_to_pass_execution_inputs(path: Path) -> None:
    """The tools read their settings from their configuration, not from arguments.

    A task that said "you have measures_json in the execution inputs, call the
    tool with all of these" made the agent pass the literal text
    `{{EXECUTION_INPUTS.measures_json}}`, and the generator answered "Invalid
    JSON input" (seen in a real run on 2026-12-07). The examples tell the agent
    to call the tool with no arguments instead.
    """
    text = path.read_text(encoding="utf-8").lower()

    assert "execution inputs" not in text
    assert "execution_inputs" not in text


TEMPLATE = EXAMPLES.parents[2] / "packaging" / "kasal" / "sdk" / "templates" / "kasal.yml"


def _scaffold_definitions() -> list[Path]:
    """The crew and flow files the scaffold's ``kasal.yml`` runs, as the examples ship them."""
    names = re.findall(
        r"^\s*definition:\s*(?:crews|flows)/(\S+\.json)\s*$",
        TEMPLATE.read_text(encoding="utf-8"),
        re.M,
    )
    return [EXAMPLES / name for name in sorted(set(names))]


def test_the_scaffold_runs_shipped_definitions():
    paths = _scaffold_definitions()
    assert len(paths) >= 7
    assert all(path.is_file() for path in paths)


@pytest.mark.parametrize("path", _scaffold_definitions(), ids=lambda p: p.name)
def test_no_scaffold_definition_asks_to_configure_before_running(path: Path) -> None:
    """A headless run has no one to configure a tool: the configuration is set.

    "Before running, configure the tool config with:" made the mapper agent ask for
    catalog, schema and title instead of calling its tool (a real run on 2026-12-10), so
    the dashboard steps stopped there. The tasks say the configuration is already set.
    """
    text = path.read_text(encoding="utf-8").lower()
    assert not re.search(r"before running\W+(?:\w+\W+){0,3}configure", text)
    assert "configure the tool config" not in text


@pytest.mark.parametrize("path", CREW_FILES, ids=lambda p: p.name)
def test_example_crews_do_not_persist_tool_output_as_memory(path: Path):
    """Every example crew is tool-only: memory stays off at crew, task and agent.

    With memory on, each run's tool output (a deployer result can be ~0.5 MB) was
    recalled into the next run's prompt. These agents call one tool immediately
    and reason across no steps, so memory has nothing to carry.
    """
    crew = _load(path)
    assert crew.get("memory") is False, path.name
    for node in crew["nodes"]:
        data = node.get("data", {})
        if data.get("type") in ("agent", "task"):
            assert data.get("memory") in (False, None), (path.name, node["id"])
