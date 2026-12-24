"""The real backend, booted in-process through ``local_app``, driven by the client.

Opt-in: set ``KASAL_SDK_LOCAL_APP_TEST=1``. It boots the whole app (10-20 s),
starts a run in a child process and waits for it, so it is too slow and too
heavy for every test run. It needs no credentials: with none, the run ends as
FAILED because no model can be called, which is still the full path (import,
enable tools, run a saved crew by id, poll, read back, write the outputs), and
the cause is in the log the runner points a user to.

The app is driven from a separate Python process, for two reasons. A run's
child process imports the parent's ``__main__`` again, so the driver must be a
script with a main guard, which a pytest worker is not. And the backend reads
its settings at import, so it must not be the copy this test session may have
imported already.
"""

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[5]
EXAMPLES = REPO / "src" / "docs" / "examples"
CREW = EXAMPLES / "crew_ucmv_pipeline_config_generator.json"
FLOW = EXAMPLES / "flow_ucmv_full_pipeline.json"
FLOW_CREWS = (
    EXAMPLES / "crew_ucmv_pipeline_config_generator.json",
    EXAMPLES / "crew_uc_metric_view_generator.json",
    EXAMPLES / "crew_ucmv_quality_validator.json",
    EXAMPLES / "crew_genie_space_generator.json",
)

opt_in = pytest.mark.skipif(
    os.environ.get("KASAL_SDK_LOCAL_APP_TEST") != "1",
    reason="boots the whole backend; set KASAL_SDK_LOCAL_APP_TEST=1 to run",
)

DRIVER = """
import asyncio, json, sys, uuid
from pathlib import Path

sys.path.insert(0, sys.argv[1])  # <repo>/packaging

from kasal.sdk.artifacts import write_run_outputs
from kasal.sdk.client import KasalClient
from kasal.sdk.errors import ExistsError, KasalError
from kasal.sdk.definitions import load_definition, required_tool_ids
from kasal.sdk.transport import TransportError, local_app


async def main(crew_file: Path, work: Path) -> dict:
    facts = {}
    defn = load_definition(crew_file)
    async with local_app(work / "data") as http:
        client = KasalClient(http)
        # The two questions the runner asks before it changes anything.
        facts["missing_tools_at_first"] = await client.missing_tools(required_tool_ids(defn))
        facts["existing_at_first"] = await client.find_existing(crews=[defn.name], flow="No such flow")
        facts["tools_enabled_first"] = await client.ensure_tools(required_tool_ids(defn))
        facts["tools_enabled_again"] = await client.ensure_tools(required_tool_ids(defn))
        facts["missing_tools_once_enabled"] = await client.missing_tools(required_tool_ids(defn))

        first = await client.import_crew(defn)
        facts["existing_once_imported"] = await client.find_existing(
            crews=[defn.name, "No such crew"], flow="No such flow"
        )
        crew = await client.request("GET", f"/crews/{first.crew_id}")
        facts["crew_name"] = crew["name"]
        facts["agent_rows"] = len(crew["agent_ids"])
        facts["task_rows"] = len(crew["task_ids"])
        task = await client.request("GET", f"/tasks/{crew['task_ids'][0]}")
        facts["task_tool_configs"] = sorted(task.get("tool_configs") or {})
        facts["task_agent_is_the_crews"] = task.get("agent_id") == crew["agent_ids"][0]

        second = await client.import_crew(defn)
        again = await client.request("GET", f"/crews/{second.crew_id}")
        facts["same_crew_after_reimport"] = second.crew_id == first.crew_id
        facts["same_agent_rows_after_reimport"] = again["agent_ids"] == crew["agent_ids"]
        facts["same_task_rows_after_reimport"] = again["task_ids"] == crew["task_ids"]
        facts["agents_after_reimport"] = len(await client.request("GET", "/agents"))
        facts["tasks_after_reimport"] = len(await client.request("GET", "/tasks"))

        try:
            await client.import_crew(defn, replace=False)
            facts["import_without_replace"] = "imported"
        except ExistsError as error:
            facts["import_without_replace"] = [error.kind, error.name, error.existing_id == first.crew_id]
        unchanged = await client.request("GET", f"/crews/{first.crew_id}")
        facts["untouched_when_refused"] = unchanged["task_ids"] == crew["task_ids"]

        try:
            await client.run_crew(str(uuid.uuid4()))
            facts["unknown_crew"] = "started"
        except KasalError as error:
            facts["unknown_crew"] = [error.status_code, error.detail]

        execution_id = await client.run_crew(second.crew_id, inputs={})
        seen = []
        record = await client.wait(execution_id, poll_seconds=1, timeout_seconds=240, on_status=seen.append)
        facts["statuses"] = seen
        facts["final_status"] = record.get("status")
        facts["error"] = str(record.get("error") or "")[:400]
        facts["record_crew_id"] = str(record.get("crew_id"))
        facts["crew_id"] = second.crew_id
        traces = await client.traces(execution_id)
        history = await client.history(execution_id)
        written = write_run_outputs(work / "out", execution=record, history=history, traces=traces)
        facts["files"] = sorted(str(p.relative_to((work / "out").resolve())) for p in written.files)
        facts["skipped"] = list(written.skipped)
    log = work / "data" / "logs" / "crew.log"
    facts["crew_log_names_the_cause"] = (
        log.is_file() and "No Databricks credentials" in log.read_text(errors="replace")
    )
    try:
        async with local_app(work / "another"):
            facts["second_app_elsewhere"] = "started"
    except TransportError as error:
        facts["second_app_elsewhere"] = str(error)[:200]
    return facts


if __name__ == "__main__":  # a run's child process imports this file again
    result = asyncio.run(main(Path(sys.argv[2]), Path(sys.argv[3])))
    print("FACTS " + json.dumps(result))
"""

FLOW_DRIVER = """
import asyncio, json, sys
from pathlib import Path

sys.path.insert(0, sys.argv[1])  # <repo>/packaging

from kasal.sdk.client import KasalClient
from kasal.sdk.errors import ApprovalRequired, KasalError
from kasal.sdk.definitions import load_definition, required_tool_ids
from kasal.sdk.transport import local_app


def walk(value):
    if isinstance(value, dict):
        yield value
        for item in value.values():
            yield from walk(item)
    elif isinstance(value, list):
        for item in value:
            yield from walk(item)


async def exists(client, path):
    try:
        await client.request("GET", path)
        return True
    except KasalError:
        return False


async def main(flow_file: Path, crew_files: list, work: Path) -> dict:
    facts = {}
    flow = load_definition(flow_file)
    crews = [load_definition(path) for path in crew_files]
    tools = sorted({tool for crew in crews for tool in required_tool_ids(crew)})
    async with local_app(work / "data") as http:
        client = KasalClient(http)
        facts["tools_enabled"] = await client.ensure_tools(tools)
        imported = [await client.import_crew(crew) for crew in crews]
        facts["crew_ids_are_new"] = all(c.crew_id != c.source_id for c in imported)

        flow_id = await client.import_flow(flow, imported)
        saved = await client.request("GET", f"/flows/{flow_id}")
        body = {k: saved.get(k) for k in ("nodes", "edges", "flow_config")}
        crew_ids, task_ids = set(), set()
        for item in walk(body):
            if item.get("crewId"):
                crew_ids.add(str(item["crewId"]))
            if item.get("taskId"):
                task_ids.add(str(item["taskId"]))
            for key in ("allTasks", "selectedTasks", "tasks"):
                for task in item.get(key) or []:
                    if isinstance(task, dict) and task.get("id"):
                        task_ids.add(str(task["id"]))
            for key in ("listenToTaskIds", "targetTaskIds"):
                task_ids.update(str(t) for t in item.get(key) or [])
        facts["flow_crew_ids"] = sorted(crew_ids)
        facts["imported_crew_ids"] = sorted(c.crew_id for c in imported)
        facts["flow_task_count"] = len(task_ids)
        facts["imported_task_ids_cover_flow"] = task_ids <= {
            t for c in imported for t in c.task_ids.values()
        }
        facts["crews_exist"] = [await exists(client, f"/crews/{c}") for c in sorted(crew_ids)]
        facts["tasks_exist"] = [await exists(client, f"/tasks/{t}") for t in sorted(task_ids)]
        facts["old_ids_left"] = sorted(
            old for old in (c.source_id for c in imported) if old in json.dumps(body)
        )

        again = await client.import_flow(flow, imported)
        facts["same_flow_after_reimport"] = again == flow_id
        facts["flows_named_so"] = sum(
            1 for f in await client.request("GET", "/flows") if f.get("name") == saved["name"]
        )

        execution_id = await client.run_flow(flow_id, inputs={})
        seen = []
        try:
            record = await client.wait(
                execution_id, poll_seconds=1, timeout_seconds=240, on_status=seen.append
            )
            facts["outcome"] = "terminal"
            facts["final_status"] = record.get("status")
            facts["error"] = str(record.get("error") or "")[:400]
            facts["record_flow_id"] = str(record.get("flow_id"))
            log = work / "data" / "logs" / "flow.log"
            facts["flow_log_names_the_cause"] = (
                log.is_file()
                and "No Databricks credentials" in log.read_text(errors="replace")
            )
        except ApprovalRequired as gate:
            facts["outcome"] = "approval"
            facts["gate"] = str(gate)[:300]
            await client.stop(execution_id)
        facts["statuses"] = seen
        facts["flow_id"] = flow_id
    return facts


if __name__ == "__main__":  # a run's child process imports this file again
    result = asyncio.run(
        main(Path(sys.argv[2]), [Path(p) for p in sys.argv[4:]], Path(sys.argv[3]))
    )
    print("FACTS " + json.dumps(result))
"""


def _drive(tmp_path: Path, driver_text: str, *arguments: str) -> dict:
    """Run a driver script in its own process, without any credentials, and
    return the facts it printed."""
    driver = tmp_path / "driver.py"
    driver.write_text(driver_text)
    home = tmp_path / "home"
    home.mkdir()
    # No credentials and no user configuration reach the run: the home directory
    # is empty (no ~/.databrickscfg, no ~/.kasal) and every DATABRICKS_* is gone.
    env = {k: v for k, v in os.environ.items() if not k.startswith("DATABRICKS_")}
    env.update(HOME=str(home), USERPROFILE=str(home))
    env.pop("PYTHONPATH", None)

    done = subprocess.run(
        [sys.executable, str(driver), str(REPO / "packaging"), *arguments],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        timeout=400,
        check=False,
    )
    lines = [line for line in done.stdout.splitlines() if line.startswith("FACTS ")]
    assert (
        done.returncode == 0 and lines
    ), f"driver failed:\n{done.stdout[-2000:]}\n{done.stderr[-4000:]}"
    assert (tmp_path / "data" / "kasal.db").is_file()
    assert not (home / ".kasal").exists()
    return dict(json.loads(lines[-1].removeprefix("FACTS ")))


@pytest.mark.integration
@pytest.mark.slow
@pytest.mark.timeout(420)
@opt_in
def test_a_crew_file_is_imported_and_run_in_process(tmp_path):
    facts = _drive(tmp_path, DRIVER, str(CREW), str(tmp_path))

    # What a run on a deployed server asks before it changes anything: a tool
    # that is not enabled is named, a crew that is not there is not found.
    assert facts["missing_tools_at_first"] == ["90"]
    assert facts["existing_at_first"] == []
    assert facts["tools_enabled_first"] == [
        "90"
    ], "a fresh install does not enable the tool for this workspace"
    assert facts["missing_tools_once_enabled"] == []
    assert facts["existing_once_imported"] == [
        "crew 'UCMV — Generate Pipeline Config (API-Direct)'"
    ]
    assert facts["tools_enabled_again"] == []
    assert facts["crew_name"] == "UCMV — Generate Pipeline Config (API-Direct)"
    assert facts["agent_rows"] == 1 and facts["task_rows"] == 1
    assert facts["task_tool_configs"] == ["Pipeline Config Generator"]
    assert facts["task_agent_is_the_crews"] is True
    assert facts["same_crew_after_reimport"] is True
    # In place: the rows keep their ids, so a saved flow that names this crew's
    # task still finds it after the crew is imported again.
    assert facts["same_agent_rows_after_reimport"] is True
    assert facts["same_task_rows_after_reimport"] is True
    assert facts["agents_after_reimport"] == 1 and facts["tasks_after_reimport"] == 1
    assert facts["import_without_replace"] == [
        "crew",
        "UCMV — Generate Pipeline Config (API-Direct)",
        True,
    ], "an existing crew was replaced although replace was off"
    assert facts["untouched_when_refused"] is True
    assert (
        facts["unknown_crew"][0] == 404 and "rew" in facts["unknown_crew"][1]
    ), "the run route answers"
    assert facts["statuses"][0] in ("PENDING", "PREPARING", "RUNNING")
    assert facts["final_status"] == "FAILED", facts["error"]
    assert facts["error"], "a failed run says something"
    assert facts[
        "crew_log_names_the_cause"
    ], "crew.log does not name the missing credentials"
    assert (
        facts["record_crew_id"] == facts["crew_id"]
    ), "the run is linked to the saved crew"
    # No traces.jsonl: a run that fails while it is prepared records none.
    assert facts["files"] == ["result.json"]
    assert facts["skipped"] == []
    assert (
        "already runs Kasal" in facts["second_app_elsewhere"]
    ), "one process, one data folder: the backend reads its database path once"


@pytest.mark.integration
@pytest.mark.slow
@pytest.mark.timeout(420)
@opt_in
def test_a_flow_file_is_imported_with_its_crews_and_started_in_process(tmp_path):
    """The UCMV flow example and its four crew files, from the shipped examples.

    Without credentials the first crew cannot reach Power BI or a model, so the
    run ends before any approval gate; what this proves is the path up to it:
    the saved flow names only rows that exist in this installation.
    """
    facts = _drive(
        tmp_path, FLOW_DRIVER, str(FLOW), str(tmp_path), *map(str, FLOW_CREWS)
    )

    assert facts["tools_enabled"] == ["86", "90", "91", "92"]
    assert facts["crew_ids_are_new"] is True
    assert facts["flow_crew_ids"] == facts["imported_crew_ids"]
    assert len(facts["flow_crew_ids"]) == 4
    assert facts["flow_task_count"] == 4
    assert facts["imported_task_ids_cover_flow"] is True
    assert all(facts["crews_exist"]) and all(facts["tasks_exist"])
    assert facts["old_ids_left"] == [], "the saved flow still names ids of the file"
    assert facts["same_flow_after_reimport"] is True
    assert facts["flows_named_so"] == 1
    # No credentials: the first crew cannot call a model, so the flow fails
    # before its first approval gate.
    assert facts["outcome"] == "terminal", facts
    assert facts["final_status"] == "FAILED", facts["error"]
    assert facts["record_flow_id"] == facts["flow_id"]
    assert facts[
        "flow_log_names_the_cause"
    ], "flow.log does not name the missing credentials"
