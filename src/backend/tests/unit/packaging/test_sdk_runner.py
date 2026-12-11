"""The headless runner: `run` over a settings file.

No backend and no network: the client is a fake that records what the runner
asks of it and answers like the server would. The output writer is the real
one, so what a test finds on disk is what a user would find.
"""

import asyncio
import json
from pathlib import Path
from typing import Any

import pytest

from kasal.sdk import runner
from kasal.sdk.client import ApprovalRequired, ExistsError, ImportedCrew, KasalError
from kasal.sdk.secrets import Resolver
from kasal.sdk.settings import SettingsError, load_settings

SECRET = "s3cr3t-value-never-shown"
ENV_SECRET = "t0ken-from-the-environment"
TYPED_IN = 'pa"ss\\word-with-quotes'
TOOL = "Pipeline Config Generator"


def crew_json(
    name: str = "Config crew",
    crew_id: str = "crew-1",
    tool: str = "90",
    *,
    tool_configs: dict[str, Any] | None = None,
    description: str = "Call the tool.",
) -> dict[str, Any]:
    return {
        "id": crew_id,
        "name": name,
        "nodes": [
            {
                "id": "agent-a1",
                "type": "agentNode",
                "data": {"label": "Agent", "role": "r", "goal": "g", "tools": [tool]},
            },
            {
                "id": "task-t1",
                "type": "taskNode",
                "data": {
                    "label": "Task",
                    "description": description,
                    "expected_output": "json",
                    "tools": [tool],
                    "tool_configs": tool_configs or {},
                },
            },
        ],
        "edges": [{"id": "e1", "source": "agent-a1", "target": "task-t1"}],
    }


def flow_json(crew_ids: list[tuple[str, str]], *, gate: bool = False) -> dict[str, Any]:
    return {
        "id": "flow-1",
        "name": "Example flow",
        "nodes": [
            {
                "id": f"crew-node-{index}",
                "type": "crewNode",
                "data": {"crewId": crew_id, "crewName": crew_name},
            }
            for index, (crew_id, crew_name) in enumerate(crew_ids)
        ],
        "edges": [{"id": "f1", "data": {"hitl": {"enabled": gate, "message": "ok?"}}}],
        "flow_config": {"name": "Example flow"},
    }


def write_project(
    tmp_path: Path, runs: str, *, server: str = "", **files: dict[str, Any]
) -> Path:
    for name, content in files.items():
        target = tmp_path / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(json.dumps(content), encoding="utf-8")
    settings = tmp_path / "kasal.yml"
    settings.write_text(
        "version: 1\n"
        + (f"server:\n  url: {server}\n" if server else "")
        + "secrets:\n  scope: example\n  keys:\n    client_secret: client-secret\n"
        "variables:\n  catalog: main\n"
        "output_dir: out\n"
        f"runs:\n{runs}",
        encoding="utf-8",
    )
    return settings


def resolver_for(settings: Any) -> Resolver:
    return Resolver(
        settings,
        env={"EXAMPLE_TOKEN": ENV_SECRET},
        secret_reader=lambda _key: SECRET,
    )


class FakeClient:
    """Answers like the server; `statuses` maps a crew name to how its run ends."""

    def __init__(self, statuses: dict[str, str] | None = None) -> None:
        self.statuses = statuses or {}
        self.calls: list[tuple[str, Any]] = []
        self.asked: list[tuple[str, Any]] = []
        self.imported: list[Any] = []
        self.started: dict[str, str] = {}
        self.run_timeouts: dict[str, Any] = {}
        self.history_rows: dict[str, list[dict[str, Any]]] = {}
        self.results: dict[str, Any] = {}
        self.raise_on_wait: BaseException | None = None
        self.record_error = "Failed to prepare crew"
        self.stop_answer: dict[str, Any] = {"status": "STOPPING"}
        self.existing: list[str] = []  # crew / flow names already on the server
        self.not_enabled: list[str] = []  # tool ids the workspace has switched off
        self.unreadable: set[str] = set()  # "history" / "traces" answer 503

    # Read-only questions: recorded apart, so a test can assert on `calls`
    # that nothing was WRITTEN.
    async def find_existing(self, *, crews: Any, flow: Any = None) -> list[str]:
        self.asked.append(("find_existing", (list(crews), flow)))
        found = [f"crew {name!r}" for name in crews if name in self.existing]
        if flow and flow in self.existing:
            found.append(f"flow {flow!r}")
        return found

    async def missing_tools(self, tool_ids: Any) -> list[str]:
        self.asked.append(("missing_tools", list(tool_ids)))
        return [tool for tool in tool_ids if tool in self.not_enabled]

    async def ensure_tools(self, tool_ids: Any) -> list[str]:
        self.calls.append(("ensure_tools", list(tool_ids)))
        return list(tool_ids)

    async def import_crew(self, defn: Any, *, replace: bool = True) -> ImportedCrew:
        self.calls.append(("import_crew", (defn.name, replace)))
        self.imported.append(defn)
        return ImportedCrew(
            crew_id=f"id-{defn.name}",
            name=defn.name,
            agent_ids={},
            task_ids={},
            source_id=str(defn.raw.get("id") or ""),
        )

    async def import_flow(self, defn: Any, crews: Any, *, replace: bool = True) -> str:
        self.calls.append(("import_flow", ([crew.name for crew in crews], replace)))
        return f"flow-{defn.name}"

    async def run_crew(
        self, crew_id: str, *, inputs: Any = None, model: Any = None, **options: Any
    ) -> str:
        self.calls.append(("run_crew", (crew_id, dict(inputs or {}), model)))
        execution_id = f"exec-{len(self.started) + 1}"
        self.started[execution_id] = crew_id.removeprefix("id-")
        self.run_timeouts[execution_id] = options.get("run_timeout_seconds")
        return execution_id

    async def run_flow(
        self, flow_id: str, *, inputs: Any = None, model: Any = None, **options: Any
    ) -> str:
        self.calls.append(("run_flow", (flow_id, dict(inputs or {}), model)))
        execution_id = f"exec-{len(self.started) + 1}"
        self.started[execution_id] = flow_id.removeprefix("flow-")
        self.run_timeouts[execution_id] = options.get("run_timeout_seconds")
        return execution_id

    def _record(self, execution_id: str) -> dict[str, Any]:
        status = self.statuses.get(self.started[execution_id], "COMPLETED")
        record: dict[str, Any] = {"execution_id": execution_id, "status": status}
        if status != "COMPLETED":
            record["error"] = self.record_error
        if execution_id in self.results:
            record["result"] = self.results[execution_id]
        return record

    async def wait(self, execution_id: str, **options: Any) -> dict[str, Any]:
        self.calls.append(("wait", (execution_id, options["auto_approve"])))
        if self.raise_on_wait is not None:
            raise self.raise_on_wait
        record = self._record(execution_id)
        options["on_status"]("RUNNING")
        options["on_status"](record["status"])
        return record

    async def execution(self, execution_id: str) -> dict[str, Any]:
        return self._record(execution_id)

    async def history(self, execution_id: str) -> list[dict[str, Any]]:
        if "history" in self.unreadable:
            raise KasalError(503, "service unavailable")
        return self.history_rows.get(execution_id, [])

    async def traces(self, execution_id: str) -> list[dict[str, Any]]:
        if "traces" in self.unreadable:
            raise KasalError(503, "service unavailable")
        return [{"event_type": "crew_started", "job_id": execution_id}]

    async def stop(self, execution_id: str) -> dict[str, Any]:
        self.calls.append(("stop", execution_id))
        return self.stop_answer


def execute(
    settings: Any, names: list[str], client: FakeClient, **options: Any
) -> tuple[list, list[str]]:
    events: list[str] = []
    outcomes = asyncio.run(
        runner.run(
            settings,
            names,
            client=client,  # type: ignore[arg-type]
            on_event=events.append,
            resolver=resolver_for(settings),
            **options,
        )
    )
    return outcomes, events


def config_row(config: dict[str, Any]) -> dict[str, Any]:
    return {
        "target_format": "pipeline_config",
        "output_data": {"proposed_config": config},
    }


def views_row(
    yaml: dict[str, str], sql: dict[str, str] | None = None
) -> dict[str, Any]:
    return {
        "target_format": "uc_metrics",
        "output_data": {"yaml": yaml, "sql": sql or {}},
    }


TWO_RUNS = (
    "  config:\n"
    "    definition: crews/config.json\n"
    "    tool_configs:\n"
    f"      {TOOL}:\n"
    "        catalog: ${var:catalog}\n"
    "        client_secret: ${secret:client_secret}\n"
    "  generate:\n"
    "    definition: crews/generate.json\n"
    "    model: example-model\n"
    "    inputs:\n"
    "      topic: sales\n"
    "    tool_configs:\n"
    "      UC Metric View Generator:\n"
    "        config_json: ${output:config/pipeline_config.json}\n"
)
TWO_CREWS = {
    "crews/config.json": crew_json("Config crew", "crew-1", "90"),
    "crews/generate.json": crew_json(
        "Generate crew", "crew-2", "86", description="About {topic}."
    ),
}


@pytest.fixture
def two_runs(tmp_path: Path) -> Any:
    return load_settings(write_project(tmp_path, TWO_RUNS, **TWO_CREWS), env={})


def files_under(folder: Path) -> list[Path]:
    return [path for path in folder.rglob("*") if path.is_file()]


# ----------------------------------------------------------- order, values


def test_runs_execute_in_the_order_named(two_runs: Any) -> None:
    client = FakeClient()
    client.history_rows["exec-1"] = [config_row({"switch_decompositions": {}})]

    outcomes, _ = execute(two_runs, ["config", "generate"], client)

    assert [o.name for o in outcomes] == ["config", "generate"]
    assert all(o.ok for o in outcomes)
    assert [c[1][0] for c in client.calls if c[0] == "import_crew"] == [
        "Config crew",
        "Generate crew",
    ]
    assert ("ensure_tools", ["90"]) in client.calls


def test_values_are_merged_into_the_task_before_the_import(two_runs: Any) -> None:
    client = FakeClient()

    execute(two_runs, ["config"], client)

    task = client.imported[0].raw["nodes"][1]["data"]
    assert task["tool_configs"][TOOL] == {"catalog": "main", "client_secret": SECRET}


def test_a_later_run_reads_the_file_an_earlier_run_wrote(two_runs: Any) -> None:
    client = FakeClient()
    client.history_rows["exec-1"] = [config_row({"fact_tables": ["sales"]})]

    outcomes, _ = execute(two_runs, ["config", "generate"], client)

    assert all(o.ok for o in outcomes)
    handed_over = client.imported[1].raw["nodes"][1]["data"]["tool_configs"][
        "UC Metric View Generator"
    ]["config_json"]
    assert json.loads(handed_over) == {"fact_tables": ["sales"]}


def test_the_hand_off_follows_another_output_folder(
    two_runs: Any, tmp_path: Path
) -> None:
    """`--out` moves the output; a run must read the file where it now is."""
    import dataclasses

    elsewhere = dataclasses.replace(two_runs, output_dir=tmp_path / "build")
    client = FakeClient()
    client.history_rows["exec-1"] = [config_row({"moved": True})]
    events: list[str] = []

    outcomes = asyncio.run(
        runner.run(
            elsewhere,
            ["config", "generate"],
            client=client,  # type: ignore[arg-type]
            on_event=events.append,
            resolver=Resolver(
                elsewhere,
                env={},
                secret_reader=lambda _key: SECRET,
                output_dir=elsewhere.output_dir,
            ),
        )
    )

    assert all(o.ok for o in outcomes), events
    assert (tmp_path / "build" / "config" / "pipeline_config.json").is_file()
    assert not (tmp_path / "out").exists()


def test_inputs_and_model_reach_the_run(two_runs: Any) -> None:
    client = FakeClient()
    client.history_rows["exec-1"] = [config_row({"fact_tables": []})]

    execute(two_runs, ["config", "generate"], client)

    assert ("run_crew", ("id-Generate crew", {"topic": "sales"}, "example-model")) in (
        client.calls
    )


def test_each_run_is_sent_its_timeout_minutes_as_seconds(two_runs: Any) -> None:
    client = FakeClient()
    client.history_rows["exec-1"] = [config_row({"fact_tables": []})]

    execute(two_runs, ["config", "generate"], client)

    assert client.run_timeouts
    assert set(client.run_timeouts.values()) == {120 * 60}


def test_a_flow_imports_its_crews_then_itself(tmp_path: Path) -> None:
    path = write_project(
        tmp_path,
        "  pipeline:\n"
        "    definition: flow.json\n"
        "    crews: [one.json, two.json]\n"
        "    auto_approve: true\n"
        "    tool_configs:\n"
        f"      {TOOL}:\n"
        "        catalog: ${var:catalog}\n",
        **{
            "flow.json": flow_json([("crew-1", "One"), ("crew-2", "Two")], gate=True),
            "one.json": crew_json("One", "crew-1", "90"),
            "two.json": crew_json("Two", "crew-2", "86"),
        },
    )
    settings = load_settings(path, env={})
    client = FakeClient()

    outcomes, _ = execute(settings, ["pipeline"], client)

    assert outcomes[0].ok
    assert ("ensure_tools", ["90", "86"]) in client.calls
    assert ("import_flow", (["One", "Two"], True)) in client.calls
    assert ("wait", ("exec-1", True)) in client.calls
    # The overlay reaches the crew that uses the tool, and only that one.
    one, two = (
        crew.raw["nodes"][1]["data"]["tool_configs"] for crew in client.imported
    )
    assert one == {TOOL: {"catalog": "main"}}
    assert two == {}


def test_run_needs_a_name_and_a_known_one(two_runs: Any) -> None:
    with pytest.raises(SettingsError, match="at least one run"):
        asyncio.run(runner.run(two_runs, [], client=FakeClient()))  # type: ignore[arg-type]
    with pytest.raises(SettingsError, match="no run named 'nope'"):
        asyncio.run(runner.run(two_runs, ["nope"], client=FakeClient()))  # type: ignore[arg-type]


# ------------------------------------------------- replacing what is saved


def test_an_in_process_run_replaces_what_its_own_data_folder_holds(
    two_runs: Any,
) -> None:
    client = FakeClient()

    execute(two_runs, ["config"], client)

    assert ("import_crew", ("Config crew", True)) in client.calls


def test_a_deployed_server_is_not_overwritten_unless_asked(tmp_path: Path) -> None:
    path = write_project(
        tmp_path,
        "  config:\n    definition: crews/config.json\n",
        server="https://kasal.example.com",
        **TWO_CREWS,
    )
    remote = load_settings(path, env={})

    default, asked = FakeClient(), FakeClient()
    execute(remote, ["config"], default)
    execute(remote, ["config"], asked, replace=True)

    assert ("import_crew", ("Config crew", False)) in default.calls
    assert ("import_crew", ("Config crew", True)) in asked.calls


def test_an_existing_crew_refuses_the_run_before_anything_is_written(
    two_runs: Any,
) -> None:
    client = FakeClient()
    client.existing = ["Config crew"]

    outcomes, events = execute(two_runs, ["config"], client, replace=False)

    assert outcomes[0].status == runner.REFUSED
    assert "crew 'Config crew'" in (outcomes[0].error or "")
    assert "--replace" in (outcomes[0].error or "")
    assert "nothing was changed" in (outcomes[0].error or "")
    assert client.calls == []  # no tool enabled, nothing imported, nothing started
    assert any("refused" in event for event in events)


def test_a_flow_checks_every_name_before_the_first_crew_is_saved(
    tmp_path: Path,
) -> None:
    """A flow whose LAST crew (or the flow itself) exists must not leave the
    crews before it imported with nothing to run them."""
    path = write_project(
        tmp_path,
        "  pipeline:\n    definition: flow.json\n    crews: [one.json, two.json]\n",
        server="https://kasal.example.com",
        **{
            "flow.json": flow_json([("crew-1", "One"), ("crew-2", "Two")]),
            "one.json": crew_json("One", "crew-1", "90"),
            "two.json": crew_json("Two", "crew-2", "86"),
        },
    )
    settings = load_settings(path, env={})
    client = FakeClient()
    client.existing = ["Two", "Example flow"]

    outcomes, _ = execute(settings, ["pipeline"], client)

    assert outcomes[0].status == runner.REFUSED
    assert client.asked[0] == ("find_existing", (["One", "Two"], "Example flow"))
    assert "crew 'Two', flow 'Example flow'" in (outcomes[0].error or "")
    assert client.calls == []


def test_a_crew_saved_meanwhile_is_still_a_refusal(two_runs: Any) -> None:
    """Found only when the import ran: another client saved the name in between."""
    client = FakeClient()

    async def refuse(_defn: Any, *, replace: bool = True) -> ImportedCrew:
        raise ExistsError("crew", "Config crew", "crew-on-server")

    client.import_crew = refuse  # type: ignore[method-assign]

    outcomes, _ = execute(two_runs, ["config"], client, replace=False)

    assert outcomes[0].status == runner.REFUSED
    assert "'Config crew'" in (outcomes[0].error or "")
    assert "--replace" in (outcomes[0].error or "")
    assert not any(call[0] == "run_crew" for call in client.calls)


# ------------------------------------------------- tools on a deployed server


def remote_project(tmp_path: Path) -> Any:
    path = write_project(
        tmp_path,
        "  config:\n    definition: crews/config.json\n",
        server="https://kasal.example.com",
        **TWO_CREWS,
    )
    return load_settings(path, env={})


def test_a_missing_tool_refuses_a_remote_run_and_names_it(tmp_path: Path) -> None:
    client = FakeClient()
    client.not_enabled = ["90"]

    outcomes, _ = execute(remote_project(tmp_path), ["config"], client, replace=True)

    assert outcomes[0].status == runner.REFUSED
    error = outcomes[0].error or ""
    assert "'Pipeline Config Generator' (90)" in error
    assert "--enable-tools" in error
    assert client.calls == []


def test_enable_tools_switches_them_on_for_a_remote_run(tmp_path: Path) -> None:
    client = FakeClient()
    client.not_enabled = ["90"]

    outcomes, events = execute(
        remote_project(tmp_path), ["config"], client, replace=True, enable_tools=True
    )

    assert outcomes[0].ok
    assert ("ensure_tools", ["90"]) in client.calls
    assert not any(question[0] == "missing_tools" for question in client.asked)
    assert any("enabled tool(s) 90" in event for event in events)


def test_an_in_process_run_enables_its_tools_without_asking(two_runs: Any) -> None:
    client = FakeClient()
    client.not_enabled = ["90"]

    outcomes, _ = execute(two_runs, ["config"], client)

    assert outcomes[0].ok
    assert client.asked == []
    assert ("ensure_tools", ["90"]) in client.calls


# -------------------------------------------- what only a trusted file may do


def untrusted_project(tmp_path: Path, runs: str, crew: dict[str, Any]) -> Any:
    return load_settings(
        write_project(tmp_path, runs, **{"crews/config.json": crew}), env={}
    )


def test_a_local_value_in_the_inputs_refuses_the_run_without_trust(
    tmp_path: Path,
) -> None:
    settings = untrusted_project(
        tmp_path,
        "  config:\n    definition: crews/config.json\n"
        "    inputs:\n      note: ${env:EXAMPLE_TOKEN}\n",
        crew_json(),
    )
    client = FakeClient()

    outcomes, _ = execute(settings, ["config"], client)

    assert outcomes[0].status == runner.REFUSED
    assert "${env:EXAMPLE_TOKEN}" in (outcomes[0].error or "")
    assert "--trust" in (outcomes[0].error or "")
    assert ENV_SECRET not in (outcomes[0].error or "")
    assert client.calls == [] and client.asked == []


def test_trust_lets_the_same_run_start(tmp_path: Path) -> None:
    settings = untrusted_project(
        tmp_path,
        "  config:\n    definition: crews/config.json\n"
        "    inputs:\n      note: ${env:EXAMPLE_TOKEN}\n",
        crew_json(),
    )
    client = FakeClient()

    outcomes, _ = execute(settings, ["config"], client, trust=True)

    assert outcomes[0].ok
    assert ("run_crew", ("id-Config crew", {"note": ENV_SECRET}, None)) in client.calls


def test_a_crew_that_executes_code_is_refused_without_trust(tmp_path: Path) -> None:
    crew = crew_json()
    crew["nodes"][0]["data"]["allow_code_execution"] = True
    settings = untrusted_project(
        tmp_path, "  config:\n    definition: crews/config.json\n", crew
    )
    client = FakeClient()

    outcomes, _ = execute(settings, ["config"], client)

    assert outcomes[0].status == runner.REFUSED
    assert "allow_code_execution" in (outcomes[0].error or "")
    assert client.calls == []


# ------------------------------------------------------------ how it ended


def test_a_failed_run_stops_the_ones_after_it(two_runs: Any) -> None:
    client = FakeClient({"Config crew": "FAILED"})

    outcomes, events = execute(two_runs, ["config", "generate"], client)

    assert [(o.name, o.status) for o in outcomes] == [("config", "FAILED")]
    assert not any(
        call[0] == "import_crew" and call[1][0] == "Generate crew"
        for call in client.calls
    )
    assert any("skipping generate" in event for event in events)


def test_a_failure_names_the_server_error_and_the_log_file(two_runs: Any) -> None:
    client = FakeClient({"Config crew": "FAILED"})

    outcomes, _ = execute(two_runs, ["config"], client)

    error = outcomes[0].error or ""
    assert "Failed to prepare crew" in error
    assert str(two_runs.server.data_dir / "logs" / "crew.log") in error


def test_a_failed_flow_points_at_the_flow_log(tmp_path: Path) -> None:
    path = write_project(
        tmp_path,
        "  p:\n    definition: flow.json\n    crews: [one.json]\n",
        **{
            "flow.json": flow_json([("crew-1", "One")]),
            "one.json": crew_json("One", "crew-1"),
        },
    )
    settings = load_settings(path, env={})

    outcomes, _ = execute(settings, ["p"], FakeClient({"Example flow": "FAILED"}))

    assert str(settings.server.data_dir / "logs" / "flow.log") in (
        outcomes[0].error or ""
    )


def test_a_failed_run_still_gets_its_traces(two_runs: Any) -> None:
    client = FakeClient({"Config crew": "FAILED"})

    outcomes, _ = execute(two_runs, ["config"], client)

    names = {path.name for path in outcomes[0].files}
    assert {"result.json", "traces.jsonl"} <= names


def test_a_completed_run_whose_tool_reported_an_error_has_failed(
    two_runs: Any,
) -> None:
    """The tools answer an error as text; "COMPLETED" alone would pass it as done."""
    client = FakeClient()
    client.results["exec-1"] = {"error": "warehouse_id is required for a live deploy"}

    outcomes, events = execute(two_runs, ["config", "generate"], client)

    assert [(o.name, o.status, o.ok) for o in outcomes] == [("config", "FAILED", False)]
    assert "warehouse_id is required" in (outcomes[0].error or "")
    assert "a tool reported an error" in (outcomes[0].error or "")
    assert any("skipping generate" in event for event in events)


def test_a_reference_that_cannot_be_resolved_starts_nothing(two_runs: Any) -> None:
    client = FakeClient()

    outcomes, events = execute(two_runs, ["generate"], client)

    assert outcomes[0].status == runner.NOT_STARTED
    assert "pipeline_config.json" in (outcomes[0].error or "")
    assert client.calls == []
    assert any("not started" in event for event in events)


def test_a_run_alone_reads_what_an_earlier_command_wrote(two_runs: Any) -> None:
    """`kasal run config` today, `kasal run generate` tomorrow."""
    yesterday = FakeClient()
    yesterday.history_rows["exec-1"] = [config_row({"from": "yesterday"})]
    execute(two_runs, ["config"], yesterday)
    today = FakeClient()

    outcomes, _ = execute(two_runs, ["generate"], today)

    assert outcomes[0].ok
    handed_over = today.imported[0].raw["nodes"][1]["data"]["tool_configs"][
        "UC Metric View Generator"
    ]["config_json"]
    assert json.loads(handed_over) == {"from": "yesterday"}


@pytest.mark.parametrize("what", ["history", "traces"])
def test_a_result_that_cannot_be_read_back_is_an_error_not_a_success(
    two_runs: Any, what: str
) -> None:
    """Without the stored result there is no pipeline_config.json; reporting the
    run as done would hand the next run nothing, or last week's file."""
    client = FakeClient()
    client.unreadable = {what}

    outcomes, events = execute(two_runs, ["config", "generate"], client)

    assert [(o.name, o.status, o.ok) for o in outcomes] == [("config", "ERROR", False)]
    assert "could not read back" in (outcomes[0].error or "")
    assert "incomplete" in (outcomes[0].error or "")
    assert any("skipping generate" in event for event in events)


def test_a_server_refusal_is_reported_not_raised(two_runs: Any) -> None:
    client = FakeClient()

    async def refuse(_defn: Any, *, replace: bool = True) -> ImportedCrew:
        raise KasalError(403, "Only editors can create crews")

    client.import_crew = refuse  # type: ignore[method-assign]

    outcomes, _ = execute(two_runs, ["config"], client)

    assert outcomes[0].status == runner.NOT_STARTED
    assert "Only editors" in (outcomes[0].error or "")


def test_an_approval_gate_ends_the_run_with_what_to_do(two_runs: Any) -> None:
    client = FakeClient()
    client.raise_on_wait = ApprovalRequired("exec-1", [7])

    outcomes, _ = execute(two_runs, ["config"], client)

    assert outcomes[0].status == runner.WAITING_FOR_APPROVAL
    assert "auto_approve: true" in (outcomes[0].error or "")
    assert not any(call[0] == "stop" for call in client.calls)


def test_a_timeout_ends_the_run_with_what_the_server_did(two_runs: Any) -> None:
    client = FakeClient()
    client.raise_on_wait = TimeoutError("the run was still queued and was not stopped")

    outcomes, _ = execute(two_runs, ["config"], client)

    assert outcomes[0].status == runner.TIMED_OUT
    assert "timeout_minutes" in (outcomes[0].error or "")
    assert "still queued and was not stopped" in (outcomes[0].error or "")


def test_losing_the_server_mid_run_is_an_outcome_not_a_crash(two_runs: Any) -> None:
    client = FakeClient()
    client.raise_on_wait = KasalError(502, "bad gateway")

    outcomes, _ = execute(two_runs, ["config"], client)

    assert outcomes[0].status == runner.ERROR
    assert outcomes[0].execution_id == "exec-1"
    assert "lost contact" in (outcomes[0].error or "")


def test_an_interrupt_asks_the_server_to_stop_the_run(two_runs: Any) -> None:
    """Ctrl-C and SIGTERM cancel the task; the run on the server must not be
    left going with nobody waiting for it."""
    client = FakeClient()
    client.raise_on_wait = asyncio.CancelledError()
    events: list[str] = []

    with pytest.raises(asyncio.CancelledError):
        asyncio.run(
            runner.run(
                two_runs,
                ["config", "generate"],
                client=client,  # type: ignore[arg-type]
                on_event=events.append,
                resolver=resolver_for(two_runs),
            )
        )

    assert ("stop", "exec-1") in client.calls
    assert any("interrupted" in event for event in events)
    assert any("the run is STOPPING" in event for event in events)
    assert not any(
        call[0] == "run_crew" and "Generate" in call[1][0] for call in client.calls
    )


def test_an_outcome_as_plain_data(two_runs: Any) -> None:
    outcomes, _ = execute(two_runs, ["config"], FakeClient())

    data = outcomes[0].as_dict()

    assert data["name"] == "config" and data["ok"] is True
    assert data["status"] == "COMPLETED" and data["error"] is None
    assert all(isinstance(path, str) for path in data["files"])
    json.dumps(data)
