"""What a command refuses before a run starts: a credential too short to be one,
and a crew or flow the command saved itself (a later run of it may replace it)."""

import asyncio
from pathlib import Path
from typing import Any

import pytest

from kasal.sdk import runner
from kasal.sdk.client import ImportedCrew
from kasal.sdk.settings import SettingsError, load_settings

from .test_sdk_runner import (
    TOOL,
    TWO_CREWS,
    TWO_RUNS,
    FakeClient,
    crew_json,
    execute,
    flow_json,
    write_project,
)


@pytest.fixture
def two_runs(tmp_path: Path) -> Any:
    return load_settings(write_project(tmp_path, TWO_RUNS, **TWO_CREWS), env={})


# ------------------------------------- a credential too short to be one


def test_a_typed_in_credential_shorter_than_four_characters_is_not_started(
    tmp_path: Path,
) -> None:
    run = (
        "  config:\n    definition: crews/config.json\n    tool_configs:\n"
        f"      {TOOL}:\n        client_secret: q9\n"
    )
    settings = load_settings(write_project(tmp_path, run, **TWO_CREWS), env={})
    client = FakeClient()

    outcomes, _ = execute(settings, ["config"], client)

    assert outcomes[0].status == runner.NOT_STARTED
    assert "client_secret" in (outcomes[0].error or "")
    assert "4 characters" in (outcomes[0].error or "")
    assert "q9" not in (outcomes[0].error or "")
    assert client.calls == []  # nothing imported, nothing started


def test_a_credential_of_the_environment_shorter_than_four_characters_stops_the_command(
    two_runs: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("DATABRICKS_TOKEN", "x7")

    with pytest.raises(SettingsError, match="DATABRICKS_TOKEN") as raised:
        asyncio.run(runner.run(two_runs, ["config"], client=FakeClient()))  # type: ignore[arg-type]

    assert "x7" not in str(raised.value)


# ------------------------------- a crew or flow this command saved itself


class ServerKeepsImports(FakeClient):
    """A server that lists what an import saved, as the real one does."""

    async def import_crew(self, defn: Any, *, replace: bool = True) -> ImportedCrew:
        imported = await super().import_crew(defn, replace=replace)
        self.existing.append(defn.name)
        return imported

    async def import_flow(self, defn: Any, crews: Any, *, replace: bool = True) -> str:
        flow_id = await super().import_flow(defn, crews, replace=replace)
        self.existing.append(defn.name)
        return flow_id


def test_a_later_run_of_a_crew_this_command_saved_replaces_it(tmp_path: Path) -> None:
    run = (
        "  config:\n    definition: crews/config.json\n"
        "  again:\n    definition: crews/config.json\n"
    )
    settings = load_settings(
        write_project(tmp_path, run, server="https://kasal.example.com", **TWO_CREWS),
        env={},
    )
    client = ServerKeepsImports()

    outcomes, _ = execute(settings, ["config", "again"], client, replace=False)

    assert [outcome.status for outcome in outcomes] == ["COMPLETED", "COMPLETED"]
    assert [call for call in client.calls if call[0] == "import_crew"] == [
        ("import_crew", ("Config crew", False)),
        ("import_crew", ("Config crew", True)),
    ]


def test_a_later_run_of_a_flow_this_command_saved_replaces_it(tmp_path: Path) -> None:
    flow_run = "    crews: [one.json, two.json]\n"
    run = (
        f"  pipeline:\n    definition: flow.json\n{flow_run}"
        f"  again:\n    definition: flow.json\n{flow_run}"
    )
    settings = load_settings(
        write_project(
            tmp_path,
            run,
            server="https://kasal.example.com",
            **{
                "flow.json": flow_json([("crew-1", "One"), ("crew-2", "Two")]),
                "one.json": crew_json("One", "crew-1", "90"),
                "two.json": crew_json("Two", "crew-2", "86"),
            },
        ),
        env={},
    )
    client = ServerKeepsImports()

    outcomes, _ = execute(settings, ["pipeline", "again"], client, replace=False)

    assert [outcome.status for outcome in outcomes] == ["COMPLETED", "COMPLETED"]
    assert ("import_flow", (["One", "Two"], True)) in client.calls
