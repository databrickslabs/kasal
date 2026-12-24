"""The headless runner when a crew or flow of the same name already exists.

What a run may replace, what it refuses before anything is written, and what
happens to a crew that another run saved meanwhile. The fakes and the project
builders are the ones in ``test_sdk_runner``.
"""

from pathlib import Path
from typing import Any

import pytest

from kasal.sdk import runner
from kasal.sdk.client import ImportedCrew
from kasal.sdk.errors import ExistsError
from kasal.sdk.settings import load_settings
from tests.unit.packaging.test_sdk_runner import (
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
