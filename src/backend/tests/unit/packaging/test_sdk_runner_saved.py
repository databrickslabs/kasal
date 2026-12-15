"""What a command saved itself is kept apart by kind: a crew and a flow may share a name.

A crew and a flow of the same name are different rows on the server. A flow this
command saved must not excuse a crew of that name that was already there, and
the other way round. The fake server here keeps crews and flows in two sets.
"""

from pathlib import Path
from typing import Any

from kasal.sdk import runner
from kasal.sdk.client import KasalError
from kasal.sdk.settings import load_settings

from .test_sdk_runner import FakeClient, crew_json, execute, flow_json, write_project

REMOTE = "https://kasal.example.com"


class KindAwareClient(FakeClient):
    """The server's crews and flows, by name, kept apart."""

    def __init__(
        self, crews: tuple[str, ...] = (), flows: tuple[str, ...] = ()
    ) -> None:
        super().__init__()
        self.crews = set(crews)
        self.flows = set(flows)

    async def find_existing(self, *, crews: Any, flow: Any = None) -> list[str]:
        self.asked.append(("find_existing", (list(crews), flow)))
        found = [f"crew {name!r}" for name in crews if name in self.crews]
        if flow and flow in self.flows:
            found.append(f"flow {flow!r}")
        return found


def named_flow(name: str, crew_id: str, crew_name: str) -> dict[str, Any]:
    flow = flow_json([(crew_id, crew_name)])
    flow["name"] = name
    flow["flow_config"] = {"name": name}
    return flow


def project(tmp_path: Path, runs: str, **files: dict[str, Any]) -> Any:
    return load_settings(write_project(tmp_path, runs, server=REMOTE, **files), env={})


def test_a_flow_saved_by_the_command_does_not_excuse_a_crew_of_its_name(
    tmp_path: Path,
) -> None:
    """Run 1 imports a new flow "Shared"; run 2 is a crew "Shared" already on the server."""
    settings = project(
        tmp_path,
        "  pipeline:\n    definition: flow.json\n    crews: [helper.json]\n"
        "  solo:\n    definition: solo.json\n",
        **{
            "flow.json": named_flow("Shared", "crew-h", "Helper"),
            "helper.json": crew_json("Helper", "crew-h", "90"),
            "solo.json": crew_json("Shared", "crew-s", "86"),
        },
    )
    client = KindAwareClient(crews=("Shared",))

    outcomes, _ = execute(settings, ["pipeline", "solo"], client)

    assert outcomes[0].status == "COMPLETED"
    assert outcomes[1].status == runner.REFUSED
    assert "crew 'Shared'" in (outcomes[1].error or "")
    assert ("import_crew", ("Shared", True)) not in client.calls


def test_a_crew_saved_by_the_command_does_not_excuse_a_flow_of_its_name(
    tmp_path: Path,
) -> None:
    """Run 1 imports a new crew "Shared"; run 2 is a flow "Shared" already on the server."""
    settings = project(
        tmp_path,
        "  solo:\n    definition: solo.json\n"
        "  pipeline:\n    definition: flow.json\n    crews: [helper.json]\n",
        **{
            "solo.json": crew_json("Shared", "crew-s", "86"),
            "flow.json": named_flow("Shared", "crew-h", "Helper"),
            "helper.json": crew_json("Helper", "crew-h", "90"),
        },
    )
    client = KindAwareClient(flows=("Shared",))

    outcomes, _ = execute(settings, ["solo", "pipeline"], client)

    assert outcomes[0].status == "COMPLETED"
    assert outcomes[1].status == runner.REFUSED
    assert "flow 'Shared'" in (outcomes[1].error or "")
    assert not any(call[0] == "import_flow" for call in client.calls)


def test_a_pre_existing_crew_is_refused_when_an_earlier_run_saved_a_flow_of_its_name(
    tmp_path: Path,
) -> None:
    """The earlier run's flow is the command's own; the crew "Shared" was there before."""
    settings = project(
        tmp_path,
        "  pipeline:\n    definition: flow.json\n    crews: [helper.json]\n"
        "  solo:\n    definition: solo.json\n",
        **{
            "flow.json": named_flow("Shared", "crew-h", "Helper"),
            "helper.json": crew_json("Helper", "crew-h", "90"),
            "solo.json": crew_json("Shared", "crew-s", "86"),
        },
    )
    client = KindAwareClient(crews=("Shared",))

    outcomes, _ = execute(settings, ["pipeline", "solo"], client, replace=False)

    assert outcomes[1].status == runner.REFUSED
    assert ("import_crew", ("Shared", True)) not in client.calls
    assert ("import_crew", ("Shared", False)) not in client.calls


def test_a_pre_existing_crew_named_first_in_the_command_is_refused_before_any_write(
    tmp_path: Path,
) -> None:
    settings = project(
        tmp_path,
        "  solo:\n    definition: solo.json\n",
        **{"solo.json": crew_json("Shared", "crew-s", "86")},
    )
    client = KindAwareClient(crews=("Shared",))

    outcomes, _ = execute(settings, ["solo"], client)

    assert outcomes[0].status == runner.REFUSED
    assert client.calls == []


def test_a_crew_whose_import_failed_is_not_recorded_as_saved_by_the_command(
    tmp_path: Path,
) -> None:
    """Run "first" fails on the import; run "second" is then a new name check, not ours."""
    settings = project(
        tmp_path,
        "  first:\n    definition: solo.json\n"
        "  second:\n    definition: solo.json\n",
        **{"solo.json": crew_json("Shared", "crew-s", "86")},
    )
    client = KindAwareClient()
    calls: list[bool] = []

    async def fail_once(defn: Any, *, replace: bool = True) -> Any:
        calls.append(replace)
        if len(calls) == 1:
            raise KasalError(500, "the server failed to save the crew")
        return await FakeClient.import_crew(client, defn, replace=replace)

    client.import_crew = fail_once  # type: ignore[method-assign]

    outcomes, _ = execute(settings, ["first", "second"], client, keep_going=True)

    assert outcomes[0].status == runner.NOT_STARTED
    assert calls == [False, False]


def test_a_failed_existence_check_starts_and_saves_nothing(tmp_path: Path) -> None:
    """Not knowing whether the crew is there is not the same as knowing it is not."""
    settings = project(
        tmp_path,
        "  solo:\n    definition: solo.json\n",
        **{"solo.json": crew_json("Shared", "crew-s", "86")},
    )
    client = KindAwareClient()

    async def unreadable(*, crews: Any, flow: Any = None) -> list[str]:
        raise KasalError(503, "the crew list is unavailable")

    client.find_existing = unreadable  # type: ignore[method-assign]

    outcomes, _ = execute(settings, ["solo"], client)

    assert outcomes[0].status == runner.NOT_STARTED
    assert not any(call[0] in ("import_crew", "import_flow") for call in client.calls)
