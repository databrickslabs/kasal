"""A model list against the fake server: what is saved there, model by model.

The real client over a fake REST API that is as strict as the routes it stands
for (fake_kasal.py), with the example crew a scaffold ships. A run's values
reach its tools only through the crew as it is saved, so what matters here is
what the server holds after the command.
"""

import asyncio
import json
from pathlib import Path
from typing import Any

import httpx
import pytest

from kasal.sdk import runner
from kasal.sdk.client import KasalClient
from kasal.sdk.secrets import Resolver
from kasal.sdk.settings import load_settings
from tests.unit.packaging.fake_kasal import FakeKasal

EXAMPLES = Path(__file__).resolve().parents[5] / "src" / "docs" / "examples"
CONFIG_CREW = EXAMPLES / "crew_ucmv_pipeline_config_generator.json"
CREW_NAME = json.loads(CONFIG_CREW.read_text())["name"]
TOOL = "Pipeline Config Generator"
SECRET = "s3cr3t-value-never-shown"


@pytest.fixture
def settings(tmp_path: Path) -> Any:
    path = tmp_path / "kasal.yml"
    path.write_text(
        "version: 1\n"
        "server:\n  url: https://example.com\n"
        "secrets:\n  scope: example\n  keys:\n    client_secret: client-secret\n"
        "variables:\n  workspace_id: ws-1\n"
        "runs:\n"
        "  config:\n"
        f"    definition: {CONFIG_CREW}\n"
        "    tool_configs:\n"
        f"      {TOOL}:\n"
        "        workspace_id: ${var:workspace_id}\n"
        "        dataset_id: ${var:dataset_id}\n"
        "        tenant_id: tenant\n"
        "        client_id: client\n"
        "        client_secret: ${secret:client_secret}\n"
        "models:\n"
        "  - name: sales\n    dataset_id: dataset-of-sales\n"
        "  - name: finance\n    dataset_id: dataset-of-finance\n",
        encoding="utf-8",
    )
    return load_settings(path, env={})


@pytest.fixture
def server() -> FakeKasal:
    fake = FakeKasal()
    fake.enabled_tools = {"90"}
    return fake


def execute(settings: Any, server: FakeKasal, **options: Any) -> list[Any]:
    async def go() -> list[Any]:
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(server.handler),
            base_url="https://example.com",
        ) as http:
            return await runner.run(
                settings,
                ["config"],
                client=KasalClient(http),
                resolver=Resolver(settings, env={}, secret_reader=lambda _key: SECRET),
                **options,
            )

    return asyncio.run(go())


def saved_values(server: FakeKasal, crew_name: str) -> dict[str, Any]:
    """The tool settings the server holds on the task rows of one crew."""
    crew = next(c for c in server.crews.values() if c["name"] == crew_name)
    configs = [
        server.tasks[task_id].get("tool_configs", {}).get(TOOL)
        for task_id in crew["task_ids"]
    ]
    return next(config for config in configs if config)


def test_each_model_has_a_crew_of_its_own_with_its_own_values(
    settings: Any, server: FakeKasal
) -> None:
    outcomes = execute(settings, server, parallel=2)

    assert [(o.model, o.status) for o in outcomes] == [
        ("sales", "COMPLETED"),
        ("finance", "COMPLETED"),
    ]
    assert sorted(crew["name"] for crew in server.crews.values()) == sorted(
        [f"{CREW_NAME} [sales]", f"{CREW_NAME} [finance]"]
    )
    for model in ("sales", "finance"):
        values = saved_values(server, f"{CREW_NAME} [{model}]")
        assert values["dataset_id"] == f"dataset-of-{model}"
        assert values["workspace_id"] == "ws-1"
    # Two runs, of two different crews: neither model ran on the other's values.
    assert len({run["crew_id"] for run in server.runs}) == 2
    assert all(run["inputs"] == {} for run in server.runs), "no values in inputs"
    assert outcomes[0].execution_id != outcomes[1].execution_id


def test_the_next_command_updates_the_models_crews_in_place(
    settings: Any, server: FakeKasal
) -> None:
    execute(settings, server)
    crew_ids = sorted(server.crews)
    task_ids = sorted(server.tasks)

    refused = execute(settings, server)
    replaced = execute(settings, server, replace=True)

    # On a server, replacing what is saved is the command line's to allow.
    assert [o.status for o in refused] == [runner.REFUSED, runner.REFUSED]
    assert all("Pass --replace" in (o.error or "") for o in refused)
    assert [o.status for o in replaced] == ["COMPLETED", "COMPLETED"]
    # Kept and updated, not added to: two crews before, the same two after.
    assert sorted(server.crews) == crew_ids and sorted(server.tasks) == task_ids
    assert len(server.runs) == 4


def test_a_model_whose_run_fails_on_the_server_does_not_stop_the_others(
    settings: Any, server: FakeKasal, tmp_path: Path
) -> None:
    server.failing_crews = {f"{CREW_NAME} [sales]"}

    outcomes = execute(settings, server)

    assert [(o.model, o.status) for o in outcomes] == [
        ("sales", "FAILED"),
        ("finance", "COMPLETED"),
    ]
    summary = json.loads((tmp_path / "out" / "config" / "summary.json").read_text())
    assert (summary["succeeded"], summary["failed"]) == (1, 1)
    assert SECRET not in json.dumps(summary)
