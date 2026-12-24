"""The headless runner: what it keeps secret, how it signs in, where it writes.

The same fakes as the tests of the run itself (`test_sdk_runner`); the output
writer is the real one, so what a test finds on disk is what a user would find.
"""

import asyncio
import json
from pathlib import Path
from typing import Any

import pytest

from kasal.sdk import runner, session
from kasal.sdk.errors import KasalError
from kasal.sdk.settings import load_settings

from .test_sdk_runner import (
    ENV_SECRET,
    SECRET,
    TOOL,
    TWO_CREWS,
    TYPED_IN,
    FakeClient,
    config_row,
    execute,
    files_under,
    resolver_for,
    two_runs,
    views_row,
    write_project,
)

__all__ = ["two_runs"]  # the fixture, shared with the tests of the run itself


# ------------------------------------------------------------- credentials


LEAKY = (
    "  config:\n"
    "    definition: crews/config.json\n"
    "    tool_configs:\n"
    f"      {TOOL}:\n"
    "        client_secret: ${secret:client_secret}\n"
    "        access_token: ${env:EXAMPLE_TOKEN}\n"
    f"        password: '{TYPED_IN}'\n"
)


def test_no_credential_reaches_events_outcomes_or_files(tmp_path: Path) -> None:
    """Whatever way a credential came in (the scope, the environment, typed in)
    and however the server echoes it (plain, or JSON-escaped inside a text)."""
    settings = load_settings(write_project(tmp_path, LEAKY, **TWO_CREWS), env={})
    client = FakeClient({"Config crew": "FAILED"})
    client.record_error = f"login failed for {SECRET} with token {ENV_SECRET}"
    client.results["exec-1"] = {
        "content": json.dumps({"note": f"tried {TYPED_IN} and {SECRET}"})
    }

    outcomes, events = execute(settings, ["config"], client)

    shown = "\n".join(events) + repr(outcomes)
    written = files_under(settings.output_dir)
    assert written
    on_disk = "\n".join(path.read_text(encoding="utf-8") for path in written)
    for credential in (SECRET, ENV_SECRET, TYPED_IN, json.dumps(TYPED_IN)[1:-1]):
        assert credential not in shown
        assert credential not in on_disk
    assert "login failed for" in (outcomes[0].error or "")


def test_a_metric_view_that_holds_a_credential_is_not_written_and_fails_the_run(
    two_runs: Any,
) -> None:
    client = FakeClient()
    client.history_rows["exec-1"] = [
        views_row({"clean": "version: 1.1\n", "leaky": f"comment: {SECRET}\n"})
    ]

    outcomes, _ = execute(two_runs, ["config"], client)

    assert outcomes[0].status == "FAILED"
    assert "contain a credential" in (outcomes[0].error or "")
    assert SECRET not in (outcomes[0].error or "")
    folder = two_runs.output_dir / "config"
    # The run failed: its files are under .failed/, and the leaky view is in neither.
    assert (folder / ".failed" / "metric_views" / "clean.yml").is_file()
    assert not (folder / "metric_views" / "clean.yml").exists()
    assert not (folder / "metric_views" / "leaky.yml").exists()
    assert not (folder / ".failed" / "metric_views" / "leaky.yml").exists()
    for path in files_under(folder):
        assert SECRET not in path.read_text(encoding="utf-8"), path


def test_the_sign_in_token_of_the_invocation_is_scrubbed_too(
    two_runs: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """In-process with a profile, the Databricks token is put into the app's
    environment; an error that quotes it must not show it."""
    from contextlib import asynccontextmanager

    from kasal.sdk import transport

    token = "dapi-example-token-0123456789"
    client = FakeClient({"Config crew": "FAILED"})
    client.record_error = f"403 for bearer {token}"
    seen: dict[str, Any] = {}

    def databricks_env(profile: str) -> dict[str, str]:
        seen["profile"] = profile
        return {"DATABRICKS_HOST": "https://example.com", "DATABRICKS_TOKEN": token}

    @asynccontextmanager
    async def local_app(data_dir: Path, **options: Any) -> Any:
        seen["extra_env"] = dict(options["extra_env"])
        yield object()

    monkeypatch.setattr(transport, "databricks_env", databricks_env)
    monkeypatch.setattr(transport, "local_app", local_app)
    monkeypatch.setattr(session, "KasalClient", lambda _http: client)
    events: list[str] = []

    outcomes = asyncio.run(
        runner.run(
            two_runs,
            ["config"],
            on_event=events.append,
            resolver=resolver_for(two_runs),
        )
    )

    assert seen["profile"] == "DEFAULT"
    assert seen["extra_env"]["DATABRICKS_TOKEN"] == token
    assert token not in "\n".join(events) + repr(outcomes)
    assert "403 for bearer" in (outcomes[0].error or "")


def test_a_credential_read_with_a_trailing_newline_is_scrubbed_as_echoed(
    tmp_path: Path,
) -> None:
    """A value from the environment often ends in a newline; the server echoes
    it without."""
    settings = load_settings(write_project(tmp_path, LEAKY, **TWO_CREWS), env={})
    client = FakeClient({"Config crew": "FAILED"})
    client.record_error = f"rejected {ENV_SECRET}"
    resolver = runner.Resolver(
        settings,
        env={"EXAMPLE_TOKEN": ENV_SECRET + "\n"},
        secret_reader=lambda _key: SECRET,
    )
    events: list[str] = []

    outcomes = asyncio.run(
        runner.run(
            settings,
            ["config"],
            client=client,  # type: ignore[arg-type]
            on_event=events.append,
            resolver=resolver,
        )
    )

    assert ENV_SECRET not in "\n".join(events) + repr(outcomes)
    assert "rejected" in (outcomes[0].error or "")


def test_databricks_credentials_of_the_environment_are_scrubbed(
    two_runs: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`auth: env`: the service principal's secret is in no settings file, yet a
    server error can quote it."""
    monkeypatch.setenv("DATABRICKS_CLIENT_SECRET", "sp-secret-from-the-ci-runner")
    client = FakeClient({"Config crew": "FAILED"})
    client.record_error = "invalid_client: sp-secret-from-the-ci-runner"

    outcomes, events = execute(two_runs, ["config"], client)

    assert "sp-secret-from-the-ci-runner" not in "\n".join(events) + repr(outcomes)
    assert "invalid_client" in (outcomes[0].error or "")


def test_the_bearer_token_sent_to_a_deployed_server_is_scrubbed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The token is only known once a request carried it, and is renewed during
    a long run: every one that was sent is taken out of what is shown."""
    from contextlib import asynccontextmanager
    from types import SimpleNamespace

    from kasal.sdk import transport

    path = write_project(
        tmp_path,
        "  config:\n    definition: crews/config.json\n",
        server="https://kasal.example.com",
        **TWO_CREWS,
    )
    settings = load_settings(path, env={})
    http = SimpleNamespace(event_hooks={"request": [], "response": []})
    client = FakeClient({"Config crew": "FAILED"})
    client.record_error = "401 for bearer-token-number-two"

    @asynccontextmanager
    async def remote_app(url: str, **options: Any) -> Any:
        yield http

    async def wait(execution_id: str, **options: Any) -> dict[str, Any]:
        for token in ("bearer-token-number-one", "bearer-token-number-two"):
            request = SimpleNamespace(headers={"Authorization": f"Bearer {token}"})
            for hook in http.event_hooks["request"]:
                await hook(request)
        return client._record(execution_id)

    client.wait = wait  # type: ignore[method-assign]
    monkeypatch.setattr(transport, "remote_app", remote_app)
    monkeypatch.setattr(session, "KasalClient", lambda _http: client)
    events: list[str] = []

    outcomes = asyncio.run(
        runner.run(
            settings,
            ["config"],
            on_event=events.append,
            resolver=resolver_for(settings),
            replace=True,
        )
    )

    assert "bearer-token-number-two" not in "\n".join(events) + repr(outcomes)
    assert "401 for" in (outcomes[0].error or "")


# --------------------------------------------------------- opening Kasal


def test_auth_env_names_no_profile_anywhere(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A CI runner with a service principal in DATABRICKS_* has no profile file."""
    from contextlib import asynccontextmanager

    from kasal.sdk import transport

    path = write_project(
        tmp_path, "  config:\n    definition: crews/config.json\n", **TWO_CREWS
    )
    path.write_text(
        path.read_text().replace(
            "version: 1\n", "version: 1\ndatabricks:\n  auth: env\n"
        )
    )
    settings = load_settings(path, env={})
    seen: dict[str, Any] = {}

    def databricks_env(profile: str) -> dict[str, str]:
        raise AssertionError("no profile may be read with auth: env")

    @asynccontextmanager
    async def local_app(data_dir: Path, **options: Any) -> Any:
        seen["extra_env"] = dict(options["extra_env"])
        yield object()

    monkeypatch.setattr(transport, "databricks_env", databricks_env)
    monkeypatch.setattr(transport, "local_app", local_app)
    monkeypatch.setattr(session, "KasalClient", lambda _http: FakeClient())

    outcomes = asyncio.run(
        runner.run(settings, ["config"], resolver=resolver_for(settings))
    )

    assert outcomes[0].ok
    assert seen["extra_env"] == {}


@pytest.mark.parametrize(("auth", "profile"), [("profile", "DEFAULT"), ("env", None)])
def test_a_deployed_server_gets_the_profile_and_the_allowed_hosts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, auth: str, profile: str | None
) -> None:
    from contextlib import asynccontextmanager

    from kasal.sdk import transport

    path = write_project(
        tmp_path,
        "  config:\n    definition: crews/config.json\n",
        server="https://kasal.example.com",
        **TWO_CREWS,
    )
    path.write_text(
        path.read_text().replace(
            "version: 1\n", f"version: 1\ndatabricks:\n  auth: {auth}\n"
        )
    )
    settings = load_settings(path, env={})
    seen: dict[str, Any] = {}

    @asynccontextmanager
    async def remote_app(url: str, **options: Any) -> Any:
        seen.update(options, url=url)
        yield object()

    monkeypatch.setattr(transport, "remote_app", remote_app)
    monkeypatch.setattr(session, "KasalClient", lambda _http: FakeClient())

    asyncio.run(
        runner.run(
            settings,
            ["config"],
            resolver=resolver_for(settings),
            allow_hosts=["kasal.example.com"],
        )
    )

    assert seen == {
        "url": "https://kasal.example.com",
        "profile": profile,
        "allow_hosts": ("kasal.example.com",),
    }


# ------------------------------------------------------ the output folder


def test_a_successful_run_replaces_the_files_of_the_last_one(
    two_runs: Any,
) -> None:
    """A file of last week must not be read as the result of this run."""
    first = FakeClient()
    first.history_rows["exec-1"] = [config_row({"from": "last week"})]
    execute(two_runs, ["config"], first)
    stale = two_runs.output_dir / "config" / "pipeline_config.json"
    assert stale.is_file()

    outcomes, _ = execute(two_runs, ["config", "generate"], FakeClient())

    assert not stale.exists()
    assert [(o.name, o.status) for o in outcomes] == [
        ("config", "COMPLETED"),
        ("generate", runner.NOT_STARTED),
    ]


def test_a_run_that_could_not_start_leaves_the_last_result_in_place(
    two_runs: Any,
) -> None:
    """A failed sign-in must not cost yesterday's output: `deploy` may need it."""
    first = FakeClient()
    first.history_rows["exec-1"] = [config_row({"from": "yesterday"})]
    execute(two_runs, ["config"], first)
    kept = two_runs.output_dir / "config" / "pipeline_config.json"
    refusing = FakeClient()

    async def refuse(_defn: Any, *, replace: bool = True) -> Any:
        raise KasalError(401, "not signed in")

    refusing.import_crew = refuse  # type: ignore[method-assign]

    outcomes, _ = execute(two_runs, ["config"], refusing)

    assert outcomes[0].status == runner.NOT_STARTED
    assert json.loads(kept.read_text(encoding="utf-8")) == {"from": "yesterday"}


def test_files_of_the_user_in_a_run_folder_are_never_removed(two_runs: Any) -> None:
    """`output_dir: .` with a run named like a project folder must not delete it:
    only what this command writes is removed."""
    mine = two_runs.output_dir / "config" / "notes.txt"
    mine.parent.mkdir(parents=True)
    mine.write_text("keep me")
    nested = two_runs.output_dir / "config" / "metric_views" / "README.md"
    nested.parent.mkdir()
    nested.write_text("mine too")
    client = FakeClient()
    client.history_rows["exec-1"] = [views_row({"fact_sales": "version: 1.1\n"})]

    outcomes, _ = execute(two_runs, ["config"], client)

    assert outcomes[0].ok
    assert mine.read_text() == "keep me"
    assert nested.read_text() == "mine too"
    assert (
        two_runs.output_dir / "config" / "metric_views" / "fact_sales.yml"
    ).is_file()


def test_an_output_folder_that_is_a_link_is_refused(
    two_runs: Any, tmp_path: Path
) -> None:
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    two_runs.output_dir.mkdir(parents=True)
    (two_runs.output_dir / "config").symlink_to(elsewhere, target_is_directory=True)
    client = FakeClient()

    outcomes, _ = execute(two_runs, ["config"], client)

    assert outcomes[0].status == runner.NOT_STARTED
    assert "symbolic link" in (outcomes[0].error or "")
    assert list(elsewhere.iterdir()) == []
    assert client.calls == []


def test_metric_views_are_also_written_as_one_hand_off_file(two_runs: Any) -> None:
    client = FakeClient()
    client.history_rows["exec-1"] = [
        views_row({"fact_sales": "version: 1.1\n"}, {"fact_sales": "CREATE VIEW x"})
    ]

    outcomes, _ = execute(two_runs, ["config"], client)

    specs = two_runs.output_dir / "config" / "metric_views.json"
    assert specs in outcomes[0].files
    assert json.loads(specs.read_text(encoding="utf-8")) == {
        "fact_sales": "version: 1.1\n"
    }


def test_a_symbolic_link_among_the_outputs_fails_the_run_and_removes_nothing(
    two_runs: Any, tmp_path: Path
) -> None:
    """Found only when the outputs are replaced: the run is an error, the last
    good outputs stay (every link is checked before the first file is removed),
    and nothing is written through the link."""
    folder = two_runs.output_dir / "config"
    folder.mkdir(parents=True)
    good = folder / "measures.json"
    good.write_text("[1]")
    elsewhere = tmp_path / "elsewhere.json"
    elsewhere.write_text("{}")
    (folder / "result.json").symlink_to(elsewhere)
    client = FakeClient()

    outcomes, _ = execute(two_runs, ["config", "generate"], client)

    assert [(o.name, o.status) for o in outcomes] == [("config", runner.ERROR)]
    assert "a symbolic link" in (outcomes[0].error or "")
    assert good.read_text() == "[1]"
    assert elsewhere.read_text() == "{}"
    assert outcomes[0].files
    assert all((folder / ".failed") in path.parents for path in outcomes[0].files)


def test_a_deploy_that_skipped_every_view_has_failed(two_runs: Any) -> None:
    """A first config carries TODO sources; a deploy that then skips every view
    completes, and has deployed nothing."""
    client = FakeClient()
    client.results["exec-1"] = {
        "deployment_results": {
            "fact_sales": {"status": "skipped", "reason": "TODO source"},
            "fact_stock": {"status": "skipped", "reason": "TODO source"},
        },
        "summary": "0 deployed, 2 skipped",
    }

    outcomes, _ = execute(two_runs, ["config"], client)

    assert outcomes[0].status == "FAILED"
    assert "no view was deployed" in (outcomes[0].error or "")
