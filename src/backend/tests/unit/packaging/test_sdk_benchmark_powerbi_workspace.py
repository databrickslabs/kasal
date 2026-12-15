"""Finding or creating the benchmark workspace: refusals, announcements, the calls.

Everything runs on fakes or a scripted transport. No network, no workspace, no credential.
"""

import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from kasal.sdk.benchmark import cli
from kasal.sdk.benchmark.powerbi_api import ApiError, PowerBiApi
from kasal.sdk.benchmark.powerbi_publish import PublishError
from kasal.sdk.benchmark.powerbi_workspace import resolve_workspace

SECRET = "not-a-real-secret-value"
TENANT = "00000000-0000-0000-0000-00000000000a"
CLIENT = "00000000-0000-0000-0000-00000000000b"
WORKSPACE = "00000000-0000-0000-0000-000000000011"
CAPACITY = "00000000-0000-0000-0000-000000000012"
MODEL = "00000000-0000-0000-0000-000000000013"
REPORT = "00000000-0000-0000-0000-000000000014"


class FakeWorkspaces:
    """Records every call in one log, the announcements included."""

    def __init__(self, existing: dict[str, str] | None = None) -> None:
        self.existing = existing or {}
        self.capacities = {"Trial capacity": CAPACITY}
        self.log: list[tuple[Any, ...]] = []

    def workspace_id(self, name: str) -> str | None:
        self.log.append(("lookup", name))
        return self.existing.get(name)

    def capacity_id(self, name: str) -> str | None:
        self.log.append(("capacity", name))
        return self.capacities.get(name)

    def create_workspace(self, name: str, capacity_id: str) -> str:
        self.log.append(("create", name, capacity_id))
        return WORKSPACE

    def say(self, message: str) -> None:
        self.log.append(("say", message))


def test_an_existing_workspace_is_used_and_nothing_is_created_or_changed() -> None:
    fake = FakeWorkspaces({"kasal_benchmark": WORKSPACE})
    workspace, created = resolve_workspace(
        fake,
        name="kasal_benchmark",
        create=True,
        capacity_name="Trial capacity",
        say=fake.say,
    )
    assert (workspace, created) == (WORKSPACE, False)
    assert not any(entry[0] == "create" for entry in fake.log)
    assert any("not changed" in entry[1] for entry in fake.log if entry[0] == "say")


def test_a_missing_workspace_is_refused_without_the_create_flag() -> None:
    fake = FakeWorkspaces()
    with pytest.raises(PublishError, match="--create-workspace"):
        resolve_workspace(
            fake, name="kasal_benchmark", create=False, capacity_name=None, say=fake.say
        )
    assert not any(entry[0] == "create" for entry in fake.log)


@pytest.mark.parametrize(
    "name",
    [
        "my_kasal_benchmark",
        "Kasal_Benchmark",
        "sales",
        "kasal_benchmark x",
        "kasal_benchmark;drop",
    ],
)
def test_a_name_outside_the_prefix_is_refused_before_any_call(name: str) -> None:
    fake = FakeWorkspaces()
    with pytest.raises(PublishError, match="kasal_benchmark"):
        resolve_workspace(
            fake, name=name, create=True, capacity_name="Trial capacity", say=fake.say
        )
    assert fake.log == []


@pytest.mark.parametrize("name", ["kasal_benchmark", "kasal_benchmark-run_2"])
def test_a_name_with_the_prefix_is_accepted(name: str) -> None:
    fake = FakeWorkspaces()
    _, created = resolve_workspace(
        fake, name=name, create=True, capacity_name="Trial capacity", say=fake.say
    )
    assert created is True


def test_creating_needs_a_capacity_name() -> None:
    fake = FakeWorkspaces()
    with pytest.raises(PublishError, match="--capacity-name"):
        resolve_workspace(
            fake, name="kasal_benchmark", create=True, capacity_name=None, say=fake.say
        )
    assert not any(entry[0] == "create" for entry in fake.log)


def test_an_unknown_capacity_is_refused_and_nothing_is_created() -> None:
    fake = FakeWorkspaces()
    with pytest.raises(PublishError, match="no capacity named"):
        resolve_workspace(
            fake,
            name="kasal_benchmark",
            create=True,
            capacity_name="Nope",
            say=fake.say,
        )
    assert not any(entry[0] == "create" for entry in fake.log)


def test_the_plan_is_announced_before_the_workspace_is_created() -> None:
    fake = FakeWorkspaces()
    workspace, created = resolve_workspace(
        fake,
        name="kasal_benchmark",
        create=True,
        capacity_name="Trial capacity",
        say=fake.say,
    )
    assert (workspace, created) == (WORKSPACE, True)
    kinds = [entry[0] for entry in fake.log]
    assert kinds.index("say") < kinds.index("create")
    assert ("create", "kasal_benchmark", CAPACITY) in fake.log


# --- the Power BI API calls, on a scripted transport --------------------------------


class Transport:
    """Answers each call in order from a script and records what was sent."""

    def __init__(self, *answers: tuple[int, dict[str, str], Any]) -> None:
        self.answers = list(answers)
        self.calls: list[tuple[str, str, dict[str, str], bytes | None]] = []

    def __call__(self, method, url, headers, body):  # type: ignore[no-untyped-def]
        self.calls.append((method, url, dict(headers), body))
        status, headers_out, data = self.answers.pop(0)
        raw = data if isinstance(data, bytes) else json.dumps(data).encode("utf-8")
        return status, headers_out, raw


def _token() -> tuple[int, dict[str, str], Any]:
    return 200, {}, {"access_token": "t-" + SECRET}


def _api(*answers: tuple[int, dict[str, str], Any]) -> tuple[PowerBiApi, Transport]:
    transport = Transport(*answers)
    api = PowerBiApi(
        tenant_id=TENANT,
        client_id=CLIENT,
        client_secret=SECRET,
        transport=transport,
        sleep=lambda seconds: None,
    )
    return api, transport


def test_workspace_id_follows_the_continuation_token_and_finds_the_name() -> None:
    api, transport = _api(
        _token(),
        (
            200,
            {},
            {
                "value": [{"id": "other", "displayName": "other"}],
                "continuationToken": "page-2",
            },
        ),
        (200, {}, {"value": [{"id": WORKSPACE, "displayName": "kasal_benchmark"}]}),
    )
    assert api.workspace_id("kasal_benchmark") == WORKSPACE
    assert transport.calls[2][1].endswith("/v1/workspaces?continuationToken=page-2")


def test_workspace_id_refuses_two_workspaces_of_one_name() -> None:
    api, _ = _api(
        _token(),
        (
            200,
            {},
            {
                "value": [
                    {"id": "a", "displayName": "dup"},
                    {"id": "b", "displayName": "dup"},
                ]
            },
        ),
    )
    with pytest.raises(ApiError, match="named 'dup'"):
        api.workspace_id("dup")


def test_workspace_id_is_none_when_no_workspace_has_the_name() -> None:
    api, _ = _api(_token(), (200, {}, {"value": []}))
    assert api.workspace_id("kasal_benchmark") is None


def test_create_workspace_sends_the_name_and_the_capacity_only() -> None:
    api, transport = _api(
        _token(), (201, {}, {"id": WORKSPACE, "displayName": "kasal_benchmark"})
    )
    assert api.create_workspace("kasal_benchmark", CAPACITY) == WORKSPACE
    method, url, _, body = transport.calls[1]
    assert (method, url.rsplit("/", 1)[-1]) == ("POST", "workspaces")
    assert json.loads(body) == {
        "displayName": "kasal_benchmark",
        "capacityId": CAPACITY,
    }


def test_capacity_id_finds_the_display_name() -> None:
    api, _ = _api(
        _token(),
        (200, {}, {"value": [{"id": CAPACITY, "displayName": "Trial capacity"}]}),
    )
    assert api.capacity_id("Trial capacity") == CAPACITY


def test_report_id_and_create_report_post_the_parts_to_the_workspace() -> None:
    api, transport = _api(
        _token(),
        (200, {}, {"value": []}),
        (201, {}, {"id": REPORT, "displayName": "kasal_benchmark_report"}),
    )
    assert api.report_id(WORKSPACE, "kasal_benchmark_report") is None
    parts = [
        {"path": "definition.pbir", "payload": "e30=", "payloadType": "InlineBase64"}
    ]
    assert api.create_report(WORKSPACE, "kasal_benchmark_report", parts) == REPORT
    method, url, _, body = transport.calls[2]
    assert method == "POST" and url.endswith(f"/workspaces/{WORKSPACE}/reports")
    sent = json.loads(body)
    assert sent == {
        "displayName": "kasal_benchmark_report",
        "definition": {"parts": parts},
    }


# --- the command line ------------------------------------------------------------------


class CliApi(FakeWorkspaces):
    """The fake the command line gets in place of the service principal."""

    def __init__(self, existing: dict[str, str] | None = None) -> None:
        super().__init__(existing)
        self.reports: dict[str, str] = {}

    def report_id(self, workspace_id: str, name: str) -> str | None:
        return self.reports.get(name)

    def create_report(
        self, workspace_id: str, name: str, parts: list[dict[str, str]]
    ) -> str:
        self.log.append(("create_report", workspace_id, name))
        return REPORT


@pytest.fixture
def cli_env(monkeypatch):  # type: ignore[no-untyped-def]
    fake = CliApi()
    monkeypatch.setattr(cli, "_powerbi_api", lambda: fake)
    monkeypatch.setattr(cli, "WarehouseSql", lambda **kwargs: object())
    return fake


def _publish_args(tmp_path, *extra: str) -> list[str]:  # type: ignore[no-untyped-def]
    return [
        "publish-powerbi",
        str(tmp_path),
        "--name",
        "kasal_benchmark_example_sales",
        "--source-schema",
        "s.t",
        "--warehouse-id",
        "w",
        "--out",
        str(tmp_path / "o.json"),
        *extra,
    ]


@pytest.mark.parametrize(
    "extra",
    [
        ("--workspace-id", WORKSPACE, "--workspace-name", "kasal_benchmark"),
        ("--workspace-name", "kasal_benchmark", "--create-workspace"),
        ("--workspace-id", WORKSPACE, "--capacity-name", "Trial capacity"),
    ],
)
def test_conflicting_workspace_flags_are_a_usage_error(cli_env, tmp_path, extra) -> None:  # type: ignore[no-untyped-def]
    assert cli.main(_publish_args(tmp_path, *extra)) == cli.EXIT_USAGE
    assert not any(entry[0] == "create" for entry in cli_env.log)


def test_publish_with_a_workspace_name_and_no_create_flag_never_creates(cli_env, tmp_path, monkeypatch) -> None:  # type: ignore[no-untyped-def]
    cli_env.existing["kasal_benchmark"] = WORKSPACE
    seen = {}

    def fake_publish(model_dir, **kwargs):  # type: ignore[no-untyped-def]
        seen["workspace_id"] = kwargs["workspace_id"]
        raise PublishError("stopped after the workspace step")

    monkeypatch.setattr(cli, "publish_model", fake_publish)
    # PublishError is a ValueError, so main reports it as a usage error (EXIT_USAGE).
    assert (
        cli.main(_publish_args(tmp_path, "--workspace-name", "kasal_benchmark"))
        == cli.EXIT_USAGE
    )
    assert seen["workspace_id"] == WORKSPACE
    assert not any(entry[0] == "create" for entry in cli_env.log)


def test_publish_creates_the_workspace_only_with_the_flag(cli_env, tmp_path, monkeypatch) -> None:  # type: ignore[no-untyped-def]
    seen = {}

    def fake_publish(model_dir, **kwargs):  # type: ignore[no-untyped-def]
        seen["workspace_id"] = kwargs["workspace_id"]
        return SimpleNamespace(
            name=kwargs["model_name"],
            refresh_status="Completed",
            rows_per_table={},
            as_json=lambda: {
                "name": kwargs["model_name"],
                "workspace_id": kwargs["workspace_id"],
            },
        )

    monkeypatch.setattr(cli, "publish_model", fake_publish)
    code = cli.main(
        _publish_args(
            tmp_path,
            "--workspace-name",
            "kasal_benchmark",
            "--create-workspace",
            "--capacity-name",
            "Trial capacity",
        )
    )
    assert code == cli.EXIT_OK
    assert seen["workspace_id"] == WORKSPACE
    assert ("create", "kasal_benchmark", CAPACITY) in cli_env.log


def test_publish_report_writes_the_report_id_and_binds_the_published_model(cli_env, tmp_path) -> None:  # type: ignore[no-untyped-def]
    report_dir = (
        Path(__file__).resolve().parents[3]
        / "tests"
        / "benchmark"
        / "models"
        / "example_sales"
        / "report"
    )
    published = tmp_path / "published.json"
    published.write_text(
        json.dumps({"workspace_id": WORKSPACE, "dataset_id": MODEL}), encoding="utf-8"
    )
    out = tmp_path / "report.json"
    code = cli.main(
        [
            "publish-report",
            str(report_dir),
            "--name",
            "kasal_benchmark_example_sales_report",
            "--published",
            str(published),
            "--out",
            str(out),
        ]
    )
    assert code == cli.EXIT_OK
    assert json.loads(out.read_text(encoding="utf-8"))["report_id"] == REPORT
    assert (
        "create_report",
        WORKSPACE,
        "kasal_benchmark_example_sales_report",
    ) in cli_env.log
