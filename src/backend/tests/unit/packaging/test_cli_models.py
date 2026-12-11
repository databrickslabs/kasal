"""`kasal run` and `kasal validate` with a model list.

The flag tests replace the runner's `run`. The acceptance test at the end runs
the real runner over the fake client, through the command line.
"""

import json
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, AsyncIterator

import pytest

from kasal import cli
from kasal.sdk import runner
from kasal.sdk.outcomes import RunMetrics, RunOutcome

from .test_sdk_runner import SECRET, TOOL, crew_json
from .test_sdk_runner_models import FIVE, BulkClient, models_block


def code_of(argv: list[str]) -> int:
    try:
        cli.main(argv)
    except SystemExit as exit_:
        return int(exit_.code or 0)
    return 0


def write(tmp_path: Path, *, models: list[str], server: str = "") -> Path:
    for name, crew in (
        ("config", crew_json("Config crew", "crew-1", "90")),
        ("generate", crew_json("Generate crew", "crew-2", "86")),
    ):
        (tmp_path / f"{name}.json").write_text(json.dumps(crew), encoding="utf-8")
    path = tmp_path / "kasal.yml"
    path.write_text(
        "version: 1\n"
        + (f"server:\n  url: {server}\n" if server else "")
        + "databricks:\n  auth: env\n"
        "secrets:\n  keys:\n    client_secret: client-secret\n"
        "variables:\n  catalog: main\n"
        "runs:\n"
        "  config:\n"
        "    definition: config.json\n"
        "    tool_configs:\n"
        f"      {TOOL}:\n"
        "        dataset_id: ${var:dataset_id}\n"
        "        client_secret: ${secret:client_secret}\n"
        "  generate:\n"
        "    definition: generate.json\n"
        "    tool_configs:\n"
        "      UC Metric View Generator:\n"
        "        config_json: ${output:config/pipeline_config.json}\n"
        + (models_block(models) if models else ""),
        encoding="utf-8",
    )
    return path


@pytest.fixture(autouse=True)
def secret_from_the_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("KASAL_SECRET_CLIENT_SECRET", SECRET)


@pytest.fixture
def ran(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """Replace the runner's `run`; `outcomes` is what it answers with."""
    seen: dict[str, Any] = {"outcomes": None}

    async def run(settings: Any, names: Any, **options: Any) -> list[RunOutcome]:
        seen.update(settings=settings, names=list(names), options=options)
        if seen["outcomes"] is not None:
            return seen["outcomes"]
        if not settings.models:
            return [RunOutcome(name, "exec-1", "COMPLETED", None, ()) for name in names]
        return [
            RunOutcome(
                name,
                f"exec-{name}-{model.name}",
                "COMPLETED",
                None,
                (),
                model=model.name,
            )
            for model in settings.models
            for name in names
        ]

    monkeypatch.setattr(runner, "run", run)
    return seen


# ---------------------------------------------------------------- the flags


def test_a_plain_command_calls_run_as_it_always_did(
    tmp_path: Path, ran: dict[str, Any]
) -> None:
    path = write(tmp_path, models=[])

    assert code_of(["run", "-f", str(path), "config", "--var", "dataset_id=x"]) == 0

    for option in ("models", "keep_going", "parallel", "resume"):
        assert option not in ran["options"]


def test_the_flags_of_a_model_list_are_passed_on(
    tmp_path: Path, ran: dict[str, Any]
) -> None:
    path = write(tmp_path, models=["a", "b"], server="http://localhost:8000")

    code = code_of(
        ["run", "-f", str(path), "config", "--parallel", "4", "--resume", "--fail-fast"]
    )

    assert code == 0
    assert ran["options"]["parallel"] == 4
    assert ran["options"]["resume"] is True
    assert ran["options"]["keep_going"] is False
    assert [model.name for model in ran["settings"].models] == ["a", "b"]


def test_keep_going_is_left_to_the_default_unless_said(
    tmp_path: Path, ran: dict[str, Any]
) -> None:
    path = write(tmp_path, models=["a"])

    code_of(["run", "-f", str(path), "config"])
    assert "keep_going" not in ran["options"]
    assert ran["options"]["parallel"] == 1 and ran["options"]["resume"] is False

    code_of(["run", "-f", str(path), "config", "--keep-going"])
    assert ran["options"]["keep_going"] is True


def test_keep_going_and_fail_fast_exclude_each_other(
    tmp_path: Path, ran: dict[str, Any], capsys: pytest.CaptureFixture[str]
) -> None:
    path = write(tmp_path, models=["a"])

    assert (
        code_of(["run", "-f", str(path), "config", "--keep-going", "--fail-fast"]) == 2
    )
    assert "not allowed with" in capsys.readouterr().err
    assert "names" not in ran


def test_a_model_file_replaces_the_list_of_the_settings(
    tmp_path: Path, ran: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    path = write(tmp_path, models=["a", "b"])
    (tmp_path / "models.csv").write_text(
        "name,dataset_id,schema_name\nfrom_csv,ds-9,s9\n", encoding="utf-8"
    )
    monkeypatch.chdir(tmp_path)

    assert code_of(["run", "-f", str(path), "config", "--models", "models.csv"]) == 0

    (model,) = ran["settings"].models
    assert model.name == "from_csv"
    assert model.variables == {"schema_name": "s9", "dataset_id": "ds-9"}


def test_a_model_file_that_cannot_be_used_is_exit_2(
    tmp_path: Path, ran: dict[str, Any], capsys: pytest.CaptureFixture[str]
) -> None:
    path = write(tmp_path, models=[])
    bad = tmp_path / "models.csv"
    bad.write_text("name\n../escape\n", encoding="utf-8")

    for command in ("run", "validate"):
        code = code_of([command, "-f", str(path), "config", "--models", str(bad)])
        assert code == cli.EXIT_CONFIG
        assert "not usable" in capsys.readouterr().err
    assert "names" not in ran


def test_validate_checks_the_list_and_says_how_many(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = write(tmp_path, models=["a", "b"])

    assert code_of(["validate", "-f", str(path), "config", "generate"]) == 0
    assert "OK: config, generate for 2 model(s)" in capsys.readouterr().out


def test_in_process_more_than_one_at_a_time_is_exit_2_with_the_reason(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """The real runner: refused before Kasal is opened."""
    path = write(tmp_path, models=["a", "b"])

    code = code_of(["run", "-f", str(path), "config", "--parallel", "2", "--json"])

    captured = capsys.readouterr()
    assert code == cli.EXIT_CONFIG
    assert "needs a deployed Kasal (server.url)" in captured.err
    assert "one after another" in json.loads(captured.out)["error"]
    assert not (tmp_path / "out").exists() and not (tmp_path / ".kasal").exists()


def test_more_than_the_cap_is_exit_2(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = write(tmp_path, models=["a", "b"], server="http://localhost:8000")

    assert code_of(["run", "-f", str(path), "config", "--parallel", "9"]) == 2
    assert "more than the 8 models" in capsys.readouterr().err


def test_the_help_names_the_flags_of_a_model_list(
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert code_of(["run", "--help"]) == 0
    text = " ".join(capsys.readouterr().out.split())

    for flag in (
        "--models FILE",
        "--keep-going",
        "--fail-fast",
        "--parallel N",
        "--resume",
    ):
        assert flag in text
    assert "default 1, at most 8" in text


# ------------------------------------------------------------- the result


def test_the_table_has_one_line_per_model_and_run(
    tmp_path: Path, ran: dict[str, Any], capsys: pytest.CaptureFixture[str]
) -> None:
    path = write(tmp_path, models=["a", "b"])
    ran["outcomes"] = [
        RunOutcome(
            "config",
            "exec-1",
            "COMPLETED",
            None,
            (),
            model="a",
            seconds=61.4,
            metrics=RunMetrics(measures_translated=11, measures_untranslated=2),
        ),
        RunOutcome("config", "exec-2", "FAILED", "no  such\ntable", (), model="b"),
    ]

    code = code_of(["run", "-f", str(path), "config", "--var", "x=1"])

    out = capsys.readouterr().out.splitlines()
    assert code == cli.EXIT_RUN_FAILED
    assert out[0].split() == [
        "MODEL",
        "RUN",
        "STATUS",
        "TRANSLATED",
        "UNTRANSLATED",
        "APPROXIMATED",
        "COMPARED",
        "MATCH",
        "%",
        "VIEWS",
        "DEPLOYED",
        "TIME",
        "ERROR",
    ]
    assert out[1].split() == [
        "a",
        "config",
        "COMPLETED",
        "11",
        "2",
        "-",
        "-",
        "-",
        "-",
        "61",
        "s",
    ]
    assert out[2].split()[:3] == ["b", "config", "FAILED"]
    assert out[2].endswith("no such table")
    assert out[3] == "1 of 2 model(s) succeeded; failed: b"


def test_a_model_the_command_never_reached_counts_as_failed(
    tmp_path: Path, ran: dict[str, Any], capsys: pytest.CaptureFixture[str]
) -> None:
    path = write(tmp_path, models=["a", "b"])
    ran["outcomes"] = [RunOutcome("config", "exec-1", "FAILED", "boom", (), model="a")]

    code = code_of(["run", "-f", str(path), "config", "--fail-fast"])

    out = capsys.readouterr().out
    assert code == cli.EXIT_RUN_FAILED
    assert "b: config: not started, the command stopped first" in out
    assert "0 of 2 model(s) succeeded; failed: a, b" in out


def test_json_carries_one_entry_per_model(
    tmp_path: Path, ran: dict[str, Any], capsys: pytest.CaptureFixture[str]
) -> None:
    path = write(tmp_path, models=["a", "b"])

    assert code_of(["run", "-f", str(path), "config", "--json"]) == 0

    result = json.loads(capsys.readouterr().out)
    assert result["ok"] is True and result["failed"] == []
    assert [entry["model"] for entry in result["models"]] == ["a", "b"]
    first = result["models"][0]
    assert first["ok"] is True and first["measures_translated"] is None
    assert first["runs"][0]["name"] == "config"


def test_a_refused_model_is_exit_2(tmp_path: Path, ran: dict[str, Any]) -> None:
    path = write(tmp_path, models=["a"])
    ran["outcomes"] = [
        RunOutcome("config", "", runner.REFUSED, "pass --replace", (), model="a")
    ]

    assert code_of(["run", "-f", str(path), "config"]) == cli.EXIT_CONFIG


# ------------------------------------------------------------- acceptance


def test_five_models_one_failing_then_resume_through_the_command_line(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """The plan's "done when": a 5-model list with one failing model gives 4 ok
    and 1 failed with the reason and a non-zero exit code; `--resume` then runs
    only the failed model, and the command exits 0."""
    path = write(tmp_path, models=FIVE)
    clients: list[BulkClient] = []

    @asynccontextmanager
    async def open_client(*_: Any) -> AsyncIterator[tuple[BulkClient, list[str]]]:
        yield clients[-1], []

    monkeypatch.setattr(runner, "open_client", open_client)
    command = ["run", "-f", str(path), "config", "generate"]

    clients.append(BulkClient({"Generate crew [m3]": "FAILED"}))
    clients[-1].record_error = f"the endpoint refused the token {SECRET}"
    first = code_of(command)

    captured = capsys.readouterr()
    assert first == cli.EXIT_RUN_FAILED
    assert "4 of 5 model(s) succeeded; failed: m3" in captured.out
    summary = json.loads((tmp_path / "out" / "generate" / "summary.json").read_text())
    assert (summary["succeeded"], summary["failed"]) == (4, 1)
    failed = next(row for row in summary["rows"] if not row["ok"])
    assert failed["model"] == "m3" and failed["status"] == "FAILED"
    assert failed["error"].startswith("the endpoint refused the token ***REDACTED***")
    table = (tmp_path / "out" / "generate" / "summary.md").read_text()
    assert "# generate: 4 of 5 models succeeded" in table
    assert f"Summary: {tmp_path / 'out' / 'generate' / 'summary.md'}" in captured.out
    everything = captured.out + captured.err + json.dumps(summary) + table
    assert SECRET not in everything

    clients.append(BulkClient())
    second = code_of([*command, "--resume"])

    captured = capsys.readouterr()
    assert second == cli.EXIT_OK
    assert clients[-1].imported_names() == ["Generate crew [m3]"]
    assert "5 of 5 model(s) succeeded" in captured.out
    assert captured.out.count("(resumed)") == 9
