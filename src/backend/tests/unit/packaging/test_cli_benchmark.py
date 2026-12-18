"""`kasal run … --results DIR --compare-to DIR --margin N`: the benchmark flags.

The real runner over the fake client, through the command line. No backend and
no network: the client answers the benchmark crew as the metric view generator
would, so the records are built from the files a user would find under `out/`.
"""

import json
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, AsyncIterator

import pytest

from kasal import cli
from kasal.sdk import runner
from kasal.sdk.benchmark import hook, load_run, write_record
from kasal.sdk.settings import load_settings
from kasal.sdk.tool_options import GENERATOR_DEFAULT_LLM_MODEL

from .test_sdk_benchmark_files import CHECK, GENERATOR, RECONCILIATION, a_record
from .test_sdk_runner import crew_json
from .test_sdk_runner_models import BulkClient, models_block

DAY, COMMIT = "2026-12-07", "abc123"
FOLDER = f"{DAY}_{COMMIT}"
#: The generator's answer when it translates both measures of the model.
BOTH = {
    **GENERATOR,
    "resolved_measures_by_table": {
        "Sales": [
            {"measure_name": "revenue", "original_name": "Revenue"},
            {"measure_name": "margin_pct", "original_name": "Margin | %"},
        ]
    },
    "yaml": {
        "Sales": GENERATOR["yaml"]["Sales"]
        + "  - name: margin_pct\n    expr: SUM(source.margin) / SUM(source.revenue)\n"
    },
    "untranslatable_items": [],
}


def code_of(argv: list[str]) -> int:
    try:
        cli.main(argv)
    except SystemExit as exit_:
        return int(exit_.code or 0)
    return 0


class BenchmarkClient(BulkClient):
    """Answers the benchmark crew with a generator answer, per model if asked."""

    def __init__(self, answers: dict[str, Any] | None = None, **statuses: str) -> None:
        super().__init__({name.replace("_", " "): s for name, s in statuses.items()})
        self.answers = answers or {}

    def _record(self, execution_id: str) -> dict[str, Any]:
        record = super()._record(execution_id)
        crew = self.started[execution_id]
        model = crew.partition("[")[2].rstrip("]")
        if record["status"] != "COMPLETED":
            return record
        if crew.startswith("Benchmark crew"):
            answer = self.answers.get(model, GENERATOR)
            record["result"] = {"content": json.dumps(answer)}
        elif crew.startswith("Check crew"):
            record["result"] = {"content": json.dumps(CHECK)}
        return record


def write(tmp_path: Path, *, models: tuple[str, ...] = (), llm: str = "") -> Path:
    crews = {
        "generate": crew_json("Generate crew", "crew-1", "86"),
        "benchmark": crew_json("Benchmark crew", "crew-2", "86"),
        "benchmark_check": crew_json("Check crew", "crew-3", "88"),
    }
    for name, crew in crews.items():
        (tmp_path / f"{name}.json").write_text(json.dumps(crew), encoding="utf-8")
    path = tmp_path / "kasal.yml"
    path.write_text(
        "version: 1\n"
        "databricks:\n  auth: env\n"
        "variables:\n  catalog: main\n"
        "runs:\n"
        "  generate:\n"
        "    definition: generate.json\n"
        "  benchmark:\n"
        "    definition: benchmark.json\n"
        "    tool_configs:\n"
        "      UC Metric View Generator:\n"
        "        catalog: ${var:catalog}\n" + llm + "  benchmark_check:\n"
        "    definition: benchmark_check.json\n"
        "    tool_configs:\n"
        "      Metric View Deployer:\n"
        "        mode: check\n"
        "        dry_run: true\n" + (models_block(list(models)) if models else ""),
        encoding="utf-8",
    )
    return path


@pytest.fixture(autouse=True)
def a_known_day_and_commit(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(hook, "today", lambda: DAY)
    monkeypatch.setattr(hook, "_commit", lambda: COMMIT)


@pytest.fixture
def client(monkeypatch: pytest.MonkeyPatch) -> list[BenchmarkClient]:
    """The client the next command talks to is the last of this list."""
    clients = [BenchmarkClient()]

    @asynccontextmanager
    async def open_client(*_: Any) -> AsyncIterator[tuple[BenchmarkClient, list[str]]]:
        yield clients[-1], []

    monkeypatch.setattr(runner, "open_client", open_client)
    return clients


def previous_results(tmp_path: Path, *models: str, generator: Any = GENERATOR) -> Path:
    """A committed result of each model, built from `generator`."""
    for model in models:
        from kasal.sdk.benchmark import build_record

        record = build_record(
            model=model, date="2026-12-01", generator=generator, kasal_commit="old"
        )
        folder = write_record(tmp_path / "previous", record).parent
    return folder


# ------------------------------------------------------- refused before a run


@pytest.mark.parametrize(
    "flags",
    [["--results", "r"], ["--compare-to", "p"], ["--margin", "3"]],
    ids=["results", "compare-to", "margin"],
)
def test_a_benchmark_flag_without_a_benchmark_run_is_a_configuration_error(
    tmp_path: Path,
    client: list[BenchmarkClient],
    capsys: pytest.CaptureFixture[str],
    flags: list[str],
) -> None:
    path = write(tmp_path)

    code = code_of(["run", "-f", str(path), "generate", *flags])

    assert code == cli.EXIT_CONFIG
    error = capsys.readouterr().err
    assert flags[0] in error and "no run named 'benchmark'" in error
    assert client[-1].calls == [], "nothing may start"


def test_a_margin_needs_something_to_compare_with(
    tmp_path: Path, client: list[BenchmarkClient], capsys: pytest.CaptureFixture[str]
) -> None:
    path = write(tmp_path, models=("a",))

    assert code_of(["run", "-f", str(path), "benchmark", "--margin", "3"]) == 2

    assert "--margin" in capsys.readouterr().err and client[-1].calls == []


def test_previous_results_that_cannot_be_read_stop_the_command_before_it_runs(
    tmp_path: Path, client: list[BenchmarkClient], capsys: pytest.CaptureFixture[str]
) -> None:
    path = write(tmp_path, models=("a",))
    missing = tmp_path / "nowhere"

    code = code_of(["run", "-f", str(path), "benchmark", "--compare-to", str(missing)])

    assert code == cli.EXIT_CONFIG
    assert "is not a folder of benchmark results" in capsys.readouterr().err
    assert client[-1].calls == []


def test_without_a_model_list_the_model_has_to_be_named(
    tmp_path: Path, client: list[BenchmarkClient], capsys: pytest.CaptureFixture[str]
) -> None:
    path = write(tmp_path)
    command = ["run", "-f", str(path), "benchmark", "--results", str(tmp_path / "r")]

    assert code_of(command) == cli.EXIT_CONFIG
    assert "--var benchmark_model=NAME" in capsys.readouterr().err
    assert client[-1].calls == []

    assert code_of([*command, "--var", "benchmark_model=demo"]) == cli.EXIT_OK
    assert sorted(load_run(tmp_path / "r" / FOLDER)) == ["demo"]


def test_a_plain_benchmark_run_records_nothing(
    tmp_path: Path, client: list[BenchmarkClient], capsys: pytest.CaptureFixture[str]
) -> None:
    path = write(tmp_path)

    assert code_of(["run", "-f", str(path), "benchmark"]) == cli.EXIT_OK

    assert "enchmark summary" not in capsys.readouterr().out
    assert not (tmp_path / "out" / hook.DEFAULT_RESULTS).exists()


def test_the_help_names_the_three_flags(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit):
        cli.main(["run", "--help"])
    text = capsys.readouterr().out
    for flag in ("--results DIR", "--compare-to DIR", "--margin N"):
        assert flag in text


# ------------------------------------------------------------------ the gate


def test_a_passing_gate_is_exit_0_and_the_files_are_written(
    tmp_path: Path, client: list[BenchmarkClient], capsys: pytest.CaptureFixture[str]
) -> None:
    path = write(tmp_path)
    previous = previous_results(tmp_path, "demo")
    results = tmp_path / "results"

    code = code_of(
        [
            "run",
            "-f",
            str(path),
            "benchmark",
            "benchmark_check",
            "--var",
            "benchmark_model=demo",
            "--results",
            str(results),
            "--compare-to",
            str(previous),
            "--margin",
            "5",
        ]
    )

    captured = capsys.readouterr()
    assert code == cli.EXIT_OK, captured.err
    record = load_run(results / FOLDER)["demo"]
    assert (record.translated, record.untranslated) == (1, 1)
    assert record.kasal_commit == COMMIT and record.date == DAY
    assert record.run_kind == "offline" and record.llm_endpoint is None
    summary = results / FOLDER / "summary.md"
    assert summary.is_file()
    assert f"Benchmark summary: {summary}" in captured.out
    assert "benchmark: demo: 1 of 2 measures translated, 1 untranslated" in captured.out
    assert f"Benchmark gate: passed (against {previous})" in captured.out
    assert "REGRESSION" not in captured.err


def test_a_regression_is_printed_and_the_command_fails(
    tmp_path: Path, client: list[BenchmarkClient], capsys: pytest.CaptureFixture[str]
) -> None:
    path = write(tmp_path)
    previous = previous_results(tmp_path, "demo", generator=BOTH)

    code = code_of(
        [
            "run",
            "-f",
            str(path),
            "benchmark",
            "--var",
            "benchmark_model=demo",
            "--compare-to",
            str(previous),
        ]
    )

    captured = capsys.readouterr()
    assert code == cli.EXIT_RUN_FAILED
    assert "REGRESSION [untranslated_rose] demo: untranslated measures rose" in (
        captured.err
    )
    assert "REGRESSION [measure_lost] demo: the measure 'Margin | %'" in captured.err
    assert "Benchmark gate: FAILED (2 regression(s)" in captured.err
    # The runs themselves succeeded, and the result is still on disk to look at.
    assert "benchmark        COMPLETED" in captured.out
    written = tmp_path / "out" / hook.DEFAULT_RESULTS / FOLDER
    assert sorted(load_run(written)) == ["demo"]


def test_a_comparison_with_power_bi_in_the_run_makes_the_record_live(
    tmp_path: Path, client: list[BenchmarkClient], capsys: pytest.CaptureFixture[str]
) -> None:
    path = write(tmp_path)
    client.append(
        BenchmarkClient({"": {**GENERATOR, "reconciliation": RECONCILIATION}})
    )
    was_matched = a_record("demo", reconciliation=RECONCILIATION)
    previous = write_record(tmp_path / "previous", was_matched).parent

    code = code_of(
        [
            "run",
            "-f",
            str(path),
            "benchmark",
            "benchmark_check",
            "--var",
            "benchmark_model=demo",
            "--results",
            str(tmp_path / "r"),
            "--compare-to",
            str(previous),
        ]
    )

    assert code == cli.EXIT_OK, capsys.readouterr().err
    record = load_run(tmp_path / "r" / FOLDER)["demo"]
    assert record.run_kind == "live"
    assert (record.compared, record.measures_at_or_above_bar) == (1, 1)


# ---------------------------------------------------------------- model list


def test_a_model_list_gives_one_record_per_model_from_its_own_folder(
    tmp_path: Path, client: list[BenchmarkClient], capsys: pytest.CaptureFixture[str]
) -> None:
    path = write(tmp_path, models=("a", "b"))
    client.append(BenchmarkClient({"a": GENERATOR, "b": BOTH}))
    results = tmp_path / "results"

    code = code_of(["run", "-f", str(path), "benchmark", "--results", str(results)])

    captured = capsys.readouterr()
    assert code == cli.EXIT_OK, captured.err
    assert (tmp_path / "out" / "benchmark" / "a" / "result.json").is_file()
    records = load_run(results / FOLDER)
    assert sorted(records) == ["a", "b"]
    assert (records["a"].translated, records["b"].translated) == (1, 2)
    summary = (results / FOLDER / "summary.md").read_text("utf-8")
    assert "| a | 2 | 1 | 50 %" in summary and "| b | 2 | 2 | 100 %" in summary
    assert captured.out.count("benchmark: ") == 2


def test_a_model_whose_run_failed_is_not_recorded_and_fails_the_gate(
    tmp_path: Path, client: list[BenchmarkClient], capsys: pytest.CaptureFixture[str]
) -> None:
    path = write(tmp_path, models=("a", "b"))
    previous = previous_results(tmp_path, "a", "b")
    client.append(BenchmarkClient(**{"Benchmark_crew_[b]": "FAILED"}))

    code = code_of(["run", "-f", str(path), "benchmark", "--compare-to", str(previous)])

    captured = capsys.readouterr()
    assert code == cli.EXIT_RUN_FAILED
    assert "benchmark: b is not recorded: its run did not succeed" in captured.err
    assert "REGRESSION [model_missing] b:" in captured.err
    written = tmp_path / "out" / hook.DEFAULT_RESULTS / FOLDER
    assert sorted(load_run(written)) == ["a"]


def test_a_run_without_a_generator_answer_fails_and_says_so(
    tmp_path: Path, client: list[BenchmarkClient], capsys: pytest.CaptureFixture[str]
) -> None:
    path = write(tmp_path, models=("a",))
    client.append(BenchmarkClient({"a": {"status": "done"}}))

    code = code_of(["run", "-f", str(path), "benchmark", "--results", str(tmp_path)])

    captured = capsys.readouterr()
    assert code == cli.EXIT_RUN_FAILED
    assert "benchmark: a is not recorded:" in captured.err
    assert "holds no metric view generator answer" in captured.err
    assert "benchmark: nothing was recorded" in captured.err


def test_with_json_the_result_alone_is_on_stdout(
    tmp_path: Path, client: list[BenchmarkClient], capsys: pytest.CaptureFixture[str]
) -> None:
    path = write(tmp_path, models=("a",))

    code = code_of(
        ["run", "-f", str(path), "benchmark", "--results", str(tmp_path), "--json"]
    )

    captured = capsys.readouterr()
    assert code == cli.EXIT_OK
    assert json.loads(captured.out)["ok"] is True
    assert f"Benchmark summary: {tmp_path / FOLDER / 'summary.md'}" in captured.err


# ------------------------------------------------- what translated the DAX


LLM_ON = "        use_llm_fallback: true\n"


@pytest.mark.parametrize(
    ("llm", "endpoint"),
    [
        ("", None),
        ("        use_llm_fallback: false\n        llm_model: named\n", None),
        (LLM_ON, GENERATOR_DEFAULT_LLM_MODEL),
        (LLM_ON + "        llm_model: an-endpoint\n", "an-endpoint"),
        (LLM_ON + "        llm_model: ${var:catalog}\n", "main"),
    ],
    ids=["unset", "off", "on-default", "on-named", "on-variable"],
)
def test_the_record_names_the_endpoint_the_run_is_set_to_translate_with(
    tmp_path: Path,
    client: list[BenchmarkClient],
    llm: str,
    endpoint: str | None,
) -> None:
    path = write(tmp_path, models=("a",), llm=llm)

    assert hook.translation_endpoint(load_settings(path, env={}), "a") == endpoint
    code_of(["run", "-f", str(path), "benchmark", "--results", str(tmp_path / "r")])

    record = load_run(tmp_path / "r" / FOLDER)["a"]
    assert record.llm_endpoint == endpoint
    if endpoint:
        assert record.label == (
            f"offline model definition, LLM translation on ({endpoint}), "
            "not deployed, not reconciled"
        )
    else:
        assert record.label == "offline, deterministic translation only, not reconciled"


def test_the_crew_files_own_setting_counts_when_the_settings_file_is_silent(
    tmp_path: Path,
) -> None:
    path = write(tmp_path, models=("a",))
    crew = crew_json(
        "Benchmark crew",
        "crew-2",
        "86",
        tool_configs={"UC Metric View Generator": {"use_llm_fallback": True}},
    )
    (tmp_path / "benchmark.json").write_text(json.dumps(crew), encoding="utf-8")

    endpoint = hook.translation_endpoint(load_settings(path, env={}), "a")

    assert endpoint == GENERATOR_DEFAULT_LLM_MODEL


# ----------------------------------------------------------------- inventory


def test_the_class_of_each_measure_comes_from_the_models_inventory(
    tmp_path: Path, client: list[BenchmarkClient]
) -> None:
    path = write(tmp_path)
    inventory = {"measures": {"Revenue": "aggregate", "Margin | %": "arithmetic"}}
    (tmp_path / "inventory.json").write_text(json.dumps(inventory), encoding="utf-8")
    command = [
        "run",
        "-f",
        str(path),
        "benchmark",
        "--results",
        str(tmp_path / "r"),
        "--var",
        "benchmark_model=demo",
    ]

    assert code_of([*command, "--var", "benchmark_inventory=inventory.json"]) == 0
    record = load_run(tmp_path / "r" / FOLDER)["demo"]
    assert {m.name: m.measure_class for m in record.measures} == inventory["measures"]

    assert code_of([*command, "--var", "benchmark_inventory=missing.json"]) == 2


# ------------------------------------------------------- template and import


def test_the_template_has_the_two_benchmark_runs_and_still_validates(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert code_of(["init", str(tmp_path / "project")]) == 0
    path = tmp_path / "project" / "kasal.yml"

    # benchmark_deploy is a real deploy, so validation wants a warehouse in the scaffold.
    path.write_text(path.read_text().replace('warehouse_id: ""', 'warehouse_id: "wh-test"'))

    assert code_of(["validate", "-f", str(path)]) == 0
    assert "benchmark, benchmark_deploy, benchmark_check" in capsys.readouterr().out
    runs = load_settings(path, env={}).runs
    generator = runs[hook.BENCHMARK_RUN].tool_configs["UC Metric View Generator"]
    assert generator["enable_reconciliation"] is True
    assert generator["max_reconciliation_cycles"] == 1
    assert generator["use_llm_fallback"] is True
    assert generator["llm_model"] == GENERATOR_DEFAULT_LLM_MODEL
    assert runs["benchmark_deploy"].tool_configs["Metric View Deployer"]["dry_run"] is False
    deployer = runs[hook.CHECK_RUN].tool_configs["Metric View Deployer"]
    assert deployer["mode"] == "check"
    assert deployer["yaml_specs_json"] == "${output:benchmark/metric_views.json}"


def test_the_hook_imports_without_the_backend() -> None:
    import subprocess
    import sys

    packaging = Path(cli.__file__).resolve().parents[1]
    done = subprocess.run(
        [
            sys.executable,
            "-c",
            "import sys; import kasal.sdk.benchmark.hook; "
            "sys.exit(any(m == 'src' or m.startswith('src.') for m in sys.modules))",
        ],
        cwd=packaging,
        capture_output=True,
        text=True,
        check=False,
    )
    assert done.returncode == 0, done.stderr
