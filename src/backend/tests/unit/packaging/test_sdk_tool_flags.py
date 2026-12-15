"""What a tool flagged is visible, and a partial read does not pass as a success.

The real case (2026-12-07): the Pipeline Config Generator's relationships query
timed out, the tool answered with the warning below and no relationships, the
run ended COMPLETED with exit code 0 and nothing printed, and `generate` built
on a model without relationships.

The answers have the shape the tool returns (`_assemble_output` of
`services/tools/pipeline_config_generator_tool.py`), with example values. The
runner and the writer are the real ones; only the server is a fake.
"""

import json
from pathlib import Path
from typing import Any

import pytest

from kasal import cli
from kasal.sdk import runner
from kasal.sdk.artifacts import write_run_outputs
from kasal.sdk.outcomes import RunOutcome
from kasal.sdk.settings import load_settings
from kasal.sdk.tool_flags import degraded_reason, tool_flags, withheld_note
from kasal.sdk.validation import validate

from .test_sdk_runner import (
    SECRET,
    TOOL,
    FakeClient,
    crew_json,
    execute,
    flow_json,
    resolver_for,
    write_project,
)
from .test_sdk_runner_models import BulkClient
from .test_sdk_runner_models import project as model_project
from .test_sdk_runner_models import rows_of, summary_of

# The warning exactly as the run reported it.
WARNING = (
    "API 1 (Relationships) failed (SA + SP): HTTPSConnectionPool(host="
    "'api.powerbi.com', port=443): Read timed out. (read timeout=60)"
)
REPORT_WARNING = (
    "No report_id supplied and none auto-discovered for this dataset — measure "
    "DAX may be degraded (report visual bindings carry full measure expressions). "
    "Supply a report_id for best quality."
)
MEASURES = [{"measure_name": "Net Sales", "dax_expression": "SUM(Fact_Sales[amount])"}]
RELATIONSHIPS = [
    {
        "from_table": "Fact_Sales",
        "from_column": "customer_key",
        "to_table": "Dim_Customer",
        "to_column": "customer_key",
    }
]
HANDED_OVER = ("pipeline_config.json", "measures.json", "relationships.json")

RUNS = (
    "  config:\n"
    "    definition: crews/config.json\n"
    "    tool_configs:\n"
    f"      {TOOL}:\n"
    "        catalog: ${var:catalog}\n"
    "        client_secret: ${secret:client_secret}\n"
    "  generate:\n"
    "    definition: crews/generate.json\n"
    "    tool_configs:\n"
    "      UC Metric View Generator:\n"
    "        config_json: ${output:config/pipeline_config.json}\n"
    "        relationships_json: ${output:config/relationships.json}\n"
)
CREWS = {
    "crews/config.json": crew_json("Config crew", "crew-1", "90"),
    "crews/generate.json": crew_json("Generate crew", "crew-2", "86"),
}


def config_answer(
    *,
    warnings: list[str] | None = None,
    degraded: list[str] | None = None,
    relationships: list[dict[str, Any]] | None = None,
    with_degraded_field: bool = True,
) -> dict[str, Any]:
    relationships = RELATIONSHIPS if relationships is None else relationships
    answer: dict[str, Any] = {
        "proposed_config": {"catalog": "main", "join_key_map": {}},
        "measures_json": MEASURES,
        "mquery_json": [],
        "relationships_json": relationships,
        "summary": {
            "relationships_extracted": len(relationships),
            "measures_extracted": len(MEASURES),
            "dax_degraded": False,
        },
        "warnings": warnings or [],
        "enrichment_log": [{"tier": "P3", "status": "skipped"}],
    }
    if with_degraded_field:
        answer["degraded"] = degraded or []
    return answer


#: What the tool of that day answered: a warning, no relationships, no marker.
ANSWER_OF_THAT_DAY = config_answer(
    warnings=[WARNING], relationships=[], with_degraded_field=False
)
DEGRADED = config_answer(
    warnings=[WARNING], degraded=["relationships"], relationships=[]
)


def wrapped(answer: dict[str, Any]) -> dict[str, Any]:
    """A tool's answer as the run record holds it."""
    return {"content": json.dumps(answer)}


@pytest.fixture
def settings(tmp_path: Path) -> Any:
    return load_settings(write_project(tmp_path, RUNS, **CREWS), env={})


def client_answering(answer: dict[str, Any]) -> FakeClient:
    client = FakeClient()
    client.results["exec-1"] = wrapped(answer)
    return client


def result_json(settings: Any, run: str = "config") -> dict[str, Any]:
    """The result of the last run that succeeded."""
    return json.loads((settings.output_dir / run / "result.json").read_text())


def failed_json(settings: Any, run: str = "config") -> dict[str, Any]:
    """The result of the last run that did not succeed (kept under ``.failed/``)."""
    path = settings.output_dir / run / ".failed" / "result.json"
    return json.loads(path.read_text())


# ------------------------------------------------------ reading the answers


def test_warnings_and_degraded_are_read_from_a_wrapped_answer() -> None:
    flags = tool_flags(wrapped(DEGRADED))

    assert flags.warnings == (WARNING,)
    assert flags.degraded == ("relationships",)


def test_the_result_is_read_first_then_the_trace_and_each_text_once() -> None:
    flags = tool_flags(
        wrapped(config_answer(warnings=[REPORT_WARNING])),
        [config_answer(warnings=[REPORT_WARNING, WARNING], degraded=["table_sources"])],
    )

    assert flags.warnings == (REPORT_WARNING, WARNING)
    assert flags.degraded == ("table_sources",)


def test_an_answer_without_flags_has_none() -> None:
    assert tool_flags(wrapped(config_answer())) == tool_flags({"status": "done"})
    assert tool_flags(None).warnings == () and tool_flags("prose").degraded == ()


def test_a_key_of_that_name_inside_handed_on_data_is_not_a_flag() -> None:
    answer = config_answer()
    answer["proposed_config"] = {"warnings": ["a config key"], "degraded": ["x"]}
    answer["report_scope"] = {"warnings": ["a scope note"]}
    answer["summary"]["dax_degraded"] = True  # a number of the tool, not the marker

    assert tool_flags(answer) == tool_flags({})


def test_only_texts_count() -> None:
    flags = tool_flags({"warnings": ["  one  ", "", 3, None], "degraded": True})

    assert flags.warnings == ("one",) and flags.degraded == ()


# ------------------------------------------------------------- result.json


def test_a_plain_warning_is_written_and_changes_nothing_else(tmp_path: Path) -> None:
    written = write_run_outputs(
        tmp_path,
        execution={
            "execution_id": "e",
            "status": "COMPLETED",
            "result": wrapped(ANSWER_OF_THAT_DAY),
        },
        history=[],
        traces=[],
    )

    record = json.loads((tmp_path / "result.json").read_text())
    assert record["tool_warnings"] == [WARNING]
    assert record["degraded"] == [] and record["withheld"] == []
    assert record["tool_errors"] == [] and record["skipped"] == []
    assert written.tool_warnings == (WARNING,) and written.degraded == ()
    assert {"pipeline_config.json", "relationships.json"} <= {
        path.name for path in written.files
    }


def test_a_degraded_answer_is_named_and_its_hand_off_files_are_withheld(
    tmp_path: Path,
) -> None:
    written = write_run_outputs(
        tmp_path,
        execution={
            "execution_id": "e",
            "status": "COMPLETED",
            "result": wrapped(DEGRADED),
        },
        history=[],
        traces=[],
    )

    record = json.loads((tmp_path / "result.json").read_text())
    assert record["degraded"] == ["relationships"]
    assert record["tool_warnings"] == [WARNING]
    assert set(HANDED_OVER) <= set(record["withheld"])
    assert written.withheld == tuple(record["withheld"])
    assert record["skipped"] == [], "withheld is not 'contains a credential'"
    for name in record["withheld"]:
        assert not (tmp_path / name).exists()
    # The record itself keeps what the tool answered, to read.
    assert record["result"]["relationships_json"] == []


def test_a_stored_configuration_of_a_degraded_run_is_withheld_too(
    tmp_path: Path,
) -> None:
    """The history row is written by the tool before the answer: same partial model."""
    stored = {
        "target_format": "pipeline_config",
        "output_data": {"proposed_config": {"catalog": "main"}},
    }
    write_run_outputs(
        tmp_path,
        execution={
            "execution_id": "e",
            "status": "COMPLETED",
            "result": wrapped(DEGRADED),
        },
        history=[stored],
        traces=[],
    )

    assert not (tmp_path / "pipeline_config.json").exists()


def test_a_flows_degraded_answer_is_found_in_its_trace(tmp_path: Path) -> None:
    trace = {
        "event_type": "tool_usage",
        "trace_metadata": {"operation": "tool_finished", "tool_name": TOOL},
        "output": {"content": json.dumps(DEGRADED)},
    }
    written = write_run_outputs(
        tmp_path,
        execution={
            "execution_id": "e",
            "status": "COMPLETED",
            "result": {"status": "done"},
        },
        history=[],
        traces=[trace],
    )

    assert written.degraded == ("relationships",)
    assert written.tool_warnings == (WARNING,)
    assert not (tmp_path / "relationships.json").exists()


def test_a_warning_goes_through_the_same_scrub_as_everything_else(
    tmp_path: Path,
) -> None:
    leaky = f"API 3 (Admin Scanner) failed: 401 for client_secret={SECRET}"
    written = write_run_outputs(
        tmp_path,
        execution={
            "execution_id": "e",
            "status": "COMPLETED",
            "result": wrapped(config_answer(warnings=[leaky], degraded=[SECRET])),
        },
        history=[],
        traces=[],
        secrets=[SECRET],
    )

    assert SECRET not in (tmp_path / "result.json").read_text()
    assert all(SECRET not in text for text in written.tool_warnings)
    assert all(SECRET not in text for text in written.degraded)
    assert "API 3 (Admin Scanner) failed" in written.tool_warnings[0]


def test_an_answer_without_warnings_is_written_as_before(tmp_path: Path) -> None:
    written = write_run_outputs(
        tmp_path,
        execution={
            "execution_id": "e",
            "status": "COMPLETED",
            "result": wrapped(config_answer()),
        },
        history=[],
        traces=[],
    )

    record = json.loads((tmp_path / "result.json").read_text())
    assert (record["tool_warnings"], record["degraded"], record["withheld"]) == (
        [],
        [],
        [],
    )
    assert written.tool_warnings == () and written.degraded == ()
    assert json.loads((tmp_path / "relationships.json").read_text()) == RELATIONSHIPS


# ------------------------------------------------------------------ the run


def test_a_degraded_run_has_failed_and_the_next_run_is_not_started(
    settings: Any,
) -> None:
    client = client_answering(DEGRADED)

    outcomes, events = execute(settings, ["config", "generate"], client)

    assert [(o.name, o.status, o.ok) for o in outcomes] == [("config", "FAILED", False)]
    error = outcomes[0].error or ""
    assert "relationships missing" in error and "run it again" in error
    assert "Read timed out" in error
    assert outcomes[0].degraded == ("relationships",)
    assert outcomes[0].warnings == (WARNING,)
    assert [c[1][0] for c in client.calls if c[0] == "import_crew"] == ["Config crew"]
    assert f"warning: config: {WARNING}" in events
    assert any(line.startswith("config: FAILED — ") for line in events)
    assert failed_json(settings)["degraded"] == ["relationships"]


def test_a_plain_warning_is_printed_and_the_command_carries_on(settings: Any) -> None:
    """A tool that does not mark its answer as degraded has only warned."""
    client = client_answering(ANSWER_OF_THAT_DAY)

    outcomes, events = execute(settings, ["config", "generate"], client)

    assert [(o.name, o.status) for o in outcomes] == [
        ("config", "COMPLETED"),
        ("generate", "COMPLETED"),
    ]
    assert outcomes[0].warnings == (WARNING,) and outcomes[0].degraded == ()
    assert outcomes[0].error is None
    assert f"warning: config: {WARNING}" in events
    assert result_json(settings)["tool_warnings"] == [WARNING]


def test_a_run_without_warnings_is_reported_as_it_always_was(settings: Any) -> None:
    client = client_answering(config_answer())

    outcomes, events = execute(settings, ["config", "generate"], client)

    assert all(o.ok for o in outcomes)
    assert not any(line.startswith("warning:") for line in events)
    assert outcomes[0].as_dict() == {
        "name": "config",
        "execution_id": "exec-1",
        "status": "COMPLETED",
        "ok": True,
        "error": None,
        "files": [str(path) for path in outcomes[0].files],
    }


def test_a_warning_printed_by_the_run_holds_no_credential(settings: Any) -> None:
    leaky = f"Fabric TMDL fallback failed: invalid_client for secret {SECRET}"
    client = client_answering(
        config_answer(warnings=[leaky], degraded=["table_sources"])
    )

    outcomes, events = execute(settings, ["config"], client)

    assert outcomes[0].status == "FAILED"
    assert SECRET not in "\n".join(events)
    assert SECRET not in (outcomes[0].error or "")
    assert SECRET not in json.dumps(outcomes[0].as_dict())
    assert any(line.startswith("warning: config: Fabric TMDL") for line in events)


def test_a_flow_whose_first_crew_read_only_a_part_has_failed(tmp_path: Path) -> None:
    runs = (
        "  pipeline:\n"
        "    definition: flows/flow.json\n"
        "    crews:\n"
        "      - crews/config.json\n"
        "      - crews/generate.json\n"
    )
    files = {
        **CREWS,
        "flows/flow.json": flow_json(
            [("crew-1", "Config crew"), ("crew-2", "Generate crew")]
        ),
    }
    settings = load_settings(write_project(tmp_path, runs, **files), env={})

    class FlowClient(FakeClient):
        async def traces(self, execution_id: str) -> list[dict[str, Any]]:
            return [
                {
                    "event_type": "tool_usage",
                    "trace_metadata": {"operation": "tool_finished", "tool_name": TOOL},
                    "output": {"content": json.dumps(DEGRADED)},
                }
            ]

    client = FlowClient()
    client.results["exec-1"] = {"status": "the last crew's answer"}

    outcomes, events = execute(settings, ["pipeline"], client)

    assert (outcomes[0].status, outcomes[0].degraded) == ("FAILED", ("relationships",))
    assert f"warning: pipeline: {WARNING}" in events


# ------------------------------------- a later command cannot build on the part


def test_generate_alone_after_a_degraded_config_run_is_refused_and_says_why(
    settings: Any,
) -> None:
    execute(settings, ["config"], client_answering(DEGRADED))
    folder = settings.output_dir / "config"
    assert not (folder / "relationships.json").exists()
    assert not (folder / "pipeline_config.json").exists()

    problems = [p for p in validate(settings, ["generate"]) if p.blocking]

    text = " ".join(str(problem) for problem in problems)
    assert "do not exist yet" in text
    assert "read the model only in part (relationships missing)" in text
    assert "kasal run config generate" in text


def test_a_run_started_without_validation_is_not_started_and_says_why(
    settings: Any,
) -> None:
    execute(settings, ["config"], client_answering(DEGRADED))
    client = FakeClient()

    outcomes, _ = execute(settings, ["generate"], client)

    assert outcomes[0].status == "NOT_STARTED"
    assert "read the model only in part" in (outcomes[0].error or "")
    assert not [c for c in client.calls if c[0] == "run_crew"]


def test_a_degraded_run_keeps_the_last_complete_outputs_and_withholds_its_own(
    settings: Any,
) -> None:
    """A degraded run has failed: the last complete outputs stay in place (the
    failed run's own files are under ``.failed/``), and what it withheld is not
    written there either."""
    execute(settings, ["config"], client_answering(config_answer()))
    folder = settings.output_dir / "config"
    kept = (folder / "relationships.json").read_text(encoding="utf-8")

    execute(settings, ["config"], client_answering(DEGRADED))

    assert (folder / "relationships.json").read_text(encoding="utf-8") == kept
    assert not (folder / ".failed" / "relationships.json").exists()
    assert not (folder / ".failed" / "pipeline_config.json").exists()
    assert "pipeline_config.json" in failed_json(settings)["withheld"]


def test_the_note_is_empty_for_a_file_that_was_not_withheld(tmp_path: Path) -> None:
    assert withheld_note(tmp_path / "relationships.json") == ""
    (tmp_path / "result.json").write_text(json.dumps({"withheld": [], "degraded": []}))
    assert withheld_note(tmp_path / "relationships.json") == ""
    (tmp_path / "result.json").write_text("not json")
    assert withheld_note(tmp_path / "relationships.json") == ""


def test_the_reason_names_what_is_missing_the_cause_and_what_to_do() -> None:
    reason = degraded_reason(
        ["relationships"], [WARNING, REPORT_WARNING], ["relationships.json"]
    )

    assert "relationships missing" in reason
    assert "Read timed out" in reason and "and 1 more warning(s)" in reason
    assert "run it again" in reason
    assert "relationships.json were not written" in reason


# ------------------------------------------------- the summary of a model list


def test_the_summary_row_of_a_model_carries_its_warnings_and_what_is_missing(
    tmp_path: Path,
) -> None:
    settings = model_project(tmp_path, ["a", "b"])

    class OneDegraded(BulkClient):
        @staticmethod
        def answer(crew: str) -> Any:
            if crew == "Config crew [a]":
                return wrapped(DEGRADED)
            if crew == "Config crew [b]":
                return wrapped(config_answer(warnings=[REPORT_WARNING]))
            return BulkClient.answer(crew)

    outcomes, events = execute(settings, ["config", "generate"], OneDegraded())

    rows = rows_of(settings, "config")
    assert (rows["a"]["status"], rows["a"]["ok"]) == ("FAILED", False)
    assert rows["a"]["degraded"] == ["relationships"]
    assert rows["a"]["warnings"] == [WARNING]
    assert "relationships missing" in rows["a"]["error"]
    assert (rows["b"]["status"], rows["b"]["warnings"]) == (
        "COMPLETED",
        [REPORT_WARNING],
    )
    assert "degraded" not in rows["b"]
    assert summary_of(settings, "config")["failed"] == 1
    # a's generate is not started; b's is.
    assert [(o.model, o.name, o.status) for o in outcomes] == [
        ("a", "config", "FAILED"),
        ("a", "generate", "SKIPPED"),
        ("b", "config", "COMPLETED"),
        ("b", "generate", "COMPLETED"),
    ]
    markdown = (settings.output_dir / "config" / "summary.md").read_text()
    assert "Warnings of a:" in markdown and "Read timed out" in markdown
    assert "Warnings of b:" in markdown
    assert f"warning: config[a]: {WARNING}" in events


def test_a_summary_row_without_flags_has_no_new_keys(tmp_path: Path) -> None:
    settings = model_project(tmp_path, ["a"])

    execute(settings, ["config"], BulkClient())

    row = rows_of(settings, "config")["a"]
    assert "warnings" not in row and "degraded" not in row
    assert (
        "Warnings of" not in (settings.output_dir / "config" / "summary.md").read_text()
    )


# ------------------------------------------------------- the command line


def run_cli(
    monkeypatch: pytest.MonkeyPatch,
    path: Path,
    client: FakeClient,
    argv: list[str],
) -> int:
    """`kasal run` with the real runner on a fake server."""
    real = runner.run

    async def run(settings: Any, names: Any, **options: Any) -> list[RunOutcome]:
        return await real(
            settings,
            names,
            client=client,  # type: ignore[arg-type]
            resolver=resolver_for(settings),
            **options,
        )

    monkeypatch.setattr(runner, "run", run)
    monkeypatch.setattr(
        runner, "validate", lambda *_args, **_kwargs: []
    )  # the secret scope is the fake resolver's
    try:
        cli.main(["run", "-f", str(path), *argv])
    except SystemExit as exit_:
        return int(exit_.code or 0)
    return 0


@pytest.fixture
def project_file(tmp_path: Path) -> Path:
    return write_project(tmp_path, RUNS, **CREWS)


def test_the_command_prints_the_warning_fails_and_does_not_start_generate(
    project_file: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    client = client_answering(DEGRADED)

    code = run_cli(monkeypatch, project_file, client, ["config", "generate"])

    captured = capsys.readouterr()
    assert code == cli.EXIT_RUN_FAILED == 1
    assert f"warning: config: {WARNING}" in captured.err
    assert "config: FAILED — " in captured.err
    assert "relationships missing" in captured.err
    assert "FAILED" in captured.out and "SKIPPED" in captured.out
    assert WARNING not in captured.out
    assert [c[1][0] for c in client.calls if c[0] == "import_crew"] == ["Config crew"]


def test_json_carries_the_warnings_and_what_is_missing(
    project_file: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    code = run_cli(
        monkeypatch,
        project_file,
        client_answering(DEGRADED),
        ["config", "generate", "--json"],
    )

    captured = capsys.readouterr()
    result = json.loads(captured.out)
    assert code == 1 and result["ok"] is False
    assert result["skipped"] == ["generate"]
    (run,) = result["runs"]
    assert (run["name"], run["status"], run["ok"]) == ("config", "FAILED", False)
    assert run["warnings"] == [WARNING]
    assert run["degraded"] == ["relationships"]
    assert f"warning: config: {WARNING}" in captured.err


def test_a_plain_warning_is_on_stderr_and_in_json_and_the_exit_code_stays_0(
    project_file: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    code = run_cli(
        monkeypatch,
        project_file,
        client_answering(ANSWER_OF_THAT_DAY),
        ["config", "generate", "--json"],
    )

    captured = capsys.readouterr()
    result = json.loads(captured.out)
    assert code == 0 and result["ok"] is True
    assert result["runs"][0]["warnings"] == [WARNING]
    assert "degraded" not in result["runs"][0]
    assert "warnings" not in result["runs"][1]
    assert f"warning: config: {WARNING}" in captured.err


def test_a_clean_run_prints_no_warning_and_its_json_has_no_new_keys(
    project_file: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    code = run_cli(
        monkeypatch,
        project_file,
        client_answering(config_answer()),
        ["config", "--json"],
    )

    captured = capsys.readouterr()
    assert code == 0
    assert set(json.loads(captured.out)["runs"][0]) == {
        "name",
        "execution_id",
        "status",
        "ok",
        "error",
        "files",
    }
    assert "warning:" not in captured.err
