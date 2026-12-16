"""What a run leaves on disk, from realistic run records and history rows."""

import base64
import json
import os
from pathlib import Path
from urllib.parse import quote

import pytest

from kasal.sdk.artifacts import (
    ARTIFACT_FILES,
    REDACTED,
    OutputError,
    WrittenOutputs,
    scrub,
    write_run_outputs,
)
from kasal.sdk.handoff import HANDOFF_FILES

SECRET = 's3cr3t "quoted" \\ välue/+&'

YAML_SALES = "version: 1.1\nsource: main.sales.fact_sales\n"
SQL_SALES = "CREATE OR REPLACE VIEW main.ucmv.ucm_fact_sales WITH METRICS LANGUAGE YAML AS $$...$$"


def _ucmv_answer(**extra) -> dict:
    return {
        "yaml": {"ucm_fact_sales": YAML_SALES},
        "sql": {"ucm_fact_sales": SQL_SALES},
        "stats": {"views": 1},
        "migration_report": "# Migration report\n\n1 view generated.",
        "review_csv": "measure,status\nRevenue,match\n",
        "report_scope": {
            "csv": "object_type,name,decision\nmeasure,Revenue,keep\n",
            "kasal_gaps": [],
        },
        **extra,
    }


def _history_row(
    row_id: int, target: str, output: dict, created: str = "2026-01-01T10:00:00"
) -> dict:
    return {
        "id": row_id,
        "target_format": target,
        "created_at": created,
        "output_data": output,
    }


def _names(written: WrittenOutputs, root: Path) -> set[str]:
    return {str(path.relative_to(root.resolve())) for path in written.files}


def _record(root: Path) -> dict:
    return json.loads((root / "result.json").read_text())


def test_a_metric_view_run_writes_every_deliverable(tmp_path):
    execution = {
        "execution_id": "run-1",
        "status": "COMPLETED",
        "run_name": "Sales metric views",
        "result": {"content": json.dumps(_ucmv_answer())},
        "inputs": {"tool_configs": {"client_secret": "s3cr3t-value"}},
    }
    history = [
        _history_row(
            1,
            "uc_metrics",
            {
                "yaml": {"ucm_fact_sales": YAML_SALES},
                "sql": {"ucm_fact_sales": SQL_SALES},
                "pbi_ucmv_mapping": {"ucm_fact_sales": "measures: []\n"},
            },
        ),
        _history_row(
            2,
            "pipeline_config",
            {"proposed_config": {"catalog": "main", "tables": ["fact_sales"]}},
        ),
    ]
    files = write_run_outputs(
        tmp_path,
        execution=execution,
        history=history,
        traces=[{"id": 1, "event_type": "tool"}],
    )

    assert _names(files, tmp_path) == {
        "result.json",
        "traces.jsonl",
        "metric_views/ucm_fact_sales.yml",
        "metric_views.json",
        "source_layer_ddl.json",
        "sql/ucm_fact_sales.sql",
        "mappings/ucm_fact_sales.mapping_candidates.yml",
        "pipeline_config.json",
        "report.md",
        "review.csv",
        "scope.csv",
    }
    assert (tmp_path / "metric_views" / "ucm_fact_sales.yml").read_text() == YAML_SALES
    assert (
        json.loads((tmp_path / "pipeline_config.json").read_text())["catalog"] == "main"
    )
    assert (tmp_path / "report.md").read_text().startswith("# Migration report")
    record = json.loads((tmp_path / "result.json").read_text())
    assert record["execution_id"] == "run-1" and record["status"] == "COMPLETED"
    assert record["result"]["stats"] == {"views": 1}, "the text wrapping is removed"
    assert record["redactions"] == []
    assert record["skipped"] == [] and record["tool_errors"] == []
    # The run stored a pipeline config and its trace does not hold the config
    # generator's answer, so what that answer carries besides is named.
    assert record["unavailable"] == sorted(HANDOFF_FILES.values())
    assert files.skipped == () and files.tool_errors == ()
    assert json.loads((tmp_path / "metric_views.json").read_text()) == {
        "ucm_fact_sales": YAML_SALES
    }, "the deployer takes the definitions by their own names"
    assert {
        name for name in _names(files, tmp_path) if "/" not in name
    } <= ARTIFACT_FILES


def test_the_runs_inputs_are_never_written(tmp_path):
    execution = {
        "execution_id": "run-1",
        "status": "FAILED",
        "error": "Failed to prepare crew",
        "result": None,
        "inputs": {"client_secret": "s3cr3t-value"},
        "execution_inputs": {"client_secret": "s3cr3t-value"},
        "execution_config": {"llm_token": "s3cr3t-value"},
        "agents_yaml": "tool_configs: {client_secret: s3cr3t-value}",
        "tasks_yaml": "tool_configs: {client_secret: s3cr3t-value}",
    }
    files = write_run_outputs(tmp_path, execution=execution, history=[], traces=[])
    assert _names(files, tmp_path) == {"result.json"}
    text = (tmp_path / "result.json").read_text()
    assert "s3cr3t-value" not in text
    assert json.loads(text)["error"] == "Failed to prepare crew"


def test_a_credential_in_the_result_is_replaced_and_listed(tmp_path):
    result = {
        "config": {
            "client_secret": "s3cr3t-value",
            "catalog": "main",
            "max_tokens": 4000,
        },
        "steps": [{"access_token": "tok-value"}],
        "client_secret": "",
    }
    traces = [{"id": 1, "output": {"llm_token": "tok-value", "tokens_used": 12}}]
    write_run_outputs(
        tmp_path,
        execution={"execution_id": "r", "result": result},
        history=[],
        traces=traces,
    )

    everything = (tmp_path / "result.json").read_text() + (
        tmp_path / "traces.jsonl"
    ).read_text()
    assert "s3cr3t-value" not in everything and "tok-value" not in everything
    record = json.loads((tmp_path / "result.json").read_text())
    assert record["result"]["config"] == {
        "client_secret": REDACTED,
        "catalog": "main",
        "max_tokens": 4000,
    }
    assert record["result"]["client_secret"] == "", "an empty value is not a credential"
    assert record["redactions"] == [
        "result.config.client_secret",
        "result.steps[0].access_token",
        "traces[0].output.llm_token",
    ]
    assert (
        json.loads((tmp_path / "traces.jsonl").read_text())["output"]["tokens_used"]
        == 12
    )


def test_view_names_cannot_escape_the_output_directory(tmp_path):
    out = tmp_path / "out"
    history = [
        _history_row(
            1,
            "uc_metrics",
            {
                "yaml": {
                    "../../etc/passwd": "a: 1",
                    "/abs/olute": "b: 2",
                    "..": "c: 3",
                    "a b/c": "d: 4",
                },
                "sql": {"..\\..\\win": "SELECT 1"},
            },
        )
    ]
    files = write_run_outputs(
        out, execution={"execution_id": "r"}, history=history, traces=[]
    )
    assert all(path.is_relative_to(out.resolve()) for path in files.files)
    assert _names(files, out) == {
        "metric_views/etc_passwd.yml",
        "metric_views/abs_olute.yml",
        "metric_views/view.yml",
        "metric_views/a_b_c.yml",
        "metric_views.json",
        "sql/win.sql",
        "result.json",
    }
    assert not (tmp_path / "etc").exists()
    assert set(json.loads((out / "metric_views.json").read_text())) == {
        "../../etc/passwd",
        "/abs/olute",
        "..",
        "a b/c",
    }, "the names inside the file are the views' own; only file names are cleaned"


def test_views_whose_names_collide_once_cleaned_each_get_a_file(tmp_path):
    history = [
        _history_row(
            1,
            "uc_metrics",
            {
                "yaml": {
                    "Sales View": "a: 1",
                    "sales/view": "b: 2",
                    "sales view": "c: 3",
                }
            },
        )
    ]
    files = write_run_outputs(tmp_path, execution={}, history=history, traces=[])
    names = sorted(p.name for p in files.files if p.parent.name == "metric_views")
    assert names == ["Sales_View.yml", "sales_view_2.yml", "sales_view_3.yml"]


def test_the_newest_history_row_wins(tmp_path):
    history = [
        _history_row(
            5, "uc_metrics", {"yaml": {"v": "new: true"}}, created="2026-01-02T10:00:00"
        ),
        _history_row(
            9, "uc_metrics", {"yaml": {"v": "old: true"}}, created="2026-01-01T10:00:00"
        ),
        _history_row(
            6, "uc_metrics", {"yaml": {}}, created="2026-01-03T10:00:00"
        ),  # a run that built nothing
    ]
    write_run_outputs(tmp_path, execution={}, history=history, traces=[])
    assert (tmp_path / "metric_views" / "v.yml").read_text() == "new: true\n"


def test_without_history_the_views_come_from_the_runs_own_answer(tmp_path):
    files = write_run_outputs(
        tmp_path,
        execution={"result": json.dumps(_ucmv_answer())},
        history=[],
        traces=[],
    )
    assert "metric_views/ucm_fact_sales.yml" in _names(files, tmp_path)
    assert "sql/ucm_fact_sales.sql" in _names(files, tmp_path)


def test_a_flow_result_is_searched_for_the_generators_answer(tmp_path):
    flow_result = {
        "status": "completed",
        "crews": [
            {"name": "config", "output": "plain text"},
            {"name": "generator", "output": json.dumps(_ucmv_answer())},
        ],
    }
    files = write_run_outputs(
        tmp_path, execution={"result": flow_result}, history=[], traces=[]
    )
    assert {
        "report.md",
        "review.csv",
        "scope.csv",
        "metric_views/ucm_fact_sales.yml",
    } <= _names(files, tmp_path)


def test_a_plain_text_result_is_kept_as_text(tmp_path):
    write_run_outputs(
        tmp_path, execution={"result": {"content": "All done."}}, history=[], traces=[]
    )
    assert json.loads((tmp_path / "result.json").read_text())["result"] == {
        "content": "All done."
    }


def test_a_non_text_view_definition_is_written_as_json(tmp_path):
    history = [_history_row(1, "uc_metrics", {"yaml": {"v": {"version": 1.1}}})]
    write_run_outputs(tmp_path, execution={}, history=history, traces=[])
    assert json.loads((tmp_path / "metric_views" / "v.yml").read_text()) == {
        "version": 1.1
    }


def test_writing_twice_replaces_the_files_and_leaves_others_alone(tmp_path):
    (tmp_path / "notes.txt").write_text("mine")
    first = write_run_outputs(
        tmp_path, execution={"status": "FAILED"}, history=[], traces=[]
    )
    second = write_run_outputs(
        tmp_path, execution={"status": "COMPLETED"}, history=[], traces=[]
    )
    assert first.files == second.files
    assert json.loads((tmp_path / "result.json").read_text())["status"] == "COMPLETED"
    assert (tmp_path / "notes.txt").read_text() == "mine"


# ----------------------------------------------------------- views of one run


def test_every_generator_call_of_the_run_contributes_its_views(tmp_path):
    """A flow can call the generator twice; a retry replaces only what it rebuilt."""
    history = [
        _history_row(
            1,
            "uc_metrics",
            {"yaml": {"sales": "v: 1", "stock": "v: 1"}, "sql": {"sales": "S1"}},
            created="2026-01-01T10:00:00",
        ),
        _history_row(
            2,
            "uc_metrics",
            {"yaml": {"sales": "v: 2"}, "sql": {"sales": "S2", "stock": ""}},
            created="2026-01-01T11:00:00",
        ),
    ]
    write_run_outputs(tmp_path, execution={}, history=history, traces=[])
    assert (tmp_path / "metric_views" / "sales.yml").read_text() == "v: 2\n"
    assert (tmp_path / "metric_views" / "stock.yml").read_text() == "v: 1\n"
    assert (tmp_path / "sql" / "sales.sql").read_text() == "S2\n"
    assert json.loads((tmp_path / "metric_views.json").read_text()) == {
        "sales": "v: 2",
        "stock": "v: 1",
    }


def test_the_files_of_one_view_share_a_name(tmp_path):
    """'Sales View' has no SQL; the SQL of 'sales/view' must not land beside its YAML."""
    history = [
        _history_row(
            1,
            "uc_metrics",
            {
                "yaml": {"Sales View": "a: 1", "sales/view": "b: 2"},
                "sql": {"sales/view": "SELECT 2", "Sales View": ""},
                "pbi_ucmv_mapping": {"sales/view": "m: 2"},
            },
        )
    ]
    files = write_run_outputs(tmp_path, execution={}, history=history, traces=[])
    assert _names(files, tmp_path) == {
        "metric_views/Sales_View.yml",
        "metric_views/sales_view_2.yml",
        "sql/sales_view_2.sql",
        "mappings/sales_view_2.mapping_candidates.yml",
        "metric_views.json",
        "result.json",
    }
    assert (tmp_path / "metric_views" / "sales_view_2.yml").read_text() == "b: 2\n"


# ------------------------------------------------------------------ flow runs


def test_in_a_flow_the_report_files_come_from_the_trace_of_the_tool_call(tmp_path):
    """A flow's result is its LAST crew's answer; the generator's is in a trace."""
    history = [_history_row(1, "uc_metrics", {"yaml": {"v": "a: 1"}, "sql": {}})]
    traces = [
        {"id": 1, "event_type": "tool_usage", "output": "plain text"},
        {"id": 2, "event_type": "tool_usage", "output": json.dumps(_ucmv_answer())},
    ]
    files = write_run_outputs(
        tmp_path,
        execution={"result": {"content": "Genie space created."}},
        history=history,
        traces=traces,
    )
    assert {"report.md", "review.csv", "scope.csv"} <= _names(files, tmp_path)
    assert _record(tmp_path)["unavailable"] == []


def test_report_files_that_exist_nowhere_are_named_as_unavailable(tmp_path):
    history = [_history_row(1, "uc_metrics", {"yaml": {"v": "a: 1"}, "sql": {}})]
    files = write_run_outputs(
        tmp_path,
        execution={"result": {"status": "completed", "message": "Flow completed"}},
        history=history,
        traces=[{"id": 1, "output": '{"yaml": {"v": "cut off he'}],
    )
    assert "report.md" not in _names(files, tmp_path)
    assert _record(tmp_path)["unavailable"] == ["report.md", "review.csv", "scope.csv"]


def test_a_run_that_generated_nothing_has_nothing_unavailable(tmp_path):
    write_run_outputs(
        tmp_path, execution={"result": {"content": "done"}}, history=[], traces=[]
    )
    assert _record(tmp_path)["unavailable"] == []


# ---------------------------------------------------------------- credentials


def _forms_of(secret: str) -> list[str]:
    return [
        secret,
        json.dumps(secret)[1:-1],
        json.dumps(json.dumps(secret)[1:-1])[1:-1],  # JSON text inside JSON text
        quote(secret, safe=""),
        base64.b64encode(secret.encode()).decode(),
        base64.urlsafe_b64encode(secret.encode()).decode().rstrip("="),
    ]


@pytest.mark.parametrize("form", range(6))
def test_scrub_finds_a_secret_in_each_form_it_can_arrive_in(form):
    text = _forms_of(SECRET)[form]
    assert scrub(f"request failed: [{text}] sent", [SECRET]) == (
        f"request failed: [{REDACTED}] sent"
    )


def test_scrub_covers_keys_values_and_nesting_and_leaves_the_rest():
    value = {
        "note": f"token was {SECRET}",
        SECRET: [1, {"deep": (SECRET, "kept")}],
        "count": 3,
        "flag": None,
    }
    assert scrub(value, [SECRET]) == {
        "note": f"token was {REDACTED}",
        REDACTED: [1, {"deep": [REDACTED, "kept"]}],
        "count": 3,
        "flag": None,
    }


def test_scrub_does_not_search_for_a_secret_too_short_to_be_one():
    assert (
        scrub("abc is everywhere: abcabc", ["abc", ""]) == "abc is everywhere: abcabc"
    )
    assert scrub("main.sales", []) == "main.sales"


def test_a_secret_inside_the_wrapped_result_is_masked_after_unwrapping(tmp_path):
    """The run record carries the answer as escaped text; the file must not carry
    the secret decoded."""
    answer = {"note": f"sent {SECRET} to the API", "stats": {"views": 0}}
    execution = {
        "execution_id": "run-1",
        "error": f"upstream said: {SECRET}",
        "result": {"content": json.dumps(answer)},
    }
    traces = [{"id": 1, "output": json.dumps({"request": {"body": SECRET}})}]
    history = [_history_row(1, "pipeline_config", {"proposed_config": {"n": SECRET}})]
    write_run_outputs(
        tmp_path, execution=execution, history=history, traces=traces, secrets=[SECRET]
    )
    for path in tmp_path.rglob("*"):
        if path.is_file():
            text = path.read_text()
            assert not any(form in text for form in _forms_of(SECRET)), path.name
    record = _record(tmp_path)
    assert record["result"]["note"] == f"sent {REDACTED} to the API"
    assert record["error"] == f"upstream said: {REDACTED}"


def test_a_metric_view_that_contains_a_secret_is_not_written(tmp_path):
    """Definitions are deployed as they are, so they are never rewritten: the file
    is held back and the run has to fail."""
    history = [
        _history_row(
            1,
            "uc_metrics",
            {
                "yaml": {"leaky": f"filter: tenant = '{SECRET}'", "clean": "a: 1"},
                "sql": {"leaky": "SELECT 1", "clean": f"-- {quote(SECRET, safe='')}"},
                "pbi_ucmv_mapping": {"clean": "m: 1"},
            },
        )
    ]
    files = write_run_outputs(
        tmp_path, execution={}, history=history, traces=[], secrets=[SECRET]
    )
    assert files.skipped == ("metric_views/leaky.yml", "sql/clean.sql")
    assert _record(tmp_path)["skipped"] == list(files.skipped)
    assert not (tmp_path / "metric_views" / "leaky.yml").exists()
    assert not (tmp_path / "sql" / "clean.sql").exists()
    assert (tmp_path / "metric_views" / "clean.yml").read_text() == "a: 1\n"
    assert (tmp_path / "sql" / "leaky.sql").read_text() == "SELECT 1\n"
    assert json.loads((tmp_path / "metric_views.json").read_text()) == {"clean": "a: 1"}


def test_a_credential_named_inside_text_is_replaced(tmp_path):
    """A trace output or an error is text, not an object: the key is still there."""
    result = {
        "content": 'tool said: {\\"client_secret\\": \\"abc-123\\", \\"catalog\\": \\"main\\"}'
    }
    traces = [
        {"id": 1, "output": "config: {client_secret: hunter22, max_tokens: 4000}"},
        {"id": 2, "output": "GET https://example.com/x?access_token=tok-9&page=2"},
        {"id": 3, "output": "{'password': 'p w d', 'user': 'me'}"},
    ]
    write_run_outputs(tmp_path, execution={"result": result}, history=[], traces=traces)
    everything = (tmp_path / "result.json").read_text() + (
        tmp_path / "traces.jsonl"
    ).read_text()
    for leaked in ("abc-123", "hunter22", "tok-9", "p w d"):
        assert leaked not in everything, leaked
    lines = [
        json.loads(line)
        for line in (tmp_path / "traces.jsonl").read_text().splitlines()
    ]
    assert lines[0]["output"] == (
        f"config: {{client_secret: {REDACTED}, max_tokens: 4000}}"
    )
    assert lines[1]["output"].endswith(f"access_token={REDACTED}&page=2")
    assert lines[2]["output"] == f"{{'password': '{REDACTED}', 'user': 'me'}}"
    assert '\\"catalog\\": \\"main\\"' in _record(tmp_path)["result"]["content"]
    assert _record(tmp_path)["redactions"] == [
        "result.content (inside the text)",
        "traces[0].output (inside the text)",
        "traces[1].output (inside the text)",
        "traces[2].output (inside the text)",
    ]


# ------------------------------------------------------------ the output tree


@pytest.mark.skipif(os.name == "nt", reason="POSIX file modes")
def test_what_is_written_is_readable_by_its_owner_only(tmp_path):
    out = tmp_path / "out"
    mask = os.umask(0o022)
    try:
        (tmp_path / "stale").mkdir()
        write_run_outputs(out, execution={}, history=[], traces=[])
        (out / "result.json").chmod(0o644)  # as an earlier version left it
        history = [_history_row(1, "uc_metrics", {"yaml": {"v": "a: 1"}})]
        files = write_run_outputs(out, execution={}, history=history, traces=[])
    finally:
        os.umask(mask)
    assert out.stat().st_mode & 0o777 == 0o700
    assert (out / "metric_views").stat().st_mode & 0o777 == 0o700
    assert {path.stat().st_mode & 0o777 for path in files.files} == {0o600}


def test_an_output_folder_that_is_a_symbolic_link_is_refused(tmp_path):
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    (tmp_path / "out").symlink_to(elsewhere, target_is_directory=True)
    with pytest.raises(OutputError, match="symbolic link"):
        write_run_outputs(tmp_path / "out", execution={}, history=[], traces=[])
    assert list(elsewhere.iterdir()) == []


def test_nothing_is_written_through_a_link_inside_the_output_folder(tmp_path):
    out = tmp_path / "out"
    out.mkdir()
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    (out / "metric_views").symlink_to(elsewhere, target_is_directory=True)
    target = tmp_path / "precious.txt"
    target.write_text("keep me")
    (out / "result.json").symlink_to(target)

    history = [_history_row(1, "uc_metrics", {"yaml": {"v": "a: 1"}})]
    with pytest.raises(OutputError, match="symbolic link"):
        write_run_outputs(out, execution={}, history=history, traces=[])
    assert list(elsewhere.iterdir()) == []
    with pytest.raises(OutputError, match="symbolic link"):
        write_run_outputs(out, execution={}, history=[], traces=[])
    assert target.read_text() == "keep me"


# ---------------------------------------------------------------- tool errors
# (what counts as one is tested in test_sdk_tool_errors.py)


def test_a_completed_run_whose_tool_failed_reports_it(tmp_path):
    execution = {
        "execution_id": "run-1",
        "status": "COMPLETED",
        "result": {
            "content": json.dumps(
                {"error": f"deploy failed for token={SECRET}; client_secret: abc-123"}
            )
        },
    }
    files = write_run_outputs(
        tmp_path, execution=execution, history=[], traces=[], secrets=[SECRET]
    )
    assert files.tool_errors == (
        f"deploy failed for token={REDACTED}; client_secret: {REDACTED}",
    )
    record = _record(tmp_path)
    assert record["status"] == "COMPLETED" and record["tool_errors"] == list(
        files.tool_errors
    )
    # The server's status stays; the command's verdict and its reason are beside it.
    assert record["outcome"] == "FAILED"
    assert record["outcome_reason"] == (
        f"a tool reported an error: {files.tool_errors[0]}"
    )
    assert SECRET not in (tmp_path / "result.json").read_text()


def test_the_reason_names_the_first_tool_that_failed_not_the_last(tmp_path):
    """A flow's result is its LAST crew's answer: in the pipeline run of 2026-12-16
    the config step failed, every later step ran on nothing, and the reason named
    the Genie step's 400 instead of the failure that caused it."""
    first, last = "the relationships could not be read", "Genie API returned HTTP 400"
    traces = [
        {
            "id": index,
            "event_type": "tool_usage",
            "trace_metadata": {"tool_name": tool},
            "output": json.dumps({"error": error}),
        }
        for index, (tool, error) in enumerate([("config", first), ("genie", last)])
    ]
    result = {"content": json.dumps({"error": last})}
    execution = {"status": "COMPLETED", "result": result}
    files = write_run_outputs(tmp_path, execution=execution, history=[], traces=traces)
    assert files.tool_errors == (first, last)
    assert _record(tmp_path)["outcome_reason"] == f"a tool reported an error: {first}"


def test_a_completed_run_without_tool_errors_has_no_outcome_key(tmp_path):
    execution = {"execution_id": "run-1", "status": "COMPLETED", "result": "done"}
    write_run_outputs(tmp_path, execution=execution, history=[], traces=[])
    assert "outcome" not in _record(tmp_path)


# ------------------------------------------------ a multi-line secret, rewritten

PEM = (
    "-----BEGIN PRIVATE KEY-----\n"
    "MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC7\n"
    "VJTUt9Us8cKjMzEfYyjiWA4R4/M2bS1GB4t7NXp98C3SC6dVMvDuictG\n"
    "-----END PRIVATE KEY-----"
)


@pytest.mark.parametrize(
    "rewritten",
    [
        PEM.replace("\n", " "),  # a tool turned the lines into spaces
        PEM.replace("\n", "\r\n"),  # Windows line ends
        PEM.replace("\n", ""),  # the lines joined without anything between
        json.dumps(PEM)[1:-1],  # the newlines as JSON escapes
    ],
    ids=["spaces", "crlf", "joined", "json-escaped"],
)
def test_a_multi_line_secret_is_found_when_its_newlines_were_rewritten(rewritten):
    text = f"the tool echoed [{rewritten}] back"
    assert scrub(text, [PEM]) == f"the tool echoed [{REDACTED}] back"


def test_a_multi_line_secret_is_not_split_by_a_different_line_break_in_the_text():
    assert scrub("MIIEvQ is part of it", [PEM]) == "MIIEvQ is part of it"


def test_a_rewritten_multi_line_secret_is_gone_from_every_run_record(tmp_path):
    rewritten = PEM.replace("\n", " ")
    write_run_outputs(
        tmp_path,
        execution={
            "execution_id": "r",
            "error": f"tool failed with {rewritten}",
            "result": {"message": f"echo: {rewritten}"},
        },
        history=[],
        traces=[{"id": 1, "output": {"text": rewritten}}],
        secrets=[PEM],
    )

    for name in ("result.json", "traces.jsonl"):
        assert "MIIEvQ" not in (tmp_path / name).read_text(), name
        assert "VJTUt9" not in (tmp_path / name).read_text(), name


def test_a_view_a_later_call_left_empty_is_not_written(tmp_path):
    """The loop generates once without the source views' columns and once with them.
    A view whose measures did not survive the second call is empty there; the
    first call's definition used to stay in ``metric_views.json``, and the
    deploy check then reported the measures of a view that was never created.
    """
    history = [
        _history_row(
            1,
            "uc_metrics",
            {
                "yaml": {"sales": "v: 1", "stock": "v: 1"},
                "sql": {"sales": "S1", "stock": "T1"},
                "pbi_ucmv_mapping": {"sales": "m: 1", "stock": "m: 1"},
            },
            created="2026-01-01T10:00:00",
        ),
        _history_row(
            2,
            "uc_metrics",
            {
                "yaml": {"sales": "v: 2", "stock": ""},
                "sql": {"sales": "S2", "stock": "T2"},
                "pbi_ucmv_mapping": {"sales": "m: 2"},
            },
            created="2026-01-01T11:00:00",
        ),
    ]
    write_run_outputs(tmp_path, execution={}, history=history, traces=[])
    assert json.loads((tmp_path / "metric_views.json").read_text()) == {"sales": "v: 2"}
    for folder in ("metric_views", "sql", "mappings"):
        assert [p.name.split(".")[0] for p in (tmp_path / folder).iterdir()] == [
            "sales"
        ]


def test_a_view_emptied_and_built_again_by_a_still_later_call_is_written(tmp_path):
    history = [
        _history_row(1, "uc_metrics", {"yaml": {"stock": "v: 1"}, "sql": {}}),
        _history_row(
            2,
            "uc_metrics",
            {"yaml": {"stock": ""}, "sql": {}},
            created="2026-01-01T11:00:00",
        ),
        _history_row(
            3,
            "uc_metrics",
            {"yaml": {"stock": "v: 3"}, "sql": {}},
            created="2026-01-01T12:00:00",
        ),
    ]
    write_run_outputs(tmp_path, execution={}, history=history, traces=[])
    assert json.loads((tmp_path / "metric_views.json").read_text()) == {"stock": "v: 3"}


def _loop_answer(yaml_by_view: dict) -> dict:
    """The reconciliation loop's answer: the generator's keys, its cycles, its views."""
    return _ucmv_answer(yaml=yaml_by_view, stop_reason="max_cycles", cycles=[{}])


def test_the_views_the_loop_healed_are_what_metric_views_json_holds(tmp_path):
    # Each cycle stored the view with its failing join; the loop healed and deployed it.
    history = [
        _history_row(1, "uc_metrics", {"yaml": {"v": "join: sheet1\n", "w": "w: 1\n"}})
    ]
    execution = {"result": json.dumps(_loop_answer({"v": "healed: true\n"}))}
    write_run_outputs(tmp_path, execution=execution, history=history, traces=[])
    deployable = json.loads((tmp_path / "metric_views.json").read_text())
    assert deployable["v"] == "healed: true\n"
    # A view the loop's answer does not name is not what the run ended with.
    assert "w" not in deployable
    assert not (tmp_path / "metric_views" / "w.yml").exists()
    assert (tmp_path / "metric_views" / "v.yml").read_text() == "healed: true\n"


def test_a_single_pass_answer_does_not_override_the_history(tmp_path):
    history = [_history_row(1, "uc_metrics", {"yaml": {"v": "stored: true"}})]
    execution = {"result": json.dumps(_ucmv_answer(yaml={"v": "answer: true"}))}
    write_run_outputs(tmp_path, execution=execution, history=history, traces=[])
    assert (tmp_path / "metric_views" / "v.yml").read_text() == "stored: true\n"


def test_a_view_the_loop_could_not_deploy_is_not_a_definition_of_the_run(tmp_path):
    # Every cycle stored the view; the warehouse refused it and no heal fixed it, so a deploy
    # step would fail on it the same way.
    history = [
        _history_row(1, "uc_metrics", {"yaml": {"v": "v: 1\n", "flags": "format: x\n"}})
    ]
    answer = _loop_answer({"v": "v: 1\n"})
    answer["deploy_refused"] = {
        "flags": {"error": "error: refused", "yaml": "format: x\n"}
    }
    execution = {"result": json.dumps(answer)}
    write_run_outputs(tmp_path, execution=execution, history=history, traces=[])
    assert json.loads((tmp_path / "metric_views.json").read_text()) == {"v": "v: 1\n"}
    assert not (tmp_path / "metric_views" / "flags.yml").exists()
