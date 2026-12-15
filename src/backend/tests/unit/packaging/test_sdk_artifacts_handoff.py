"""What one run hands to the next, and what is cleared before a run writes again.

Kept apart from test_sdk_artifacts.py (the records a run leaves to read):
these are the files the next step consumes, the credentials to look for in
them, tool failures found in a flow's trace, and the removal of an earlier
run's files.
"""

import json
import os
from pathlib import Path

import pytest
from kasal.sdk.artifacts import (ARTIFACT_FILES, ARTIFACT_FOLDERS, REDACTED,
                                 OutputError, WrittenOutputs,
                                 environment_secrets, remove_previous_outputs,
                                 scrub, write_run_outputs)
from kasal.sdk.handoff import HANDOFF_FILES

SECRET = 's3cr3t "quoted" \\ v\u00e4lue/+&'
YAML_SALES = "version: 1.1\nsource: main.sales.fact_sales\n"


def _ucmv_answer() -> dict:
    return {
        "yaml": {"ucm_fact_sales": YAML_SALES},
        "sql": {"ucm_fact_sales": "CREATE OR REPLACE VIEW ..."},
        "migration_report": "# Migration report",
        "review_csv": "measure,status\nRevenue,match\n",
        "report_scope": {"csv": "object_type,name,decision\n"},
    }


def _history_row(row_id: int, target: str, output: dict) -> dict:
    return {
        "id": row_id,
        "target_format": target,
        "created_at": "2026-01-01T10:00:00",
        "output_data": output,
    }


def _names(written: WrittenOutputs, root: Path) -> set[str]:
    return {str(path.relative_to(root.resolve())) for path in written.files}


def _record(root: Path) -> dict:
    return json.loads((root / "result.json").read_text())


# ------------------------------------------------- files the next run consumes
# pipeline_config.json and metric_views.json are read by the next step, so
# they are never judged by key names and never rewritten.

CONFIG_WITH_CREDENTIAL_LIKE_NAMES = {
    "catalog": "main",
    "measures": {"PAT": "0", "SAS": "SUM(x)", "Token Count": "COUNT(t)"},
    "password_policy": "strict",
    "api_key_column": "k",
}


def test_a_pipeline_config_is_written_exactly_as_the_tool_stored_it(tmp_path):
    history = [
        _history_row(
            1, "pipeline_config", {"proposed_config": CONFIG_WITH_CREDENTIAL_LIKE_NAMES}
        )
    ]
    files = write_run_outputs(tmp_path, execution={}, history=history, traces=[])

    written = json.loads((tmp_path / "pipeline_config.json").read_text())
    assert written == CONFIG_WITH_CREDENTIAL_LIKE_NAMES
    assert files.skipped == () and _record(tmp_path)["redactions"] == []


def test_a_pipeline_config_that_holds_a_secret_value_is_not_written(tmp_path):
    history = [
        _history_row(1, "pipeline_config", {"proposed_config": {"note": f"x {SECRET}"}})
    ]
    files = write_run_outputs(
        tmp_path, execution={}, history=history, traces=[], secrets=[SECRET]
    )
    assert files.skipped == ("pipeline_config.json",)
    assert not (tmp_path / "pipeline_config.json").exists()
    assert _record(tmp_path)["skipped"] == ["pipeline_config.json"]


CONFIG_ANSWER = {
    "proposed_config": {"catalog": "main", "tables": ["fact_sales"]},
    "measures_json": [],
    "mquery_json": [],
}


def test_without_a_history_row_the_config_comes_from_the_tools_answer(tmp_path):
    """Storing the config is allowed to fail; the run must still hand it on."""
    execution = {"result": {"content": json.dumps(CONFIG_ANSWER)}}
    write_run_outputs(tmp_path, execution=execution, history=[], traces=[])
    assert json.loads((tmp_path / "pipeline_config.json").read_text()) == {
        "catalog": "main",
        "tables": ["fact_sales"],
    }


def test_in_a_flow_the_config_comes_from_the_trace_of_the_tool_call(tmp_path):
    traces = [
        {
            "event_type": "tool_usage",
            "output": {
                "content": json.dumps(CONFIG_ANSWER),
                "extra_data": {
                    "tool_name": "Pipeline Config Generator",
                    "operation": "tool_finished",
                },
            },
        }
    ]
    execution = {"result": {"status": "completed", "message": "flow done"}}
    write_run_outputs(tmp_path, execution=execution, history=[], traces=traces)
    assert json.loads((tmp_path / "pipeline_config.json").read_text())["tables"] == [
        "fact_sales"
    ]


def test_the_stored_config_wins_over_the_one_in_the_answer(tmp_path):
    history = [_history_row(1, "pipeline_config", {"proposed_config": {"from": "db"}})]
    execution = {"result": {"content": json.dumps(CONFIG_ANSWER)}}
    write_run_outputs(tmp_path, execution=execution, history=history, traces=[])
    assert json.loads((tmp_path / "pipeline_config.json").read_text()) == {"from": "db"}


def test_a_run_without_any_config_writes_none(tmp_path):
    execution = {"result": {"content": json.dumps({"proposed_config": {}})}}
    write_run_outputs(tmp_path, execution=execution, history=[], traces=[])
    assert not (tmp_path / "pipeline_config.json").exists()


def test_the_worklist_of_unplaced_measures_is_a_file_and_not_a_view_to_deploy(
    tmp_path,
):
    history = [
        _history_row(
            1,
            "uc_metrics",
            {
                "yaml": {
                    "ucm_fact_sales": YAML_SALES,
                    "none_allocated_measures": "source: TODO\n",
                }
            },
        )
    ]
    files = write_run_outputs(tmp_path, execution={}, history=history, traces=[])
    assert "metric_views/none_allocated_measures.yml" in _names(files, tmp_path)
    assert json.loads((tmp_path / "metric_views.json").read_text()) == {
        "ucm_fact_sales": YAML_SALES
    }


def test_metric_views_json_is_not_judged_by_key_names(tmp_path):
    history = [_history_row(1, "uc_metrics", {"yaml": {"token_usage": "a: 1\n"}})]
    write_run_outputs(tmp_path, execution={}, history=history, traces=[])
    assert json.loads((tmp_path / "metric_views.json").read_text()) == {
        "token_usage": "a: 1\n"
    }


# ------------------------------------------------------------ needles to find


def test_a_secret_is_found_without_the_white_space_it_was_read_with(tmp_path):
    execution = {"result": "the server said: bad token abcd-1234-efgh"}
    write_run_outputs(
        tmp_path,
        execution=execution,
        history=[],
        traces=[],
        secrets=["abcd-1234-efgh\n", "  \t ", " ab \n"],
    )
    text = (tmp_path / "result.json").read_text()
    assert "abcd-1234-efgh" not in text and REDACTED in text
    assert scrub("x ab y", [" ab \n"]) == "x ab y", "too short once stripped"


def test_the_credentials_of_the_environment_are_collected():
    env = {
        "DATABRICKS_TOKEN": " dapi-not-a-real-token\n",
        "DATABRICKS_CLIENT_SECRET": "client-secret-value",
        "DATABRICKS_API_KEY": "abc",  # too short to search for
        "DATABRICKS_HOST": "https://example.com",
        "PATH": "/usr/bin",
    }
    assert environment_secrets(env) == {"dapi-not-a-real-token", "client-secret-value"}
    assert environment_secrets({}) == set()


def test_without_an_argument_this_processes_environment_is_read(monkeypatch):
    monkeypatch.setenv("DATABRICKS_TOKEN", "dapi-not-a-real-token")
    monkeypatch.delenv("DATABRICKS_CLIENT_SECRET", raising=False)
    monkeypatch.delenv("DATABRICKS_API_KEY", raising=False)
    assert environment_secrets() == {"dapi-not-a-real-token"}


# ----------------------------------------------------- tool errors in a flow


def _tool_call(tool: str, answer: dict) -> dict:
    return {
        "event_type": "tool_usage",
        "output": {
            "content": json.dumps(answer),
            "extra_data": {"tool_name": tool, "operation": "tool_finished"},
        },
    }


def test_a_tool_failure_inside_a_flow_is_found_in_the_trace(tmp_path):
    """A flow's result is its last crew's answer; an earlier tool's is not in it."""
    execution = {
        "status": "COMPLETED",
        "result": {"status": "completed", "message": "flow done"},
    }
    traces = [
        _tool_call("Pipeline Config Generator", CONFIG_ANSWER),
        _tool_call("Metric View Deployer", {"error": "warehouse_id is required"}),
    ]
    files = write_run_outputs(tmp_path, execution=execution, history=[], traces=traces)
    assert files.tool_errors == ("warehouse_id is required",)


def test_a_failure_in_both_result_and_trace_is_reported_once(tmp_path):
    answer = {"error": "warehouse_id is required"}
    files = write_run_outputs(
        tmp_path,
        execution={"result": {"content": json.dumps(answer)}},
        history=[],
        traces=[_tool_call("Metric View Deployer", answer)],
    )
    assert files.tool_errors == ("warehouse_id is required",)


def test_a_tool_answer_cut_short_in_the_trace_is_named_as_unchecked(tmp_path):
    cut = _tool_call("Metric View Deployer", {"deployment_results": {"v": {}}})
    cut["output"]["content"] = cut["output"]["content"][:20]
    files = write_run_outputs(tmp_path, execution={}, history=[], traces=[cut])
    assert files.tool_errors == ()
    assert _record(tmp_path)["unavailable"] == [
        "the answer of Metric View Deployer (the trace holds only its beginning, "
        "so it could not be checked for a failure)"
    ]


# ------------------------------------------------- what an earlier run left


def _earlier_run(out: Path) -> None:
    history = [
        _history_row(
            1,
            "uc_metrics",
            {
                "yaml": {"v": "a: 1"},
                "sql": {"v": "CREATE VIEW v"},
                "pbi_ucmv_mapping": {"v": "measures: []"},
            },
        ),
        _history_row(2, "pipeline_config", {"proposed_config": {"catalog": "main"}}),
    ]
    execution = {"result": {"content": json.dumps(_ucmv_answer())}}
    # A flow: the config generator's answer is in the trace, with what it read.
    config_answer = {
        "proposed_config": {"catalog": "main"},
        **{key: [] for key in HANDOFF_FILES},
    }
    traces = [
        _tool_call("Pipeline Config Generator", config_answer),
        # And the deploy's and the dashboard steps' answers, for their files.
        _tool_call(
            "Metric View Deployer",
            {
                "deployment_results": {
                    "v": {"status": "deployed", "view_name": "c.s.v"}
                },
                "summary": {"deployed": 1},
                "yaml": {"v": "a: 1"},
            },
        ),
        _tool_call("Power BI Report References Tool", {"reports": [], "summary": {}}),
        _tool_call("PBI Visual-UCMV Mapper", {"visual_mappings": []}),
        _tool_call(
            "Databricks Dashboard Creator",
            {"dashboard_id": "d1", "dashboard_url": "u", "coverage_report": "x"},
        ),
    ]
    write_run_outputs(out, execution=execution, history=history, traces=traces)


def test_what_an_earlier_run_wrote_is_removed_and_nothing_else(tmp_path):
    out = tmp_path / "out" / "generate"
    _earlier_run(out)
    assert {p.name for p in out.iterdir()} == set(ARTIFACT_FILES) | set(
        ARTIFACT_FOLDERS
    )
    (out / "notes.md").write_text("mine")
    (out / "pipeline_config.reviewed.json").write_text("{}")
    (out / "metric_views" / "README.txt").write_text("mine")
    (out / "docs").mkdir()
    (out / "docs" / "keep.yml").write_text("mine")
    (out / "sql" / "nested").mkdir()

    remove_previous_outputs(out)

    left = sorted(str(p.relative_to(out)) for p in out.rglob("*"))
    assert left == [
        "docs",
        "docs/keep.yml",
        "metric_views",
        "metric_views/README.txt",
        "notes.md",
        "pipeline_config.reviewed.json",
        "sql",
        "sql/nested",
    ]


def test_removing_from_a_folder_that_does_not_exist_is_fine(tmp_path):
    remove_previous_outputs(tmp_path / "never" / "written")
    assert not (tmp_path / "never").exists()


def test_a_folder_with_the_users_files_only_is_left_as_it_is(tmp_path):
    out = tmp_path / "docs"
    out.mkdir()
    (out / "guide.md").write_text("mine")
    (out / "crews").mkdir()
    (out / "crews" / "a.json").write_text("{}")
    remove_previous_outputs(out)
    assert sorted(p.name for p in out.rglob("*")) == ["a.json", "crews", "guide.md"]


def test_a_linked_output_folder_is_not_cleared(tmp_path):
    elsewhere = tmp_path / "elsewhere"
    _earlier_run(elsewhere)
    (tmp_path / "out").symlink_to(elsewhere, target_is_directory=True)
    with pytest.raises(OutputError, match="symbolic link"):
        remove_previous_outputs(tmp_path / "out")
    assert (elsewhere / "result.json").exists()


def test_a_link_inside_the_folder_is_neither_followed_nor_removed(tmp_path):
    out = tmp_path / "out"
    _earlier_run(out)
    precious = tmp_path / "precious"
    precious.mkdir()
    (precious / "v.yml").write_text("keep me")
    (out / "sql" / "v.sql").unlink()
    (out / "sql").rmdir()
    (out / "sql").symlink_to(precious, target_is_directory=True)
    with pytest.raises(OutputError, match="symbolic link"):
        remove_previous_outputs(out)
    assert (precious / "v.yml").read_text() == "keep me"
    assert (out / "sql").is_symlink()

    target = tmp_path / "target.json"
    target.write_text("keep me")
    other = tmp_path / "other"
    _earlier_run(other)
    (other / "report.md").unlink()
    (other / "report.md").symlink_to(target)
    with pytest.raises(OutputError, match="symbolic link"):
        remove_previous_outputs(other)
    assert target.read_text() == "keep me"


def test_a_link_between_the_root_and_the_run_folder_is_refused(tmp_path):
    root = tmp_path / "out"
    root.mkdir()
    elsewhere = tmp_path / "elsewhere"
    _earlier_run(elsewhere / "generate")
    (root / "team").symlink_to(elsewhere, target_is_directory=True)
    run = root / "team" / "generate"

    with pytest.raises(OutputError, match="symbolic link is on the way"):
        remove_previous_outputs(run, root=root)
    with pytest.raises(OutputError, match="symbolic link is on the way"):
        write_run_outputs(run, execution={}, history=[], traces=[], root=root)
    assert (elsewhere / "generate" / "result.json").exists()
    # Without a root only the folder itself is judged, as before.
    remove_previous_outputs(run)
    assert not (elsewhere / "generate" / "result.json").exists()


def test_a_root_that_is_itself_a_link_is_the_callers_choice(tmp_path):
    real = tmp_path / "real"
    real.mkdir()
    (tmp_path / "out").symlink_to(real, target_is_directory=True)
    files = write_run_outputs(
        tmp_path / "out" / "config",
        execution={},
        history=[],
        traces=[],
        root=tmp_path / "out",
    )
    assert files.files and (real / "config" / "result.json").exists()


def test_a_run_folder_outside_its_root_is_refused(tmp_path):
    with pytest.raises(OutputError, match="is not inside"):
        remove_previous_outputs(tmp_path / "a", root=tmp_path / "b")
    with pytest.raises(OutputError, match="is not inside"):
        remove_previous_outputs(tmp_path / "b" / ".." / "a", root=tmp_path / "b")


@pytest.mark.skipif(os.name == "nt", reason="POSIX file modes")
@pytest.mark.skipif(
    hasattr(os, "geteuid") and os.geteuid() == 0, reason="root can always remove"
)
def test_a_file_that_cannot_be_removed_is_an_output_error(tmp_path):
    out = tmp_path / "out"
    _earlier_run(out)
    (out / "metric_views").chmod(0o500)
    try:
        with pytest.raises(OutputError, match="could not be removed"):
            remove_previous_outputs(out)
    finally:
        (out / "metric_views").chmod(0o700)
