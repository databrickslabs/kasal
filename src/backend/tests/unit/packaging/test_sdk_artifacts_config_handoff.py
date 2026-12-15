"""What the config run writes for the generate run, besides the pipeline config.

The Pipeline Config Generator answers with the proposed configuration and with
what it read from the model. A flow hands all of it to the generator; two
commands must do the same, or the generator reads the model again through the
Power BI API and gets a bare column name where the measure's DAX was.

The answer below has the shape `_assemble_output` of the tool returns
(`services/tools/pipeline_config_generator_tool.py`), with example values.
"""

import json
from pathlib import Path
from typing import Any

import pytest

from kasal.sdk.artifacts import (
    ARTIFACT_FILES,
    remove_previous_outputs,
    write_run_outputs,
)
from kasal.sdk.handoff import (
    HANDOFF_FILES,
    HANDOFF_KEYS,
    config_answer,
    handoff_texts,
    live_config_answer,
)

SECRET = "s3cr3t-value-never-shown"

MEASURES = [
    {
        "measure_name": "Net Sales",
        "original_name": "Net Sales",
        "table_name": "Fact_Sales",
        "dax_expression": (
            'CALCULATE(SUM(Fact_Sales[amount]), Fact_Sales[type] = "NET")'
        ),
        "proposed_allocation": "Fact_Sales",
    },
    {
        "measure_name": "Token Count",
        "original_name": "Token Count",
        "table_name": "Fact_Sales",
        "dax_expression": "COUNTROWS(Fact_Sales)",
        "proposed_allocation": "Fact_Sales",
    },
]
MQUERY = [
    {
        "table_name": "Fact_Sales",
        "transpiled_sql": "SELECT * FROM main.example_schema.fact_sales",
        "validation_passed": "Yes",
    }
]
RELATIONSHIPS = [
    {
        "from_table": "Fact_Sales",
        "from_column": "customer_key",
        "to_table": "Dim_Customer",
        "to_column": "customer_key",
    }
]
VISUAL_USAGE = {
    "Net Sales": [{"page": "Overview", "visual_type": "card", "role": "Values"}]
}
IMPLICIT = {"Fact_Sales": ["quantity"]}
REPORT_SCOPE = {
    "rows": [{"object_type": "measure", "name": "Net Sales", "decision": "in"}],
    "csv": "object_type,name,decision\nmeasure,Net Sales,in\n",
}


def config_answer_of_the_tool() -> dict[str, Any]:
    return {
        "proposed_config": {
            "catalog": "main",
            "join_key_map": {"Dim_Customer": {"join_key": "customer_key"}},
            "table_mquery_expressions": {"Fact_Sales": "let Source = ... in Source"},
        },
        "measures_json": MEASURES,
        "mquery_json": MQUERY,
        "relationships_json": RELATIONSHIPS,
        "measure_usage_ranking": [{"measure": "Net Sales", "referenced_by": 3}],
        "reconciliation_mapping_scaffolds": [],
        "visual_usage_index": VISUAL_USAGE,
        "report_scope": REPORT_SCOPE,
        "semantic_snapshot": {"hash": "abc"},
        "implicit_column_measures": IMPLICIT,
        "summary": {
            "measures_extracted": 2,
            "measures_with_real_dax": 2,
            "mquery_tables_for_ucmv": 1,
        },
        "warnings": [],
        "enrichment_log": [{"step": "filter_sets", "status": "skipped"}],
        "trace_context_seen": {"job_id": "run-1"},
    }


EXPECTED = {
    "measures.json": MEASURES,
    "mquery.json": MQUERY,
    "relationships.json": RELATIONSHIPS,
    "visual_usage_index.json": VISUAL_USAGE,
    "implicit_column_measures.json": IMPLICIT,
    "report_scope.json": REPORT_SCOPE,
}


def tool_call(answer: dict[str, Any]) -> dict[str, Any]:
    return {
        "event_type": "tool_usage",
        "output": {
            "content": json.dumps(answer),
            "extra_data": {
                "tool_name": "Pipeline Config Generator",
                "operation": "tool_finished",
            },
        },
    }


def read(folder: Path, name: str) -> Any:
    return json.loads((folder / name).read_text())


def test_every_handoff_key_has_a_file_a_run_can_leave() -> None:
    assert list(HANDOFF_FILES) == list(HANDOFF_KEYS)
    assert set(HANDOFF_FILES.values()) <= ARTIFACT_FILES
    assert len(set(HANDOFF_FILES.values())) == len(HANDOFF_FILES)


def test_a_config_run_writes_what_the_generator_read(tmp_path: Path) -> None:
    """The crew's result is the tool's answer (`result_as_answer`)."""
    execution = {
        "status": "COMPLETED",
        "result": {"content": json.dumps(config_answer_of_the_tool())},
    }

    written = write_run_outputs(tmp_path, execution=execution, history=[], traces=[])

    for name, value in EXPECTED.items():
        assert read(tmp_path, name) == value
        assert tmp_path / name in written.files
    assert read(tmp_path, "pipeline_config.json")["catalog"] == "main"
    assert written.skipped == () and written.tool_errors == ()
    assert read(tmp_path, "result.json")["unavailable"] == []


def test_the_answer_is_found_in_the_trace_when_the_agent_paraphrased_it(
    tmp_path: Path,
) -> None:
    """Without `result_as_answer` the crew's result is prose; and a flow's
    result is its last crew's. The tool call in the trace holds the answer."""
    execution = {"status": "COMPLETED", "result": "The config was generated."}

    write_run_outputs(
        tmp_path,
        execution=execution,
        history=[],
        traces=[tool_call(config_answer_of_the_tool())],
    )

    for name, value in EXPECTED.items():
        assert read(tmp_path, name) == value


def test_the_stored_config_still_wins_and_the_handoff_comes_from_the_answer(
    tmp_path: Path,
) -> None:
    history = [
        {
            "id": 1,
            "target_format": "pipeline_config",
            # The history row holds the measures as extracted, not in the
            # generator's shape: it is never the source of measures.json.
            "output_data": {
                "proposed_config": {"from": "the stored row"},
                "measures_json": [{"name": "raw shape"}],
            },
        }
    ]
    execution = {"result": {"content": json.dumps(config_answer_of_the_tool())}}

    write_run_outputs(tmp_path, execution=execution, history=history, traces=[])

    assert read(tmp_path, "pipeline_config.json") == {"from": "the stored row"}
    assert read(tmp_path, "measures.json") == MEASURES


def test_a_stored_config_without_the_answer_names_what_is_missing(
    tmp_path: Path,
) -> None:
    history = [
        {
            "id": 1,
            "target_format": "pipeline_config",
            "output_data": {"proposed_config": {"catalog": "main"}},
        }
    ]

    written = write_run_outputs(
        tmp_path, execution={"result": "done"}, history=history, traces=[]
    )

    assert not any((tmp_path / name).exists() for name in HANDOFF_FILES.values())
    assert read(tmp_path, "result.json")["unavailable"] == sorted(
        HANDOFF_FILES.values()
    )
    assert written.skipped == ()


def test_an_empty_value_is_written_so_that_the_next_run_can_read_it(
    tmp_path: Path,
) -> None:
    """No report id: nothing is drawn anywhere. The file must still exist, or
    `${output:config/visual_usage_index.json}` stops the generate run."""
    answer = config_answer_of_the_tool()
    answer["visual_usage_index"] = {}
    answer["implicit_column_measures"] = {}

    write_run_outputs(
        tmp_path,
        execution={"result": {"content": json.dumps(answer)}},
        history=[],
        traces=[],
    )

    assert read(tmp_path, "visual_usage_index.json") == {}
    assert read(tmp_path, "implicit_column_measures.json") == {}


def test_an_empty_list_is_the_exact_text_the_generator_compares_with(
    tmp_path: Path,
) -> None:
    """The generator reads the model from Power BI itself when
    `measures_json == "[]"`: the file is that text and nothing else, so an
    empty hand-over behaves like none."""
    answer = config_answer_of_the_tool()
    answer["measures_json"] = []
    answer["mquery_json"] = []

    write_run_outputs(
        tmp_path,
        execution={"result": {"content": json.dumps(answer)}},
        history=[],
        traces=[],
    )

    assert (tmp_path / "measures.json").read_text() == "[]"
    assert (tmp_path / "mquery.json").read_text() == "[]"
    assert not (tmp_path / "relationships.json").read_text().endswith("\n")


def test_a_key_the_answer_lacks_gets_no_file() -> None:
    answer = config_answer_of_the_tool()
    del answer["report_scope"]
    answer["relationships_json"] = None

    texts = handoff_texts(answer)

    assert "report_scope.json" not in texts and "relationships.json" not in texts
    assert set(texts) == set(HANDOFF_FILES.values()) - {
        "report_scope.json",
        "relationships.json",
    }


def test_handoff_files_are_not_judged_by_key_names(tmp_path: Path) -> None:
    """A measure called `Token Count` is not a credential: the file is data
    the generator consumes and is written exactly as the tool gave it."""
    written = write_run_outputs(
        tmp_path,
        execution={"result": {"content": json.dumps(config_answer_of_the_tool())}},
        history=[],
        traces=[],
        secrets=[SECRET],
    )

    assert read(tmp_path, "measures.json") == MEASURES
    assert written.skipped == ()


def test_a_handoff_file_that_holds_a_secret_value_is_not_written(
    tmp_path: Path,
) -> None:
    answer = config_answer_of_the_tool()
    answer["mquery_json"][0]["transpiled_sql"] = f"SELECT 1 -- pwd {SECRET}"

    written = write_run_outputs(
        tmp_path,
        execution={"result": {"content": json.dumps(answer)}},
        history=[],
        traces=[],
        secrets=[SECRET],
    )

    assert written.skipped == ("mquery.json",)
    assert not (tmp_path / "mquery.json").exists()
    assert (tmp_path / "measures.json").is_file()
    assert read(tmp_path, "result.json")["skipped"] == ["mquery.json"]
    assert SECRET not in (tmp_path / "result.json").read_text()


def test_the_handoff_files_of_an_earlier_run_are_removed(tmp_path: Path) -> None:
    write_run_outputs(
        tmp_path,
        execution={"result": {"content": json.dumps(config_answer_of_the_tool())}},
        history=[],
        traces=[],
    )
    (tmp_path / "measures.reviewed.json").write_text("[]")

    remove_previous_outputs(tmp_path)

    assert [path.name for path in tmp_path.iterdir()] == ["measures.reviewed.json"]


@pytest.mark.parametrize(
    "wrapped",
    [
        lambda answer: answer,
        lambda answer: json.dumps(answer),
        lambda answer: {"content": json.dumps(answer)},
        lambda answer: {"crews": [{"output": json.dumps(answer)}]},
    ],
)
def test_the_answer_is_found_however_it_is_wrapped(wrapped: Any) -> None:
    answer = config_answer_of_the_tool()

    found = config_answer(wrapped(answer))

    assert found is not None and found["measures_json"] == MEASURES


def test_an_answer_without_a_config_is_not_the_config_generators() -> None:
    generator_answer = {"yaml": {}, "sql": {}, "report_scope": {"csv": "a,b\n"}}

    assert config_answer(generator_answer) is None
    assert config_answer({"proposed_config": {}}) is None
    assert live_config_answer("prose", [generator_answer]) == {}


def test_the_newest_tool_answer_of_the_trace_counts() -> None:
    older = {"proposed_config": {"n": 1}, "measures_json": ["old"]}
    newer = {"proposed_config": {"n": 2}, "measures_json": ["new"]}

    assert live_config_answer("prose", [older, newer])["measures_json"] == ["new"]
    assert live_config_answer(newer, [older])["measures_json"] == ["new"]
