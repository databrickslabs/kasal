"""``write_run_outputs``: only the views the run ended with, under file names a file
system accepts (made-up view names)."""

import json
from pathlib import Path

from kasal.sdk.artifacts import write_run_outputs
from tests.unit.packaging.test_sdk_artifacts import (
    _history_row,
    _loop_answer,
    _names,
    _ucmv_answer,
)


def test_a_view_only_an_earlier_pass_of_the_loop_produced_is_not_written(tmp_path):
    # Pass 1 produced mf_a, pass 2 mf_b in its place; the loop's answer ends with v1 and
    # lists mf_b as refused. mf_a is in no list, and a deploy step failed on it.
    history = [
        _history_row(
            1,
            "uc_metrics",
            {"yaml": {"v1": "v: 1\n", "mf_a": "a: 1\n"}, "sql": {"mf_a": "CREATE a"}},
        ),
        _history_row(
            2,
            "uc_metrics",
            {"yaml": {"v1": "v: 2\n", "mf_b": "b: 1\n"}, "sql": {"mf_b": "CREATE b"}},
            created="2026-01-01T11:00:00",
        ),
    ]
    answer = _loop_answer({"v1": "v: 2\n"})
    answer["sql"] = {"v1": "CREATE v1"}
    answer["deploy_refused"] = {"mf_b": {"error": "refused", "yaml": "b: 1\n"}}
    write_run_outputs(
        tmp_path,
        execution={"result": json.dumps(answer)},
        history=history,
        traces=[],
    )
    assert json.loads((tmp_path / "metric_views.json").read_text()) == {"v1": "v: 2\n"}
    assert sorted(p.name for p in (tmp_path / "metric_views").iterdir()) == ["v1.yml"]
    assert sorted(p.name for p in (tmp_path / "sql").iterdir()) == ["v1.sql"]


def test_a_view_name_longer_than_a_file_name_gets_a_bounded_file_name(tmp_path):
    long_a = "multi_fact_" + "_".join(f"fact_quarterly_kpi_{i:02d}" for i in range(20))
    long_b = long_a + "_other"  # the same beginning: the files must stay apart
    assert len(long_a) > 255
    answer = _ucmv_answer(
        yaml={long_a: "a: 1\n", long_b: "b: 1\n"},
        sql={long_a: "CREATE a", long_b: "CREATE b"},
        pbi_ucmv_mapping={long_a: {"m": 1}},
    )
    written = write_run_outputs(
        tmp_path, execution={"result": json.dumps(answer)}, history=[], traces=[]
    )
    names = _names(written, tmp_path)
    views = sorted(n for n in names if n.startswith("metric_views/"))
    assert len(views) == 2
    assert all(len(Path(n).name) < 200 for n in names)
    stem = Path(views[0]).stem
    assert f"sql/{stem}.sql" in names
    # The view names inside the files are unchanged.
    deployable = json.loads((tmp_path / "metric_views.json").read_text())
    assert set(deployable) == {long_a, long_b}
    # Stable: the same name gives the same file in another run.
    again = write_run_outputs(
        tmp_path / "again",
        execution={"result": json.dumps(answer)},
        history=[],
        traces=[],
    )
    assert _names(again, tmp_path / "again") == names
