"""The comparison of deployed views with a published Power BI model.

Nothing here reaches a warehouse or Power BI: the statements and the DAX
queries are answered by fakes.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from kasal.sdk.benchmark import build_record
from kasal.sdk.benchmark.cli import main
from kasal.sdk.benchmark.powerbi_api import ApiError
from kasal.sdk.benchmark.powerbi_compare import (
    dax_query,
    load_powerbi_spec,
    parse_powerbi_spec,
    powerbi_answer,
    rows_of_dax,
)
from kasal.sdk.benchmark.record import COMPARED_WITH_POWER_BI, LIVE, MATCHED
from kasal.sdk.benchmark.reference import ReferenceSpecError, SqlError, view_query

MODEL_DIR = (
    Path(__file__).resolve().parents[2] / "benchmark" / "models" / "example_sales"
)
VIEW = "main.sales.fact_sales"
WORKSPACE = "11111111-1111-1111-1111-111111111111"
DATASET = "22222222-2222-2222-2222-222222222222"
DIMENSIONS = {"date_month": "Dim_Calendar[year_month]"}

VIEW_YAML = """
version: '1.1'
source: main.sales.src_fact
measures:
  - name: order_count
    expr: COUNT(*)
"""


def generator_answer() -> dict[str, Any]:
    return {
        "yaml": {"Fact_Sales": VIEW_YAML},
        "sql": {"Fact_Sales": "CREATE VIEW ..."},
        "measures_with_dax": [
            {"measure_name": "order_count", "original_name": "Order Count"},
            {"measure_name": "target_pct", "original_name": "Target %"},
        ],
        "resolved_measures_by_table": {
            "Fact_Sales": [
                {"measure_name": "order_count", "original_name": "Order Count"}
            ]
        },
        "untranslatable_items": [
            {"original_name": "Target %", "skip_reason": "cross-fact"}
        ],
    }


def deploy_answer() -> dict[str, Any]:
    return {
        "deployment_results": {"Fact_Sales": {"status": "deployed", "view_name": VIEW}}
    }


def spec(*measures: str) -> Any:
    return parse_powerbi_spec(
        {
            "model": "demo",
            "dimensions": DIMENSIONS,
            "measures": {
                name: {
                    "checks": [
                        {"name": "total", "group_by": []},
                        {"name": "by month", "group_by": ["date_month"]},
                    ]
                }
                for name in measures
            },
        }
    )


class FakeSql:
    def __init__(self, answers: dict[str, list[dict[str, str | None]]]) -> None:
        self.answers = answers

    def rows(self, statement: str) -> list[dict[str, str | None]]:
        if statement not in self.answers:
            raise AssertionError(f"unexpected statement: {statement}")
        return self.answers[statement]


class FakeDax:
    def __init__(self, answers: dict[str, list[dict[str, Any]] | Exception]) -> None:
        self.answers = answers
        self.calls: list[tuple[str, str, str]] = []

    def execute(
        self, workspace_id: str, dataset_id: str, dax: str
    ) -> list[dict[str, Any]]:
        self.calls.append((workspace_id, dataset_id, dax))
        if dax not in self.answers:
            raise AssertionError(f"unexpected DAX: {dax}")
        answer = self.answers[dax]
        if isinstance(answer, Exception):
            raise answer
        return answer


TOTAL_DAX = 'EVALUATE ROW("value", [Order Count])'
MONTH_DAX = (
    "EVALUATE SUMMARIZECOLUMNS('Dim_Calendar'[year_month], \"value\", [Order Count])"
)


def view_rows(february: str | None = "7") -> dict[str, list[dict[str, str | None]]]:
    months: list[dict[str, str | None]] = [
        {"date_month": "1992-01-01 00:00:00", "value": "5"}
    ]
    if february is not None:
        months.append({"date_month": "1992-02-01 00:00:00", "value": february})
    return {
        view_query(VIEW, "order_count", []): [{"value": "12"}],
        view_query(VIEW, "order_count", ["date_month"]): months,
    }


def power_bi_rows() -> dict[str, list[dict[str, Any]] | Exception]:
    return {
        TOTAL_DAX: [{"[value]": 12}],
        MONTH_DAX: [
            {"Dim_Calendar[year_month]": "1992-01-01T00:00:00", "[value]": 5},
            {"Dim_Calendar[year_month]": "1992-02-01T00:00:00", "[value]": 7},
        ],
    }


def answer(
    sql: dict[str, list[dict[str, str | None]]],
    dax: dict[str, list[dict[str, Any]] | Exception],
    *measures: str,
) -> dict[str, Any]:
    return powerbi_answer(
        generator=generator_answer(),
        deploy=deploy_answer(),
        spec=spec(*(measures or ("Order Count",))),
        executor=FakeSql(sql),
        api=FakeDax(dax),
        workspace_id=WORKSPACE,
        dataset_id=DATASET,
    )


# --- the DAX and its rows ------------------------------------------------------------


def test_the_power_bi_side_is_the_models_own_measure() -> None:
    assert dax_query("Order Count", [], DIMENSIONS) == TOTAL_DAX
    assert dax_query("Order Count", ["date_month"], DIMENSIONS) == MONTH_DAX
    assert "[Odd]]Name]" in dax_query("Odd]Name", [], DIMENSIONS)


def test_a_power_bi_date_reads_as_the_views_timestamp_text() -> None:
    rows = rows_of_dax(
        [
            {"Dim_Calendar[year_month]": "1992-01-01T00:00:00", "[value]": 5.5},
            {"Dim_Calendar[year_month]": None, "[value]": None},
        ],
        ["date_month"],
        DIMENSIONS,
    )
    assert rows == [
        {"date_month": "1992-01-01 00:00:00", "value": "5.5"},
        {"date_month": None, "value": None},
    ]


def test_a_whole_number_group_reads_without_a_decimal_point() -> None:
    rows = rows_of_dax(
        [{"Dim_Calendar[year]": 1992.0, "[value]": 1}],
        ["year"],
        {"year": "Dim_Calendar[year]"},
    )
    assert rows[0]["year"] == "1992"


def test_a_row_without_the_asked_column_is_an_error() -> None:
    with pytest.raises(SqlError, match="no \\[value\\]"):
        rows_of_dax([{"x": 1}], [], DIMENSIONS)
    with pytest.raises(SqlError, match="Dim_Calendar\\[year_month\\]"):
        rows_of_dax([{"[value]": 1}], ["date_month"], DIMENSIONS)


# --- the spec ------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("data", "message"),
    [
        ([], "not a mapping"),
        ({"measures": {"M": {"checks": [{}]}}}, "`model`"),
        ({"model": "m", "measures": {}}, "names no measure"),
        ({"model": "m", "measures": {"M": {"checks": []}}}, "non-empty list"),
        (
            {"model": "m", "dimensions": {"d": "no column"}, "measures": {"M": {}}},
            "Table\\[Column\\]",
        ),
        (
            {"model": "m", "measures": {"M": {"checks": [{"group_by": ["d"]}]}}},
            "no Power BI column is given for d",
        ),
        (
            {
                "model": "m",
                "dimensions": {"d": "T[c]"},
                "measures": {"M": {"checks": [{"group_by": ["d", "d"]}]}},
            },
            "twice",
        ),
    ],
)
def test_a_spec_that_is_not_one_is_refused(data: Any, message: str) -> None:
    with pytest.raises(ReferenceSpecError, match=message):
        parse_powerbi_spec(data)


def test_the_example_sales_spec_names_measures_and_columns_of_the_model() -> None:
    loaded = load_powerbi_spec(MODEL_DIR / "powerbi_reference.yml")
    measures = {
        m["original_name"]
        for m in json.loads((MODEL_DIR / "measures.json").read_text(encoding="utf-8"))
    }
    assert set(loaded.measures) <= measures
    # The one measure left out is the cross-fact one, which no view holds.
    assert measures - set(loaded.measures) == {"Revenue vs Target %"}
    mquery = (MODEL_DIR / "mquery.json").read_text(encoding="utf-8")
    for column in loaded.dimensions.values():
        table, name = column.rstrip("]").split("[")
        assert f'"table_name": "{table}"' in mquery
        assert name in mquery


def test_a_missing_spec_file_is_refused(tmp_path: Path) -> None:
    with pytest.raises(ReferenceSpecError, match="cannot be read"):
        load_powerbi_spec(tmp_path / "absent.yml")


# --- the answer ----------------------------------------------------------------------


def test_matching_cells_are_counted_and_the_answer_names_no_id() -> None:
    result = answer(view_rows(), power_bi_rows())
    entry = result["views"]["Fact_Sales"]["measures"]["order_count"]
    assert (entry["cells_total"], entry["cells_aligned"]) == (3, 3)
    assert result["comparison"] == COMPARED_WITH_POWER_BI
    assert result["overall"]["pct_aligned"] == 100.0
    text = json.dumps(result)
    assert WORKSPACE not in text and DATASET not in text


def test_a_wrong_view_value_is_a_difference() -> None:
    result = answer(view_rows(february="8"), power_bi_rows())
    entry = result["views"]["Fact_Sales"]["measures"]["order_count"]
    assert (entry["cells_total"], entry["cells_aligned"]) == (3, 2)
    assert "differ from Power BI" in entry["classification"]
    assert entry["differences"] == [
        {
            "check": "by month",
            "group": ["1992-02-01 00:00:00"],
            "reference": 7.0,
            "view": 8.0,
        }
    ]


def test_a_month_power_bi_has_and_the_view_lacks_is_a_difference() -> None:
    result = answer(view_rows(february=None), power_bi_rows())
    entry = result["views"]["Fact_Sales"]["measures"]["order_count"]
    assert (entry["cells_total"], entry["cells_aligned"]) == (3, 2)
    assert entry["differences"][0]["view"] is None


def test_a_refused_dax_query_leaves_the_measure_uncompared() -> None:
    dax = power_bi_rows()
    dax[MONTH_DAX] = ApiError("the DAX query was refused")
    result = answer(view_rows(), dax)
    entry = result["views"]["Fact_Sales"]["measures"]["order_count"]
    assert entry == {"error": "the DAX query was refused"}
    assert result["overall"]["cells_total"] == 0


def test_a_measure_in_no_view_is_not_checked() -> None:
    result = answer(view_rows(), power_bi_rows(), "Order Count", "Target %", "Gone")
    assert result["not_checked"] == [
        {"measure": "Target %", "reason": "it is in no table of the metric views"}
    ]
    assert result["not_in_model"] == ["Gone"]


def test_the_record_of_such_an_answer_is_a_live_run() -> None:
    record = build_record(
        model="demo",
        generator=generator_answer(),
        deploy=deploy_answer(),
        reconciliation=answer(view_rows(), power_bi_rows()),
        comparison=COMPARED_WITH_POWER_BI,
        date="2026-12-09",
        kasal_commit="abc123",
    )
    assert record.run_kind == LIVE
    verdicts = {m.name: m.verdict for m in record.measures}
    assert verdicts["Order Count"] == MATCHED


# --- the command ---------------------------------------------------------------------


def _write(folder: Path, body: dict[str, Any]) -> None:
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "result.json").write_text(
        json.dumps({"status": "COMPLETED", "result": body}), encoding="utf-8"
    )


def test_compare_powerbi_writes_the_answer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from kasal.sdk.benchmark import cli

    _write(tmp_path / "out" / "benchmark", generator_answer())
    _write(tmp_path / "out" / "deploy", deploy_answer())
    spec_path = tmp_path / "powerbi_reference.yml"
    spec_path.write_text(
        "model: demo\ndimensions:\n  date_month: Dim_Calendar[year_month]\n"
        "measures:\n  Order Count:\n    checks:\n"
        "      - {name: total, group_by: []}\n"
        "      - {name: by month, group_by: [date_month]}\n",
        encoding="utf-8",
    )
    published = tmp_path / "published.json"
    published.write_text(
        json.dumps({"workspace_id": WORKSPACE, "dataset_id": DATASET}),
        encoding="utf-8",
    )
    dax = FakeDax(power_bi_rows())
    monkeypatch.setattr(cli, "_powerbi_api", lambda: dax)
    monkeypatch.setattr(cli, "WarehouseSql", lambda **_: FakeSql(view_rows()))
    out = tmp_path / "powerbi.json"
    code = main(
        [
            "compare-powerbi",
            str(tmp_path / "out" / "benchmark"),
            "--deploy-dir",
            str(tmp_path / "out" / "deploy"),
            "--spec",
            str(spec_path),
            "--published",
            str(published),
            "--warehouse-id",
            "abc",
            "--out",
            str(out),
        ]
    )
    assert code == 0
    written = json.loads(out.read_text(encoding="utf-8"))
    assert written["comparison"] == COMPARED_WITH_POWER_BI
    assert written["overall"]["cells_aligned"] == 3
    assert {call[:2] for call in dax.calls} == {(WORKSPACE, DATASET)}
    printed = capsys.readouterr().out
    assert "3 of 3 compared cells agree with Power BI" in printed
    assert WORKSPACE not in printed and DATASET not in printed
