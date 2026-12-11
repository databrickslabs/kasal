"""The reference SQL comparison: spec, statements, cell alignment, answer, warehouse, CLI.

Nothing here reaches a warehouse or Power BI: statements are answered by fakes.
"""

from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from kasal.sdk.benchmark import (
    COMPARED_WITH_REFERENCE,
    BenchmarkRecord,
    SourceError,
    SqlError,
    WarehouseSql,
    build_record,
    load_answer,
    load_reference,
    parse_reference,
    record_from_folders,
    reference_answer,
)
from kasal.sdk.benchmark.cli import main
from kasal.sdk.benchmark.gate import compare
from kasal.sdk.benchmark.record import (
    LABELS,
    MATCHED,
    NOT_COMPARED,
    NOT_TRANSLATED,
    REFERENCE,
)
from kasal.sdk.benchmark.reference import (
    ReferenceSpecError,
    agree,
    align_cells,
    cells_of,
    reference_query,
    view_name_sql,
    view_query,
)
from kasal.sdk.benchmark.warehouse import TIMEOUT_SECONDS

MODEL_DIR = (
    Path(__file__).resolve().parents[2] / "benchmark" / "models" / "example_sales"
)
VIEW = "main.sales.fact_sales"

VIEW_YAML = """
version: '1.1'
source: main.sales.src_fact
measures:
  - name: order_count
    expr: COUNT(*)
  - name: net_revenue
    expr: SUM(source.net_revenue)
"""


def generator_answer() -> dict:
    """Two measures in the view, one measure in none."""
    return {
        "yaml": {"Fact_Sales": VIEW_YAML},
        "sql": {"Fact_Sales": "CREATE VIEW ..."},
        "measures_with_dax": [
            {"measure_name": "order_count", "original_name": "Order Count"},
            {"measure_name": "net_revenue", "original_name": "net_revenue"},
            {"measure_name": "net_revenue_ytd", "original_name": "Net Revenue YTD"},
        ],
        "resolved_measures_by_table": {
            "Fact_Sales": [
                {"measure_name": "order_count", "original_name": "Order Count"},
                {"measure_name": "net_revenue", "original_name": "net_revenue"},
            ]
        },
        "untranslatable_items": [
            {"original_name": "Net Revenue YTD", "skip_reason": "not emitted"}
        ],
    }


def deploy_answer(status: str = "deployed") -> dict:
    return {"deployment_results": {"Fact_Sales": {"status": status, "view_name": VIEW}}}


def spec_for(*measures: str):
    """A spec with a total and a monthly check per measure, each with its own SQL."""
    found = {}
    for number, name in enumerate(measures, start=1):
        found[name] = {
            "checks": [
                {"name": "total", "group_by": [], "sql": f"SELECT {number} AS value"},
                {
                    "name": "by month",
                    "group_by": ["date_month"],
                    "sql": f"SELECT '1992-01' AS date_month, {number} AS value",
                },
            ]
        }
    return parse_reference(
        {"model": "demo", "source": "samples.test", "measures": found}
    )


class FakeSql:
    """Answers exactly the statements it was given; any other one is an error."""

    def __init__(self, answers: dict[str, list | Exception]) -> None:
        self.answers = answers
        self.statements: list[str] = []

    def rows(self, statement: str) -> list[dict[str, str | None]]:
        self.statements.append(statement)
        if statement not in self.answers:
            raise AssertionError(f"unexpected statement: {statement}")
        answer = self.answers[statement]
        if isinstance(answer, Exception):
            raise answer
        return answer


VIEW_MEASURES = {"Order Count": "order_count", "net_revenue": "net_revenue"}


def answers_for(spec, *, view_month: str = "2.0") -> dict:
    """Answers for every statement of ``spec`` on the Fact_Sales view.

    The reference gives 2.0 for the month and 5 for the total. The view gives
    5 for the total and ``view_month`` for the month, so 2.0 agrees and any
    other value does not.
    """
    answers: dict = {}
    for measure, checks in spec.measures.items():
        view_measure = VIEW_MEASURES.get(measure)
        if view_measure is None:
            continue
        for check in checks:
            if check.group_by:
                reference = [{"date_month": "1992-01", "value": "2.0"}]
                view = [{"date_month": "1992-01", "value": view_month}]
            else:
                reference = view = [{"value": "5"}]
            answers[reference_query(check)] = reference
            answers[view_query(VIEW, view_measure, check.group_by)] = view
    return answers


class TestSpec:
    def test_a_spec_names_its_checks(self):
        spec = spec_for("Order Count")
        checks = spec.measures["Order Count"]
        assert [check.name for check in checks] == ["total", "by month"]
        assert checks[1].group_by == ("date_month",)
        assert spec.model == "demo"

    @pytest.mark.parametrize(
        "data, message",
        [
            ("not a mapping", "not a mapping"),
            ({"model": "m", "source": "s", "measures": {}}, "names no measure"),
            (
                {"model": "m", "source": "s", "measures": {"A": {"checks": []}}},
                "non-empty list",
            ),
            (
                {
                    "model": "m",
                    "source": "s",
                    "measures": {
                        "A": {"checks": [{"group_by": ["bad name"], "sql": "SELECT 1"}]}
                    },
                },
                "list of names",
            ),
            (
                {
                    "model": "m",
                    "source": "s",
                    "measures": {
                        "A": {"checks": [{"group_by": ["d", "d"], "sql": "SELECT 1"}]}
                    },
                },
                "twice",
            ),
            (
                {
                    "model": "m",
                    "source": "s",
                    "measures": {"A": {"checks": [{"group_by": []}]}},
                },
                "`sql` is empty",
            ),
            (
                {
                    "model": "m",
                    "source": "s",
                    "measures": {
                        "A": {"checks": [{"group_by": [], "sql": "SELECT 1; SELECT 2"}]}
                    },
                },
                "one statement only",
            ),
            ({"source": "s", "measures": {"A": {"checks": [{"sql": "x"}]}}}, "`model`"),
        ],
    )
    def test_a_bad_spec_is_refused_with_the_reason(self, data, message):
        with pytest.raises(ReferenceSpecError, match=message):
            parse_reference(data)

    def test_a_missing_file_is_refused(self, tmp_path):
        with pytest.raises(ReferenceSpecError, match="cannot be read"):
            load_reference(tmp_path / "missing.yml")

    def test_the_committed_reference_of_example_sales_is_consistent(self):
        spec = load_reference(MODEL_DIR / "reference_sql.yml")
        inventory = json.loads((MODEL_DIR / "inventory.json").read_text("utf-8"))
        assert set(spec.measures) <= set(inventory["measures"])
        # The year-to-date measure is translated, and checked by month only.
        assert [check.group_by for check in spec.measures["Net Revenue YTD"]] == [
            ("date_month",)
        ]
        # Revenue vs Target % has no reference SQL: it is compared with Power BI only.
        assert "Revenue vs Target %" not in spec.measures
        for checks in spec.measures.values():
            assert all(check.sql and ";" not in check.sql for check in checks)


class TestStatements:
    def test_the_view_statement_reads_one_measure_by_its_groups(self):
        assert view_query(VIEW, "order_count", []) == (
            "SELECT CAST(MEASURE(`order_count`) AS DOUBLE) AS value "
            "FROM `main`.`sales`.`fact_sales`"
        )
        assert view_query(VIEW, "order_count", ["date_month"]) == (
            "SELECT CAST(date_month AS STRING) AS date_month, "
            "CAST(MEASURE(`order_count`) AS DOUBLE) AS value "
            "FROM `main`.`sales`.`fact_sales` GROUP BY date_month"
        )

    def test_the_reference_statement_wraps_the_check(self):
        check = spec_for("A").measures["A"][1]
        statement = reference_query(check)
        assert statement.startswith("SELECT CAST(date_month AS STRING) AS date_month")
        assert statement.endswith(
            "FROM (SELECT '1992-01' AS date_month, 1 AS value) AS reference_check"
        )

    @pytest.mark.parametrize("name", ["main.sales", "a.b.c.d", " . . ", "a.b.`c"])
    def test_a_view_name_must_be_three_parts(self, name):
        with pytest.raises(ReferenceSpecError):
            view_name_sql(name)


class TestCells:
    def test_numbers_agree_within_the_tolerance(self):
        assert agree(100.0, 100.0 + 1e-9)
        assert not agree(None, None)  # NULL is decided by align_cells, not here
        assert not agree(None, 0.0)
        assert not agree(1.0, 1.01)

    def test_a_group_empty_on_both_sides_is_neither_compared_nor_matching(self):
        reference = cells_of(
            [{"d": "a", "value": "1"}, {"d": "b", "value": None}], ["d"]
        )
        view = cells_of([{"d": "a", "value": "1"}], ["d"])
        alignment = align_cells(reference, view)
        assert alignment.cells == 1
        assert alignment.matching == 1
        assert alignment.empty_on_both == 1
        assert alignment.differences == ()

    def test_a_differing_group_is_listed(self):
        reference = cells_of([{"d": "a", "value": "1"}], ["d"])
        view = cells_of([{"d": "a", "value": "2"}], ["d"])
        alignment = align_cells(reference, view)
        assert alignment.matching == 0
        assert alignment.differences == ((("a",), 1.0, 2.0),)

    def test_a_group_returned_twice_is_an_error(self):
        with pytest.raises(SqlError, match="returned twice"):
            cells_of([{"d": "a", "value": "1"}, {"d": "a", "value": "2"}], ["d"])

    def test_a_value_that_is_not_a_number_is_an_error(self):
        with pytest.raises(SqlError, match="not a number"):
            cells_of([{"value": "abc"}], [])


class TestAnswer:
    def test_matching_cells_give_a_matched_record_labelled_as_reference(self):
        spec = spec_for("Order Count", "net_revenue")
        fake = FakeSql(answers_for(spec))
        answer = reference_answer(
            generator=generator_answer(),
            deploy=deploy_answer(),
            spec=spec,
            executor=fake,
        )
        assert answer["comparison"] == COMPARED_WITH_REFERENCE
        assert answer["overall"] == {
            "cells_total": 4,
            "cells_aligned": 4,
            "empty_on_both": 0,
            "pct_aligned": 100.0,
        }
        # YTD is in no view: it is not compared and no statement is run for it.
        assert all("Net Revenue YTD" not in s for s in fake.statements)
        record = build_record(
            model="demo",
            date="2026-12-08",
            generator=generator_answer(),
            deploy=deploy_answer(),
            reconciliation=answer,
            comparison=answer["comparison"],
        )
        verdicts = {m.name: m.verdict for m in record.measures}
        assert verdicts == {
            "Order Count": MATCHED,
            "net_revenue": MATCHED,
            "Net Revenue YTD": NOT_TRANSLATED,
        }
        assert record.run_kind == REFERENCE
        assert record.label == LABELS[REFERENCE]
        assert record.compared == 2
        assert record.cells_compared == 4
        assert record.cells_matching == 4

    def test_a_different_cell_is_below_the_bar_and_says_where(self):
        spec = spec_for("Order Count")
        answers = answers_for(spec, view_month="3.0")
        answer = reference_answer(
            generator=generator_answer(),
            deploy=deploy_answer(),
            spec=spec,
            executor=FakeSql(answers),
        )
        entry = answer["views"]["Fact_Sales"]["measures"]["order_count"]
        assert entry["cells_aligned"] == 1
        assert entry["cells_total"] == 2
        assert "1 of 2 cells differ from the reference SQL" in entry["classification"]
        assert entry["differences"][0]["view"] == 3.0
        record = build_record(
            model="demo",
            date="2026-12-08",
            generator=generator_answer(),
            deploy=deploy_answer(),
            reconciliation=answer,
            comparison=COMPARED_WITH_REFERENCE,
        )
        outcome = next(m for m in record.measures if m.name == "Order Count")
        assert outcome.verdict == "below_bar"
        assert "differ from the reference SQL" in outcome.reason

    def test_a_statement_that_fails_leaves_only_that_measure_not_compared(self):
        spec = spec_for("Order Count", "net_revenue")
        answers = answers_for(spec)
        broken = reference_query(spec.measures["Order Count"][0])
        answers[broken] = SqlError("the statement ended as FAILED")
        answer = reference_answer(
            generator=generator_answer(),
            deploy=deploy_answer(),
            spec=spec,
            executor=FakeSql(answers),
        )
        record = build_record(
            model="demo",
            date="2026-12-08",
            generator=generator_answer(),
            deploy=deploy_answer(),
            reconciliation=answer,
            comparison=COMPARED_WITH_REFERENCE,
        )
        outcomes = {m.name: m for m in record.measures}
        assert outcomes["Order Count"].verdict == NOT_COMPARED
        assert "the comparison of this measure failed" in outcomes["Order Count"].reason
        assert outcomes["net_revenue"].verdict == MATCHED

    def test_a_view_that_did_not_deploy_is_left_out(self):
        spec = spec_for("Order Count")
        answer = reference_answer(
            generator=generator_answer(),
            deploy=deploy_answer(status="error"),
            spec=spec,
            executor=FakeSql({}),
        )
        assert answer["views"] == {}
        assert answer["overall"]["pct_aligned"] is None

    def test_a_measure_the_model_does_not_have_is_named(self):
        spec = spec_for("Order Count", "Typo Measure")
        answer = reference_answer(
            generator=generator_answer(),
            deploy=deploy_answer(),
            spec=spec,
            executor=FakeSql(answers_for(spec)),
        )
        assert answer["not_in_model"] == ["Typo Measure"]

    def test_the_answer_is_read_back_as_a_comparison(self, tmp_path):
        spec = spec_for("Order Count")
        answer = reference_answer(
            generator=generator_answer(),
            deploy=deploy_answer(),
            spec=spec,
            executor=FakeSql(answers_for(spec)),
        )
        path = tmp_path / "answer.json"
        path.write_text(json.dumps(answer), encoding="utf-8")
        assert load_answer(path)["comparison"] == COMPARED_WITH_REFERENCE
        path.write_text("[]", encoding="utf-8")
        with pytest.raises(SourceError, match="not a JSON object"):
            load_answer(path)


class TestGateAndRecord:
    def record(self, *, reference: bool, view_month: str = "2.0") -> BenchmarkRecord:
        spec = spec_for("Order Count")
        answer = reference_answer(
            generator=generator_answer(),
            deploy=deploy_answer(),
            spec=spec,
            executor=FakeSql(answers_for(spec, view_month=view_month)),
        )
        if not reference:
            answer = {**answer, "comparison": "power_bi"}
        return build_record(
            model="demo",
            date="2026-12-08",
            generator=generator_answer(),
            deploy=deploy_answer(),
            reconciliation=answer,
            comparison=answer["comparison"],
        )

    def test_a_reference_record_round_trips_through_its_file_form(self):
        record = self.record(reference=True)
        again = BenchmarkRecord.from_dict(record.to_dict())
        assert again.run_kind == REFERENCE
        assert again.label == LABELS[REFERENCE]

    def test_the_gate_does_not_compare_a_reference_with_power_bi(self):
        found = compare(self.record(reference=True), self.record(reference=False))
        assert [r.rule for r in found] == ["not_comparable"]
        assert "different things" in found[0].message

    def test_the_gate_compares_two_reference_results(self):
        found = compare(
            self.record(reference=True, view_month="3.0"),
            self.record(reference=True),
        )
        assert {r.rule for r in found} == {"share_at_bar_fell", "measure_regressed"}

    def test_an_unknown_comparison_is_refused(self):
        from kasal.sdk.benchmark import BuildError

        with pytest.raises(BuildError, match="not one of"):
            build_record(
                model="demo",
                date="2026-12-08",
                generator=generator_answer(),
                reconciliation={"views": {}, "overall": {}},
                comparison="somebody_else",
            )

    def test_one_folder_or_one_answer_not_both(self, tmp_path):
        with pytest.raises(ValueError, match="not both"):
            record_from_folders(
                model="demo",
                generate=tmp_path,
                reconcile=tmp_path,
                reconciliation={"views": {}, "overall": {}},
            )


class FakeStatements:
    def __init__(self, first, polls=()):
        self.first = first
        self.polls = list(polls)
        self.calls: list[dict] = []

    def execute_statement(self, **kwargs):
        self.calls.append(kwargs)
        return self.first

    def get_statement(self, statement_id):
        return self.polls.pop(0)


def response(state="SUCCEEDED", rows=(("5",),), chunk=None, columns=("value",)):
    return SimpleNamespace(
        statement_id="s1",
        status=SimpleNamespace(state=SimpleNamespace(value=state), error=None),
        manifest=SimpleNamespace(
            schema=SimpleNamespace(columns=[SimpleNamespace(name=c) for c in columns])
        ),
        result=SimpleNamespace(
            data_array=[list(r) for r in rows], next_chunk_index=chunk
        ),
    )


def warehouse(statements, clock_values=(0.0,)):
    client = SimpleNamespace(statement_execution=statements)
    ticks = iter(clock_values)
    return WarehouseSql(
        warehouse_id="wh1",
        client=client,
        sleep=lambda seconds: None,
        clock=lambda: next(ticks, clock_values[-1]),
    )


class TestWarehouse:
    def test_rows_come_back_by_column_name(self):
        statements = FakeStatements(
            response(rows=(("a", "1"),), columns=("d", "value"))
        )
        rows = warehouse(statements).rows("SELECT 1")
        assert rows == [{"d": "a", "value": "1"}]
        assert statements.calls[0]["warehouse_id"] == "wh1"

    def test_a_failed_statement_is_an_error_with_its_message(self):
        failed = response(state="FAILED")
        failed.status.error = SimpleNamespace(message="table not found")
        with pytest.raises(SqlError, match="FAILED: table not found"):
            warehouse(FakeStatements(failed)).rows("SELECT 1")

    def test_a_running_statement_is_polled_until_it_finishes(self):
        statements = FakeStatements(
            response(state="RUNNING"), polls=[response(state="SUCCEEDED")]
        )
        assert warehouse(statements).rows("SELECT 1") == [{"value": "5"}]

    def test_a_statement_that_never_finishes_times_out(self):
        statements = FakeStatements(
            response(state="PENDING"), polls=[response(state="PENDING")] * 3
        )
        with pytest.raises(SqlError, match="did not finish in time"):
            warehouse(statements, clock_values=(0.0, TIMEOUT_SECONDS + 1)).rows(
                "SELECT 1"
            )

    def test_a_partial_answer_is_not_used(self):
        with pytest.raises(SqlError, match="more than one chunk"):
            warehouse(FakeStatements(response(chunk=1))).rows("SELECT 1")

    def test_no_warehouse_id_is_refused(self):
        with pytest.raises(SqlError, match="no SQL warehouse"):
            WarehouseSql(warehouse_id=" ", client=SimpleNamespace())


def write_result(folder: Path, answer: dict) -> None:
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "result.json").write_text(
        json.dumps({"status": "COMPLETED", "result": answer}), encoding="utf-8"
    )


class TestCommandLine:
    def test_record_takes_a_comparison_file(self, tmp_path, monkeypatch):
        out = tmp_path / "out"
        write_result(out / "benchmark", generator_answer())
        write_result(out / "benchmark_deploy", deploy_answer())
        spec = spec_for("Order Count")
        answer_path = tmp_path / "answer.json"
        answer_path.write_text(
            json.dumps(
                reference_answer(
                    generator=generator_answer(),
                    deploy=deploy_answer(),
                    spec=spec,
                    executor=FakeSql(answers_for(spec)),
                )
            ),
            encoding="utf-8",
        )
        results = tmp_path / "results"
        code = main(
            [
                "record",
                str(out),
                "--model",
                "demo",
                "--results",
                str(results),
                "--generate-run",
                "benchmark",
                "--deploy-run",
                "benchmark_deploy",
                "--reconciliation",
                str(answer_path),
                "--date",
                "2026-12-08",
                "--commit",
                "abc123",
            ]
        )
        assert code == 0
        written = json.loads(
            (results / "2026-12-08_abc123" / "demo.json").read_text(encoding="utf-8")
        )
        assert written["run_kind"] == REFERENCE
        assert written["compared"] == 1

    def test_the_comparison_and_a_run_are_mutually_exclusive(self, tmp_path, capsys):
        with pytest.raises(SystemExit):
            main(
                [
                    "record",
                    str(tmp_path),
                    "--model",
                    "demo",
                    "--results",
                    str(tmp_path),
                    "--reconcile-run",
                    "x",
                    "--reconciliation",
                    str(tmp_path / "a.json"),
                ]
            )

    def test_compare_reference_writes_the_answer_and_reports_each_measure(
        self, tmp_path, monkeypatch, capsys
    ):
        from kasal.sdk.benchmark import cli

        write_result(tmp_path / "out" / "benchmark", generator_answer())
        write_result(tmp_path / "out" / "deploy", deploy_answer())
        spec_path = tmp_path / "reference_sql.yml"
        spec_path.write_text(
            "model: demo\nsource: samples.test\nmeasures:\n"
            "  Order Count:\n    checks:\n"
            "      - group_by: []\n        sql: SELECT 1 AS value\n",
            encoding="utf-8",
        )
        fake = FakeSql({})
        for check in load_reference(spec_path).measures["Order Count"]:
            fake.answers[reference_query(check)] = [{"value": "5"}]
            fake.answers[view_query(VIEW, "order_count", check.group_by)] = [
                {"value": "5"}
            ]
        monkeypatch.setattr(cli, "WarehouseSql", lambda **kwargs: fake)
        out = tmp_path / "answer" / "comparison.json"
        code = main(
            [
                "compare-reference",
                str(tmp_path / "out" / "benchmark"),
                "--deploy-dir",
                str(tmp_path / "out" / "deploy"),
                "--spec",
                str(spec_path),
                "--warehouse-id",
                "wh1",
                "--out",
                str(out),
            ]
        )
        assert code == 0
        written = json.loads(out.read_text(encoding="utf-8"))
        assert written["comparison"] == COMPARED_WITH_REFERENCE
        shown = capsys.readouterr().out
        assert "Fact_Sales.order_count: 1 of 1 compared cells agree" in shown
        assert "reference: 1 of 1 compared cells agree" in shown

    def test_a_warehouse_that_fails_is_exit_code_one(
        self, tmp_path, monkeypatch, capsys
    ):
        from kasal.sdk.benchmark import cli

        def refuse(**kwargs):
            raise SqlError("no warehouse answers")

        write_result(tmp_path / "g", generator_answer())
        write_result(tmp_path / "d", deploy_answer())
        spec_path = tmp_path / "spec.yml"
        spec_path.write_text(
            "model: m\nsource: s\nmeasures:\n  Order Count:\n    checks:\n"
            "      - sql: SELECT 1 AS value\n",
            encoding="utf-8",
        )
        monkeypatch.setattr(cli, "WarehouseSql", refuse)
        code = main(
            [
                "compare-reference",
                str(tmp_path / "g"),
                "--deploy-dir",
                str(tmp_path / "d"),
                "--spec",
                str(spec_path),
                "--warehouse-id",
                "wh1",
                "--out",
                str(tmp_path / "o.json"),
            ]
        )
        assert code == 1
        assert "no warehouse answers" in capsys.readouterr().err
