"""Benchmark results on disk: run folders read, result files written, the command line."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest

from kasal.sdk.benchmark import (
    RecordError,
    SourceError,
    build_record,
    load_record,
    load_run,
    read_run_folder,
    record_from_folders,
    recording,
    run_folder_name,
    summary_markdown,
    write_record,
    write_run_record,
    write_summary,
)
from kasal.sdk.benchmark.cli import main
from kasal.sdk.benchmark.sources import (
    is_check_answer,
    is_generator_answer,
    is_reconciliation_answer,
    total_run_time,
)

VIEW = "measures:\n  - name: revenue\n    expr: SUM(source.revenue)\n"
GENERATOR = {
    "yaml": {"Sales": VIEW},
    "sql": {"Sales": "CREATE VIEW ..."},
    "measures_with_dax": [
        {"measure_name": "revenue", "original_name": "Revenue"},
        {"measure_name": "margin_pct", "original_name": "Margin | %"},
    ],
    "resolved_measures_by_table": {
        "Sales": [{"measure_name": "revenue", "original_name": "Revenue"}]
    },
    "untranslatable_items": [
        {"original_name": "Margin | %", "skip_reason": "No matching pattern"}
    ],
}
RECONCILIATION = {
    "views": {
        "Sales": {
            "measures": {
                "revenue": {"pct_aligned": 95.0, "cells_total": 20, "cells_aligned": 19}
            }
        }
    },
    "overall": {"cells_total": 20},
}
CHECK = {
    "mode": "check",
    "results": {
        "Sales": {"status": "ok", "per_measure": {"revenue": {"status": "ok"}}}
    },
}


def write_run(folder: Path, result=None, tool_answers=(), **record) -> Path:
    """A run folder as `kasal run` leaves it."""
    folder.mkdir(parents=True, exist_ok=True)
    body = {"execution_id": "e1", "status": "COMPLETED", "result": result, **record}
    (folder / "result.json").write_text(json.dumps(body), encoding="utf-8")
    if tool_answers:
        lines = [
            json.dumps(
                {
                    "event_type": "tool_usage",
                    "event_context": f"tool {index}",
                    "output": {"content": json.dumps(answer)},
                }
            )
            for index, answer in enumerate(tool_answers)
        ]
        (folder / "traces.jsonl").write_text("\n".join(lines), encoding="utf-8")
    return folder


def a_record(model: str = "demo", **answers):
    return build_record(
        model=model,
        date="2026-12-07",
        generator=GENERATOR,
        kasal_commit="abc123",
        **answers,
    )


class TestRunFolders:
    def test_the_answer_is_read_from_the_runs_result(self, tmp_path):
        folder = read_run_folder(write_run(tmp_path / "generate", GENERATOR))
        assert folder.answer(is_generator_answer)["yaml"] == GENERATOR["yaml"]

    def test_the_answer_is_read_through_its_text_wrapping(self, tmp_path):
        wrapped = {"content": json.dumps(GENERATOR)}
        folder = read_run_folder(write_run(tmp_path / "generate", wrapped))
        assert folder.answer(is_generator_answer) is not None

    def test_a_paraphrased_result_falls_back_to_the_trace(self, tmp_path):
        run = write_run(tmp_path / "g", "Done: 1 view.", tool_answers=[GENERATOR])
        assert read_run_folder(run).answer(is_generator_answer) is not None

    def test_the_newest_tool_answer_of_a_shape_wins(self, tmp_path):
        older = {**CHECK, "results": {}}
        run = write_run(tmp_path / "c", "done", tool_answers=[older, CHECK])
        assert read_run_folder(run).answer(is_check_answer) == CHECK

    def test_each_answer_is_told_apart_by_its_shape(self, tmp_path):
        run = write_run(tmp_path / "flow", "done", tool_answers=[GENERATOR, CHECK])
        folder = read_run_folder(run)
        assert folder.answer(is_reconciliation_answer) is None
        assert folder.answer(is_check_answer) == CHECK

    def test_a_missing_answer_says_where_it_was_looked_for(self, tmp_path):
        folder = read_run_folder(write_run(tmp_path / "generate", "prose only"))
        with pytest.raises(SourceError, match="holds no generator answer"):
            folder.required(is_generator_answer, "generator answer")

    def test_a_cut_off_trace_is_named(self, tmp_path):
        run = write_run(tmp_path / "generate", "prose")
        cut = {"event_type": "tool_usage", "event_context": "UC Metric View Generator"}
        cut["output"] = {"content": '{"yaml": {"Sales": "meas'}
        (run / "traces.jsonl").write_text(json.dumps(cut), encoding="utf-8")
        with pytest.raises(SourceError, match="only the beginning"):
            read_run_folder(run).required(is_generator_answer, "generator answer")

    def test_a_folder_without_a_result_is_refused(self, tmp_path):
        with pytest.raises(SourceError, match="result.json"):
            read_run_folder(tmp_path)

    def test_a_result_that_is_not_a_record_is_refused(self, tmp_path):
        (tmp_path / "result.json").write_text("[]", encoding="utf-8")
        with pytest.raises(SourceError, match="not a run record"):
            read_run_folder(tmp_path)

    def test_run_time_is_completed_minus_started(self, tmp_path):
        run = write_run(
            tmp_path / "g",
            GENERATOR,
            started_at="2026-12-07T10:00:00",
            completed_at="2026-12-07T10:01:30.5",
        )
        assert read_run_folder(run).run_time_seconds == 90.5

    @pytest.mark.parametrize(
        "times",
        [
            {},
            {"started_at": "2026-12-07T10:00:00"},
            {"started_at": "yesterday", "completed_at": "2026-12-07T10:00:00"},
            {
                "started_at": "2026-12-07T10:00:00Z",
                "completed_at": "2026-12-07T10:00:09",
            },
            {
                "started_at": "2026-12-07T10:00:09",
                "completed_at": "2026-12-07T10:00:00",
            },
        ],
    )
    def test_a_run_time_that_cannot_be_known_is_none(self, tmp_path, times):
        run = write_run(tmp_path / "g", GENERATOR, **times)
        assert read_run_folder(run).run_time_seconds is None

    def test_the_total_is_unknown_when_one_part_is(self, tmp_path):
        timed = write_run(
            tmp_path / "a",
            GENERATOR,
            started_at="2026-12-07T10:00:00",
            completed_at="2026-12-07T10:00:10",
        )
        untimed = write_run(tmp_path / "b", CHECK)
        folders = [read_run_folder(timed), read_run_folder(untimed)]
        assert total_run_time(folders[:1]) == 10.0
        assert total_run_time(folders) is None
        assert total_run_time([]) is None


class TestRecordFromFolders:
    def test_generate_alone_is_an_offline_record(self, tmp_path):
        record = record_from_folders(
            model="demo", generate=write_run(tmp_path / "generate", GENERATOR)
        )
        assert record.run_kind == "offline"
        assert (record.translated, record.untranslated, record.compared) == (1, 1, None)

    def test_all_four_runs_make_a_live_record(self, tmp_path):
        times = {
            "started_at": "2026-12-07T10:00:00",
            "completed_at": "2026-12-07T10:00:20",
        }
        record = record_from_folders(
            model="demo",
            generate=write_run(tmp_path / "generate", GENERATOR, **times),
            deploy=write_run(
                tmp_path / "deploy",
                {"deployment_results": {"Sales": {"status": "deployed"}}},
                **times,
            ),
            check=write_run(tmp_path / "check", CHECK, **times),
            reconcile=write_run(tmp_path / "reconcile", RECONCILIATION, **times),
            date="2026-12-07",
            kasal_commit="abc123",
            llm_endpoint="databricks-claude-sonnet-4-5",
        )
        assert record.run_kind == "live"
        assert (record.compared, record.cells_compared, record.cells_matching) == (
            1,
            20,
            19,
        )
        assert record.run_time_seconds == 80.0
        assert record.llm_endpoint == "databricks-claude-sonnet-4-5"

    def test_one_flow_folder_can_hold_every_answer(self, tmp_path):
        flow = write_run(
            tmp_path / "pipeline",
            "done",
            tool_answers=[GENERATOR, CHECK, RECONCILIATION],
        )
        record = record_from_folders(
            model="demo", generate=flow, check=flow, reconcile=flow
        )
        assert record.measures_at_or_above_bar == 1

    def test_a_named_run_without_its_answer_fails(self, tmp_path):
        with pytest.raises(SourceError, match="reconciliation answer"):
            record_from_folders(
                model="demo",
                generate=write_run(tmp_path / "generate", GENERATOR),
                reconcile=write_run(tmp_path / "reconcile", "it went well"),
            )

    def test_the_per_model_folder_of_a_bulk_run_is_preferred(self, tmp_path):
        write_run(tmp_path / "generate", GENERATOR)
        assert (
            recording.run_folder(tmp_path, "generate", "demo") == tmp_path / "generate"
        )
        write_run(tmp_path / "generate" / "demo", GENERATOR)
        assert recording.run_folder(tmp_path, "generate", "demo") == (
            tmp_path / "generate" / "demo"
        )


class TestRecordRuns:
    """What the `kasal run benchmark` hook calls after the runs have finished."""

    def bulk_out(self, tmp_path: Path) -> Path:
        out = tmp_path / "out"
        loop_answer = {**GENERATOR, "reconciliation": RECONCILIATION}
        for model in ("a", "b"):
            write_run(out / "benchmark" / model, loop_answer)
            write_run(out / "benchmark_check" / model, CHECK)
        return out

    def run(self, tmp_path: Path, **more):
        return recording.record_runs(
            out_dir=self.bulk_out(tmp_path),
            models=["a", "b"],
            results_dir=tmp_path / "results",
            generate_run="benchmark",
            check_run="benchmark_check",
            reconcile_run="benchmark",
            date="2026-12-07",
            kasal_commit="abc123",
            **more,
        )

    def test_every_model_is_recorded_into_one_run_folder(self, tmp_path):
        done = self.run(tmp_path)
        assert done.folder == tmp_path / "results" / "2026-12-07_abc123"
        assert sorted(load_run(done.folder)) == ["a", "b"]
        assert (done.folder / "summary.md").is_file()
        assert done.records["a"].run_kind == "live"
        assert done.gate is None

    def test_the_gate_runs_against_the_previous_results(self, tmp_path):
        previous = write_record(tmp_path / "previous", a_record("a")).parent
        write_record(tmp_path / "previous", a_record("b"))
        done = self.run(tmp_path, compare_to=previous)
        assert done.gate is not None and done.gate.passed

    def test_the_gate_fails_on_a_result_that_got_worse(self, tmp_path):
        better = {
            **RECONCILIATION["views"]["Sales"]["measures"]["revenue"],
            "pct_aligned": 100.0,
        }
        was_matched = a_record("a", reconciliation=RECONCILIATION)
        previous = write_record(tmp_path / "previous", was_matched).parent
        out = self.bulk_out(tmp_path)
        worse = {
            "views": {
                "Sales": {"measures": {"revenue": {**better, "pct_aligned": 10.0}}}
            }
        }
        write_run(
            out / "benchmark" / "a",
            {**GENERATOR, "reconciliation": {**worse, "overall": {}}},
        )
        done = recording.record_runs(
            out_dir=out,
            models=["a"],
            results_dir=tmp_path / "results",
            generate_run="benchmark",
            reconcile_run="benchmark",
            compare_to=previous,
            kasal_commit="abc123",
        )
        assert done.gate is not None and not done.gate.passed
        assert [r.rule for r in done.gate.regressions] == [
            "share_at_bar_fell",
            "measure_regressed",
        ]

    def test_no_model_is_refused(self, tmp_path):
        with pytest.raises(ValueError, match="at least one"):
            recording.record_runs(
                out_dir=tmp_path, models=[], results_dir=tmp_path, generate_run="g"
            )


class TestResultFiles:
    def test_the_file_goes_to_date_commit_model(self, tmp_path):
        path = write_record(tmp_path, a_record())
        assert path == tmp_path / "2026-12-07_abc123" / "demo.json"
        assert load_record(path) == a_record()

    def test_an_unknown_commit_and_odd_names_stay_inside_the_folder(self, tmp_path):
        assert run_folder_name("2026-12-07", None) == "2026-12-07_unknown"
        assert run_folder_name("../x", "a/b") == "x_a_b"
        path = write_record(tmp_path, a_record(model="../../etc/passwd"))
        assert path.parent.parent == tmp_path
        assert path.name == "etc_passwd.json"

    def test_a_run_folder_is_read_by_model(self, tmp_path):
        write_record(tmp_path, a_record("a"))
        folder = write_record(tmp_path, a_record("b")).parent
        write_summary(folder)  # the summary is not a result
        assert sorted(load_run(folder)) == ["a", "b"]

    @pytest.mark.parametrize("content", ["not json", "[]", '{"schema_version": 0}'])
    def test_a_broken_result_file_names_itself(self, tmp_path, content):
        (tmp_path / "demo.json").write_text(content, encoding="utf-8")
        with pytest.raises(RecordError, match="demo.json"):
            load_run(tmp_path)

    def test_a_folder_without_results_is_refused(self, tmp_path):
        with pytest.raises(RecordError, match="holds no benchmark result"):
            load_run(tmp_path)
        with pytest.raises(RecordError, match="not a folder"):
            load_run(tmp_path / "missing")


class TestSummary:
    def test_an_offline_run_shows_no_number_it_does_not_have(self):
        text = summary_markdown({"demo": a_record()})
        assert "offline, deterministic translation only, not reconciled" in text
        assert "none (deterministic translation)" in text
        assert (
            "| demo | 2 | 1 | 50 % | n/a | n/a | 2 | 1 | n/a | n/a | n/a | n/a | n/a | n/a |"
            in text
        )
        assert "`n/a` means the run did not produce the number. It is not zero." in text

    def test_a_live_run_shows_the_comparison(self):
        record = a_record(reconciliation=RECONCILIATION, run_time_seconds=61.0)
        text = summary_markdown({"demo": record})
        assert (
            "| demo | 2 | 1 | 50 % | 1 | 50 % | 2 | 1 | 1 | 1 | 50 % | 20 | 19 | 61 s |"
            in text
        )

    def test_the_business_figures_come_first_and_each_class_is_listed(self):
        text = summary_markdown({"demo": a_record()})
        assert text.index("Business measures") < text.index("All measures")
        assert "## demo: measures by class" in text
        assert "| Class | Business | In scope | Translated | At or above 90 % |" in text

    def test_untranslated_measures_are_listed_with_their_reason(self):
        text = summary_markdown({"demo": a_record()})
        assert "## demo: untranslated measures" in text
        assert "| Margin \\| % | n/a | No matching pattern |" in text

    def test_models_are_in_name_order_and_no_result_is_said(self):
        text = summary_markdown({"b": a_record("b"), "a": a_record("a")})
        assert text.index("| a |") < text.index("| b |")
        assert "No result." in summary_markdown({})

    def test_the_summary_is_written_next_to_the_results(self, tmp_path):
        path, summary = write_run_record(tmp_path, a_record())
        assert summary == path.parent / "summary.md"
        assert "| demo |" in summary.read_text(encoding="utf-8")


class TestCommit:
    def test_outside_a_checkout_there_is_no_commit(self, tmp_path):
        assert recording.current_commit(tmp_path) is None

    def test_a_clean_and_a_changed_checkout(self, tmp_path, monkeypatch):
        answers = {"rev-parse": "abc123def", "status": ""}
        monkeypatch.setattr(
            recording, "_git", lambda arguments, _repository: answers[arguments[0]]
        )
        assert recording.current_commit(tmp_path) == "abc123def"
        answers["status"] = " M src/backend/src/x.py"
        assert recording.current_commit(tmp_path) == "abc123def-dirty"

    def test_git_that_cannot_run_is_no_commit(self, tmp_path, monkeypatch):
        def missing(*_args, **_kwargs):
            raise FileNotFoundError("git")

        monkeypatch.setattr(subprocess, "run", missing)
        assert recording.current_commit(tmp_path) is None

    def test_an_inventory_that_cannot_be_read_is_refused(self, tmp_path):
        assert recording.load_inventory(None) is None
        (tmp_path / "inventory.json").write_text("[]", encoding="utf-8")
        with pytest.raises(SourceError, match="not a JSON object"):
            recording.load_inventory(tmp_path / "inventory.json")
        with pytest.raises(SourceError, match="cannot be read"):
            recording.load_inventory(tmp_path / "missing.json")


class TestCommandLine:
    def record_args(self, out: Path, results: Path, *more: str) -> list[str]:
        return [
            "record",
            str(out),
            "--model",
            "demo",
            "--results",
            str(results),
            "--date",
            "2026-12-07",
            "--commit",
            "abc123",
            *more,
        ]

    def test_record_writes_the_result_and_the_summary(self, tmp_path, capsys):
        write_run(tmp_path / "out" / "generate", GENERATOR)
        inventory = tmp_path / "inventory.json"
        inventory.write_text('{"measures": {"Revenue": "aggregate"}}', encoding="utf-8")
        code = main(
            self.record_args(
                tmp_path / "out", tmp_path / "results", "--inventory", str(inventory)
            )
        )
        assert code == 0
        folder = tmp_path / "results" / "2026-12-07_abc123"
        record = load_record(folder / "demo.json")
        assert record.measures[0].measure_class == "aggregate"
        assert (folder / "summary.md").is_file()
        assert (
            "business measures: 2 in scope, 1 translated (50 %); all measures: "
            "2 in scope, 1 translated, 1 untranslated" in capsys.readouterr().out
        )

    def test_record_reads_the_live_runs_it_is_given(self, tmp_path):
        write_run(tmp_path / "out" / "generate", GENERATOR)
        write_run(tmp_path / "out" / "reconcile", RECONCILIATION)
        code = main(
            self.record_args(
                tmp_path / "out", tmp_path / "results", "--reconcile-run", "reconcile"
            )
        )
        assert code == 0
        record = load_record(tmp_path / "results" / "2026-12-07_abc123" / "demo.json")
        assert record.run_kind == "live"

    def test_record_without_a_run_folder_is_a_usage_error(self, tmp_path, capsys):
        code = main(self.record_args(tmp_path / "out", tmp_path / "results"))
        assert code == 2
        assert "result.json" in capsys.readouterr().err
        assert not (tmp_path / "results").exists()

    def test_compare_passes_on_equal_results(self, tmp_path, capsys):
        new = write_record(tmp_path / "new", a_record()).parent
        previous = write_record(tmp_path / "previous", a_record()).parent
        assert main(["compare", str(new), str(previous)]) == 0
        assert "benchmark gate: passed" in capsys.readouterr().out

    def test_compare_fails_on_a_broken_translation(self, tmp_path, capsys):
        broken = {**GENERATOR, "resolved_measures_by_table": {}}
        worse = build_record(model="demo", date="2026-12-08", generator=broken)
        new = write_record(tmp_path / "new", worse).parent
        previous = write_record(tmp_path / "previous", a_record()).parent
        assert main(["compare", str(new), str(previous)]) == 1
        err = capsys.readouterr().err
        assert "REGRESSION [untranslated_rose]" in err
        assert "REGRESSION [measure_lost]" in err
        assert "benchmark gate: FAILED (2 regressions)" in err

    def test_compare_with_a_missing_folder_is_a_usage_error(self, tmp_path, capsys):
        new = write_record(tmp_path / "new", a_record()).parent
        assert main(["compare", str(new), str(tmp_path / "nowhere")]) == 2
        assert "not a folder" in capsys.readouterr().err

    def test_it_runs_as_a_module_without_the_backend(self, tmp_path):
        new = write_record(tmp_path / "new", a_record()).parent
        packaging = Path(recording.__file__).resolve().parents[3]
        script = (
            "import sys, runpy\n"
            f"sys.path.insert(0, {str(packaging)!r})\n"
            f"sys.argv = ['benchmark', 'compare', {str(new)!r}, {str(new)!r}]\n"
            "try:\n"
            "    runpy.run_module('kasal.sdk.benchmark', run_name='__main__')\n"
            "except SystemExit as stop:\n"
            "    assert stop.code == 0, stop.code\n"
            "assert 'src' not in sys.modules, 'the benchmark imported the backend'\n"
        )
        done = subprocess.run(
            [sys.executable, "-c", script], capture_output=True, text=True, cwd=tmp_path
        )
        assert done.returncode == 0, done.stderr
        assert "benchmark gate: passed" in done.stdout
