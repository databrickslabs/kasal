"""PromptOptimizationService._execute_crew_optimization_sync: the budget, the caches, cancel and judging."""

from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from src.services.prompt_optimization import run_state as run_state_mod
from src.services.prompt_optimization.service import PromptOptimizationService

from .support import (
    CrewOptimizationHarness,
    crew_fixture,
    fake_stack,
    optimize_call,
    recording_completion,
    variant,
)


class TestCrewOptimizationBudget(CrewOptimizationHarness):
    """_execute_crew_optimization_sync: the hard execution cap, the caches that keep real runs to one per distinct candidate, and the cancel flag."""

    def test_execution_cap_is_hard(self):
        """The user's budget is a promise about REAL crew executions (tools,
        emails, DB writes). GEPA overshoots its own metric budget, so the cap is
        enforced here — over-budget candidates get a free empty result."""
        base, _, _, _ = crew_fixture()
        docs = [base] + [variant(base, m) for m in ("a", "b", "c")]
        run = self._drive(docs, max_metric_calls=2, samples_env="1")
        assert run.executions["n"] == 2
        assert run_state_mod._RUNS[self.RUN_ID]["executions_used"] == 2
        # Over-cap candidates scored 0 without executing and without a judge call.
        assert run.scored[2][0] == ""
        assert run.scored[2][1]["output_format"] == 0.0
        assert run.scored[2][1]["output_correct"].value == 0.0
        assert "Empty deliverable" in run.scored[2][1]["output_correct"].rationale

    def test_cap_needs_the_run_entry_to_count_against(self):
        """Sanity-check the mechanism: the counter lives on the in-process run
        entry, which start_crew_optimization always creates."""
        base, _, _, _ = crew_fixture()
        self._drive([base], max_metric_calls=2, samples_env="1")
        assert run_state_mod._RUNS[self.RUN_ID]["candidates_tried"] == 1

    def test_repeated_candidate_never_executes_twice(self):
        """GEPA re-evaluates the same doc many times (smoke test, baseline valset
        pass, a fresh minibatch pass every iteration). Uncached, those re-runs
        ate a small budget re-measuring the baseline."""
        base, _, _, _ = crew_fixture()
        other = variant(base, "z")
        run = self._drive(
            [base, base, other, base], max_metric_calls=10, samples_env="1"
        )
        assert run.executions["n"] == 2  # two DISTINCT docs, four evaluations
        # The repeat returned the cached deliverable, not an empty string.
        assert run.scored[1][0] == run.scored[0][0]

    def test_identical_deliverable_is_judged_once(self):
        """judge_cache: re-scoring the same text must be free, which is also what
        keeps baseline comparisons stable inside a run."""
        base, _, _, _ = crew_fixture()
        run = self._drive([base, base, base], max_metric_calls=10, samples_env="1")
        grading = [c for c in run.calls if "HARSH grader" in c["text"]]
        assert len(grading) == 1
        assert (
            run.scored[0][1]["output_correct"].value
            == run.scored[2][1]["output_correct"].value
        )

    def test_malformed_candidate_is_rejected_for_free(self):
        base, _, _, _ = crew_fixture()
        run = self._drive(
            [base, '{"instruction": "be better"}'], max_metric_calls=10, samples_env="1"
        )
        assert run.executions["n"] == 1
        assert run.scored[1][0] == ""

    def test_cancel_flag_stops_the_loop(self):
        """Honored BEFORE the next crew execution — an in-flight one finishes."""
        base, _, _, _ = crew_fixture()
        docs = [base] + [variant(base, m) for m in ("a", "b")]

        def cancel_before_second(index):
            if index == 1:
                run_state_mod._RUNS[self.RUN_ID]["cancel_requested"] = True

        with pytest.raises(RuntimeError, match="Cancelled by user"):
            self._drive(
                docs,
                max_metric_calls=10,
                on_candidate=cancel_before_second,
                samples_env="1",
            )
        # The first candidate executed; nothing after the flag did.
        assert run_state_mod._RUNS[self.RUN_ID]["executions_used"] == 1


class TestCrewOptimizationJudging(CrewOptimizationHarness):
    """_execute_crew_optimization_sync: answer-first judging, the committed reference and aligned-judge retrieval."""

    def test_aligned_judge_retrieval_reaches_the_scoring_prompt(self):
        from src.services.prompt_optimization.judge_registry import JudgeSpec

        spec = JudgeSpec(
            "crew_x__accuracy",
            "Rate {{ outputs }}",
            "custom-judge",
            memory={"schema_version": 1, "episodic_trace_ids": ["t1"]},
        )
        with (
            patch(
                "src.services.prompt_optimization.judge_registry.JudgeRegistry"
            ) as registry,
            patch(
                "src.services.prompt_optimization.crew_runner.JudgeMemory.instructions",
                return_value="Rate {{ outputs }}. Example Judgements: human correction.",
            ) as retrieve,
        ):
            registry.return_value.list.return_value = [spec]
            run = self._drive([crew_fixture()[0]], samples_env="1")
        retrieve.assert_called_once()
        assert retrieve.call_args.kwargs["outputs"] == run.scored[0][0]
        assert any(
            "Example Judgements: human correction." in c["text"] for c in run.calls
        )

    def test_judge_commits_a_reference_before_grading_anything(self):
        """A reference-free judge is exploitable by the optimizer; the judge must
        write its own answer BEFORE it sees a candidate."""
        base, _, _, _ = crew_fixture()
        run = self._drive(
            [base, variant(base, "a")], max_metric_calls=10, samples_env="1"
        )
        kinds = [
            (
                "reference"
                if "GROUND TRUTH" in c["text"]
                else "grade" if "HARSH grader" in c["text"] else "other"
            )
            for c in run.calls
        ]
        assert "reference" in kinds and "grade" in kinds
        assert kinds.index("reference") < kinds.index("grade")
        # ONE extra call per RUN, not per candidate.
        assert kinds.count("reference") == 1
        # The reference request must not leak a candidate deliverable into it.
        reference_call = next(c for c in run.calls if "GROUND TRUTH" in c["text"])
        assert "Deliverable number" not in reference_call["text"]

    def test_grading_prompt_carries_the_committed_reference(self):
        base, _, _, _ = crew_fixture()
        run = self._drive([base], max_metric_calls=10, samples_env="1")
        grading = next(c for c in run.calls if "HARSH grader" in c["text"])
        assert "REFERENCE ANSWER: expect a table." in grading["text"]
        assert "committed" in grading["text"]
        assert grading["model"] == "independent-judge"

    def test_reference_failure_degrades_instead_of_failing_the_run(self, caplog):
        """If the reference call dies the run still completes — reference-free —
        but says so, because that is the exploitable mode."""
        base, _, _, _ = crew_fixture()
        calls = []
        scored = []

        def handler(call):
            if "reply with OK" in call["text"]:
                return "OK"
            if "GROUND TRUTH" in call["text"]:
                raise RuntimeError("reference model unavailable")
            return "6"

        def optimize_prompts(**kwargs):
            args = optimize_call(kwargs)
            fmt, correct = args.scorers
            output = args.predict_fn(**args.train_data[0]["inputs"])
            scored.append(correct(inputs=args.train_data[0]["inputs"], outputs=output))
            return SimpleNamespace(
                optimized_prompts=[SimpleNamespace(template=base, uri="u")],
                initial_eval_score=0.1,
                final_eval_score=0.2,
            )

        baseline_doc, keys, agents_yaml, tasks_yaml = crew_fixture()
        run_state_mod._RUNS[self.RUN_ID] = {
            "run_id": self.RUN_ID,
            "status": "running",
            "group_id": "grp1",
            "executions_used": 0,
        }
        with (
            caplog.at_level("WARNING"),
            fake_stack(optimize_prompts, recording_completion(handler, calls)),
            patch(
                "src.services.prompt_optimization.gepa.candidate_run._sync_run_crew",
                lambda *a, **k: "A deliverable long enough to clear the format floor easily.",
            ),
        ):
            PromptOptimizationService._execute_crew_optimization_sync(
                loop=MagicMock(),
                baseline_doc=baseline_doc,
                field_keys=keys,
                objective="obj",
                rubric="- r",
                agents_yaml=agents_yaml,
                tasks_yaml=tasks_yaml,
                target_model="crew-model",
                judge_model="independent-judge",
                reflection_model="reflect-model",
                max_metric_calls=10,
                execution_timeout=60,
                registry_uri="databricks-uc",
                prompt_name="p",
                crew_id="crew-uuid",
                cancel_run_id=self.RUN_ID,
                group_context=None,
            )
        assert "REFERENCE-FREE" in caplog.text
        assert scored[0].value == pytest.approx(0.6)  # grading still happened
