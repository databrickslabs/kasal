"""PromptOptimizationService._execute_crew_optimization_sync: judge sampling, outages and the execution payload."""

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


class TestCrewOptimizationSampling(CrewOptimizationHarness):
    """_execute_crew_optimization_sync: median-of-N judge sampling and judge outages."""

    def test_median_of_samples_is_used_not_the_mean(self):
        """The judge has graded identical prompts 0.0 then 4/10 minutes apart.
        Median of three ignores the outlier; a mean would not."""
        base, _, _, _ = crew_fixture()
        run = self._drive(
            [base],
            judge_replies=["0", "8", "7"],
            max_metric_calls=10,
            samples_env="3",
        )
        grading = [c for c in run.calls if "HARSH grader" in c["text"]]
        assert len(grading) == 3
        assert run.scored[0][1]["output_correct"].value == pytest.approx(0.7)

    def test_samples_are_cache_busted_so_they_differ(self):
        """Without a per-sample buster, litellm's process-global cache would
        replay sample 1 as samples 2..N."""
        base, _, _, _ = crew_fixture()
        run = self._drive(
            [base],
            judge_replies=["5", "6", "7"],
            max_metric_calls=10,
            samples_env="3",
        )
        grading = [c for c in run.calls if "HARSH grader" in c["text"]]
        busters = [c["messages"][0]["content"] for c in grading]
        assert all(b.startswith("grading pass ") for b in busters)
        assert len(set(busters)) == 3

    def test_single_sample_takes_the_no_op_path(self):
        """N=1 must be byte-identical to the old single-draw prompt: no buster."""
        base, _, _, _ = crew_fixture()
        run = self._drive(
            [base],
            judge_replies=["6"],
            max_metric_calls=10,
            samples_env="1",
        )
        grading = [c for c in run.calls if "HARSH grader" in c["text"]]
        assert len(grading) == 1
        assert grading[0]["messages"][0]["content"].startswith("You are a HARSH grader")
        assert run.scored[0][1]["output_correct"].value == pytest.approx(0.6)

    def test_partial_judge_outage_still_yields_a_median(self):
        """Some samples failing is survivable; only a total outage is fatal."""
        base, _, _, _ = crew_fixture()
        baseline_doc, keys, agents_yaml, tasks_yaml = crew_fixture()
        calls = []
        scored = []
        state = {"grades": 0}

        def handler(call):
            if "reply with OK" in call["text"]:
                return "OK"
            if "GROUND TRUTH" in call["text"]:
                return "REFERENCE"
            state["grades"] += 1
            if state["grades"] < 3:
                raise RuntimeError("judge provider 500")
            return "8"

        def optimize_prompts(**kwargs):
            args = optimize_call(kwargs)
            _, correct = args.scorers
            output = args.predict_fn(**args.train_data[0]["inputs"])
            scored.append(correct(inputs=args.train_data[0]["inputs"], outputs=output))
            return SimpleNamespace(
                optimized_prompts=[SimpleNamespace(template=base, uri="u")],
                initial_eval_score=0.1,
                final_eval_score=0.2,
            )

        run_state_mod._RUNS[self.RUN_ID] = {
            "run_id": self.RUN_ID,
            "status": "running",
            "group_id": "grp1",
            "executions_used": 0,
        }
        with (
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
                judge_samples=3,
            )
        assert scored[0].value == pytest.approx(0.8)

    def test_total_judge_outage_is_loud(self):
        """Silent zeros flatten the landscape and make a run look like 'no
        improvement possible' — a dead judge must raise."""
        base, _, _, _ = crew_fixture()

        def handler(call):
            if "reply with OK" in call["text"]:
                return "OK"
            if "GROUND TRUTH" in call["text"]:
                return "REFERENCE"
            raise RuntimeError("judge provider is down")

        with pytest.raises(RuntimeError, match="judge provider is down"):
            self._drive_with_handler(handler, [base], judge_samples=2)


class TestCrewOptimizationPayload(CrewOptimizationHarness):
    """_execute_crew_optimization_sync: the execution payload, the reported fields, the reflection preflight and the GEPA kwargs."""

    def test_candidate_fields_are_overlaid_onto_the_execution_payload(self):
        """The mutated GOAL must actually reach the crew that gets executed."""
        base, _, _, _ = crew_fixture()
        run = self._drive(
            [variant(base, "solar")], max_metric_calls=10, samples_env="1"
        )
        agents_over, _ = run.executions["payloads"][0]
        assert agents_over["Researcher"]["goal"] == "Find facts about solar"
        # The internal routing key must never reach the engine.
        assert "_field_prefix" not in agents_over["Researcher"]

    def test_result_reports_the_parsed_optimized_fields(self):
        base, _, _, _ = crew_fixture()
        run = self._drive([variant(base, "wind")], max_metric_calls=10, samples_env="1")
        assert (
            run.result["optimized_fields"]["agent.a1.goal"] == "Find facts about wind"
        )
        assert run.result["initial_score"] == pytest.approx(0.4)
        assert run.result["final_score"] == pytest.approx(0.7)

    def test_reflection_is_preflighted_before_any_execution(self):
        """A dead reflection model does not fail a run — GEPA just proposes
        nothing after burning the whole budget. So it is pinged first."""
        base, _, _, _ = crew_fixture()
        run = self._drive([base], max_metric_calls=10, samples_env="1")
        assert "reply with OK" in run.calls[0]["text"]
        assert run.calls[0]["model"] == "reflect-model"

    def test_gepa_kwargs_keep_the_document_contract(self):
        """These were each learned from a failure mode; losing one regresses it."""
        base, _, _, _ = crew_fixture()
        captured = {}

        def optimize_prompts(*, optimizer, predict_fn, train_data, **kwargs):
            captured["optimizer"] = optimizer
            return SimpleNamespace(
                optimized_prompts=[SimpleNamespace(template=base, uri="u")],
                initial_eval_score=0.1,
                final_eval_score=0.2,
            )

        baseline_doc, keys, agents_yaml, tasks_yaml = crew_fixture()
        with fake_stack(optimize_prompts, recording_completion(lambda c: "OK", [])):
            PromptOptimizationService._execute_crew_optimization_sync(
                loop=MagicMock(),
                baseline_doc=baseline_doc,
                field_keys=keys,
                objective="obj",
                rubric="- r",
                agents_yaml=agents_yaml,
                tasks_yaml=tasks_yaml,
                target_model="crew-model",
                judge_model="j",
                reflection_model="reflect-model",
                max_metric_calls=7,
                execution_timeout=60,
                registry_uri="databricks-uc",
                prompt_name="p",
                crew_id="c",
                cancel_run_id="",
                group_context=None,
            )
        gepa_kwargs = captured["optimizer"].gepa_kwargs
        # Minibatch 1: the default 3 sampled our SINGLE example three times, so
        # every candidate cost 3 crew executions racing the cache.
        assert gepa_kwargs["reflection_minibatch_size"] == 1
        # Ties must survive: a fully requirement-compliant candidate scored
        # 0.9 vs 0.9 and was discarded under strict improvement.
        assert gepa_kwargs["acceptance_criterion"] == "improvement_or_equal"
        assert gepa_kwargs["cache_evaluation"] is True
        # The pinned template stops the reflection model returning JSON blobs
        # that lose the [AGENT]/[TASK] structure (11/11 malformed, observed live).
        assert "[AGENT <id>]" in gepa_kwargs["reflection_prompt_template"]
        assert "Do NOT output JSON" in gepa_kwargs["reflection_prompt_template"]
        # Metric calls are DECOUPLED from executions: cached re-scores must not
        # consume the user's execution budget.
        assert captured["optimizer"].max_metric_calls == 7 * 2 + 3
