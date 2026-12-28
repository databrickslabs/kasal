"""PromptOptimizationService._execute_optimization_sync end to end against fake mlflow/gepa."""

from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from src.services.prompt_optimization.gepa import reflection as gepa_reflection
from src.services.prompt_optimization.service import PromptOptimizationService

from .support import fake_stack, optimize_call, recording_completion


class TestTemplateOptimizationOrchestration:
    """_execute_optimization_sync driven end to end against fake mlflow/gepa."""

    @staticmethod
    def _handler(call):
        # The judge is instructed to answer CORRECT or WRONG.
        if "You judge an intent classifier" in call["text"]:
            return "The mapping looks right. CORRECT"
        return '{"intent": "generate_crew", "confidence": 0.9, "extracted_info": {}, "suggested_prompt": "p"}'

    def _run(self, calls, target="target-model", judge="judge-model"):
        captured = {}

        def optimize_prompts(**kwargs):
            args = optimize_call(kwargs)
            fmt, correct = args.scorers
            captured["optimizer"] = args.optimizer
            captured["prompt_uris"] = args.prompt_uris
            captured["enable_tracking"] = args.enable_tracking
            captured["train_data"] = args.train_data
            # The reflection callable must be ARMED while gepa runs — the bridge
            # can only swap it in if it is on the thread-local right now.
            captured["reflection_armed"] = (
                getattr(gepa_reflection._GEPA_REFLECTION_STATE, "reflection_fn", None)
                is not None
            )
            captured["scored"] = []
            for record in args.train_data:
                output = args.predict_fn(**record["inputs"])
                scores = {
                    "output_format": fmt(outputs=output),
                    "output_correct": correct(inputs=record["inputs"], outputs=output),
                }
                captured["scored"].append((output, scores, args.aggregation(scores)))
            return SimpleNamespace(
                optimized_prompts=[
                    SimpleNamespace(template="IMPROVED", uri="prompts:/p/2")
                ],
                initial_eval_score=0.5,
                final_eval_score=0.82,
            )

        with fake_stack(
            optimize_prompts, recording_completion(self._handler, calls)
        ) as st:
            result = PromptOptimizationService._execute_optimization_sync(
                loop=MagicMock(),
                template_name="detect_intent",
                baseline="BASELINE TEMPLATE",
                examples=["book a flight", "research the market"],
                input_key="message",
                target_model=target,
                judge_model=judge,
                reflection_model="reflect-model",
                max_metric_calls=12,
                registry_uri="databricks-uc",
                prompt_name="main.kasal.kasal_detect_intent_grp1",
                group_context=None,
            )
        return result, captured, st

    def test_result_is_mapped_from_the_optimizer(self):
        result, captured, stack = self._run([])
        assert result["optimized_template"] == "IMPROVED"
        assert result["initial_score"] == pytest.approx(0.5)
        assert result["final_score"] == pytest.approx(0.82)
        assert result["prompt_uri"] == "prompts:/p/2"
        # Baseline registered, and the registry (not global tracking) retargeted.
        assert stack.client.registered == [
            ("main.kasal.kasal_detect_intent_grp1", "BASELINE TEMPLATE")
        ]
        assert stack.registry_uris == ["databricks-uc"]
        # Managed mode: tracking left alone, tracking writes skipped.
        assert stack.tracking_uris == []
        assert captured["enable_tracking"] is False
        assert captured["prompt_uris"] == [
            "prompts:/main.kasal.kasal_detect_intent_grp1/1"
        ]

    def test_predict_uses_the_candidate_template_and_target_model(self):
        calls = []
        self._run(calls)
        predicts = [c for c in calls if c["model"] == "target-model"]
        assert len(predicts) == 2  # one per training example
        assert predicts[0]["messages"][0] == {
            "role": "system",
            "content": "BASELINE TEMPLATE",
        }
        assert predicts[0]["messages"][1]["content"] == "book a flight"

    def test_judge_runs_on_the_judge_model_not_the_target(self):
        """The self-preference guard, asserted where it matters: the grading call
        must not be issued to the model under optimization."""
        calls = []
        self._run(calls, target="target-model", judge="independent-judge")
        judge_calls = [
            c for c in calls if "You judge an intent classifier" in c["text"]
        ]
        assert judge_calls
        assert all(c["model"] == "independent-judge" for c in judge_calls)
        assert all(c["model"] != "target-model" for c in judge_calls)

    def test_scorers_and_aggregation_are_wired(self):
        _, captured, _ = self._run([])
        output, scores, aggregate = captured["scored"][0]
        assert scores["output_format"] == pytest.approx(1.0)
        assert scores["output_correct"] == pytest.approx(1.0)
        assert aggregate == pytest.approx(0.4 * 1.0 + 0.6 * 1.0)

    def test_training_rows_carry_the_input_key(self):
        _, captured, _ = self._run([])
        assert captured["train_data"][0] == {
            "inputs": {"message": "book a flight"},
            "expectations": {},
        }

    def test_budget_reaches_the_optimizer(self):
        _, captured, _ = self._run([])
        assert captured["optimizer"].max_metric_calls == 12

    def test_reflection_bridge_is_armed_during_and_cleared_after(self):
        _, captured, _ = self._run([])
        assert captured["reflection_armed"] is True
        assert (
            getattr(gepa_reflection._GEPA_REFLECTION_STATE, "reflection_fn", None)
            is None
        )

    def test_autolog_flags_are_restored(self):
        """Flavors are force-disabled for the span to dodge the importlib
        deadlock; the caller's original values must come back."""
        _, _, stack = self._run([])
        assert stack.autolog["openai"]["disable"] is False
        # A flavor that had NO prior setting must not be left with one.
        assert "disable" not in stack.autolog.get("crewai", {})
