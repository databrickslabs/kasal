"""The prompt optimizer's pure scoring helpers: intent format, generic
scores, requirement distillation and parsing, checklist and judge grades, and
judge sampling. Split from test_prompt_optimization_service.py, which tests the
service and its runs."""

import pytest

from src.services.prompt_optimization import service as svc_module
from src.services.prompt_optimization.gepa import reflection as gepa_reflection
from src.services.prompt_optimization.gepa.reflection import _judge_sample_count
from src.services.prompt_optimization.service import (
    _checklist_grade,
    _distill_requirements,
    _extract_user_from_log,
    _grade_judge_verdict,
    _intent_format_score,
    _json_keys_score,
    _median_sample,
    _parse_requirement_lines,
)


class TestIntentFormatScore:
    def test_full_contract_scores_one(self):
        out = (
            '{"intent": "generate_crew", "confidence": 0.95, '
            '"extracted_info": {"goal": "x"}, "suggested_prompt": "do it"}'
        )
        assert _intent_format_score(out) == pytest.approx(1.0)

    def test_invalid_intent_loses_main_weight(self):
        out = '{"intent": "nonsense", "confidence": 0.9, "extracted_info": {}, "suggested_prompt": "p"}'
        assert _intent_format_score(out) == pytest.approx(0.4)

    def test_garbage_scores_zero(self):
        assert _intent_format_score("not json at all {{{") == 0.0

    def test_out_of_range_confidence_not_counted(self):
        out = '{"intent": "generate_crew", "confidence": 1.7}'
        assert _intent_format_score(out) == pytest.approx(0.6)


class TestGenericScoringHelpers:
    def test_extract_user_from_generation_log(self):
        assert (
            _extract_user_from_log("System: tpl text\nUser: build a report")
            == "build a report"
        )
        assert _extract_user_from_log("just a raw message") is None
        assert _extract_user_from_log("System: tpl\nUser:   ") is None

    def test_json_keys_score_fraction(self):
        keys = ("name", "role", "goal", "backstory")
        full = '{"name": "A", "role": "B", "goal": "C", "backstory": "D"}'
        assert _json_keys_score(full, keys) == pytest.approx(1.0)
        half = '{"name": "A", "role": "B", "goal": "", "backstory": null}'
        assert _json_keys_score(half, keys) == pytest.approx(0.5)
        assert _json_keys_score("not json {{{", keys) == 0.0

    def test_json_keys_score_accepts_lists_and_objects(self):
        keys = ("agents", "tasks")
        crew = '{"agents": [{"name": "A"}], "tasks": [{"name": "T"}]}'
        assert _json_keys_score(crew, keys) == pytest.approx(1.0)
        empty = '{"agents": [], "tasks": [{"name": "T"}]}'
        assert _json_keys_score(empty, keys) == pytest.approx(0.5)

    def test_job_name_score(self):
        from src.services.prompt_optimization.service import _job_name_score

        assert _job_name_score("Swiss News Digest") == pytest.approx(1.0)
        assert _job_name_score('"Sales Analysis"') == pytest.approx(1.0)
        assert _job_name_score("Run") == pytest.approx(0.5)
        assert _job_name_score('{"name": "Swiss News"}') == 0.0
        assert _job_name_score("") == 0.0


class TestRequirementsDistillation:
    def test_dedupes_repeated_complaints(self):
        notes = [
            "it is giving french side we need german side of switzerland",
            "It is giving FRENCH side, we need german side of switzerland!",
            "you provided me a link of rent and not buy.",
            "I am expecting apartments for sale and not rent",
            "",
            "it is giving french side we need german side of switzerland",
        ]
        reqs = _distill_requirements(notes)
        assert len(reqs) == 3
        assert reqs[0].startswith("it is giving french side")

    def test_respects_limit_and_order(self):
        notes = [f"requirement {i}" for i in range(12)]
        reqs = _distill_requirements(notes, limit=8)
        assert len(reqs) == 8
        assert reqs[0] == "requirement 0"

    def test_empty_input(self):
        assert _distill_requirements([]) == []
        assert _distill_requirements(["", "   ", None]) == []


class TestCrewDocFenceRescue:
    DOC = (
        "[AGENT a1]\nROLE: r\nGOAL: g\nBACKSTORY: b\n\n"
        "[TASK t1]\nDESCRIPTION: d\nEXPECTED_OUTPUT: e"
    )

    def test_fenced_doc_parses(self):
        fenced = f"```\n{self.DOC}\n```"
        fields = svc_module._parse_crew_doc(fenced)
        assert fields is not None
        assert fields["agent.a1.role"] == "r"
        assert fields["task.t1.expected_output"] == "e"

    def test_language_tagged_fence_parses(self):
        fenced = f"```text\n{self.DOC}\n```"
        assert svc_module._parse_crew_doc(fenced) is not None

    def test_json_blob_still_rejected(self):
        assert svc_module._parse_crew_doc('{"instruction": "be better"}') is None


class TestParseRequirementLines:
    def test_parses_numbered_lines(self):
        text = (
            "R1. Only German-speaking Switzerland.\n\n"
            "R2: Apartments for sale, not rent.\n"
            "Some trailing chatter."
        )
        assert _parse_requirement_lines(text) == [
            "Only German-speaking Switzerland.",
            "Apartments for sale, not rent.",
        ]

    def test_empty_or_chatter_returns_nothing(self):
        assert _parse_requirement_lines("") == []
        assert _parse_requirement_lines("I could not produce a list.") == []


class TestChecklistGrade:
    def test_grade_computed_from_marks_not_model_arithmetic(self):
        # The model claims "40" — the grade must come from the marks.
        verdict = "R1: FAIL — quotes Geneva\nR2: PASS\nR3: PASS\n\n40"
        grade = _checklist_grade(verdict, 3)
        # 0.8 * (2/3) + 0.2 * 0.5 (no Q mark -> default 5/10)
        assert grade == pytest.approx(0.8 * (2 / 3) + 0.1)

    def test_quality_mark_blends_in(self):
        verdict = "R1: PASS\nR2: PASS\nQ: 8"
        assert _checklist_grade(verdict, 2) == pytest.approx(0.8 + 0.2 * 0.8)

    def test_all_fail_scores_low_but_not_none(self):
        verdict = "R1: FAIL — x\nR2: FAIL — y\nQ: 0"
        assert _checklist_grade(verdict, 2) == pytest.approx(0.0)

    def test_no_marks_returns_none_for_fallback(self):
        assert _checklist_grade("I think this is a 7.", 3) is None
        assert _checklist_grade("", 3) is None

    def test_duplicate_marks_first_wins(self):
        verdict = "R1: PASS\nR1: FAIL — restated\nQ: 5"
        assert _checklist_grade(verdict, 1) == pytest.approx(0.8 + 0.1)

    def test_case_insensitive_marks(self):
        verdict = "r1: pass\nr2: fail — z"
        assert _checklist_grade(verdict, 2) == pytest.approx(0.8 * 0.5 + 0.1)


class TestJudgeValueToGrade:
    def test_numeric_scales(self):
        grade = svc_module._judge_value_to_grade
        assert grade(7) == 0.7
        assert grade(0.4) == 0.4
        assert grade("3") == pytest.approx(0.3)
        assert grade(10) == 1.0
        # Above the 0-10 scale clamps rather than exploding
        assert grade(15) == 1.0

    def test_booleans(self):
        assert svc_module._judge_value_to_grade(True) == 1.0
        assert svc_module._judge_value_to_grade(False) == 0.0

    def test_categorical_words(self):
        grade = svc_module._judge_value_to_grade
        assert grade("excellent") == 1.0
        assert grade("Satisfactory") == 0.75
        assert grade("partial") == 0.5
        assert grade("poor") == 0.25
        assert grade("fail") == 0.0

    def test_unusable_values_return_none(self):
        assert svc_module._judge_value_to_grade(None) is None
        assert svc_module._judge_value_to_grade("gibberish verdict") is None


class TestJudgeSampling:
    def test_default_and_configured_value(self):
        """The count comes from Configuration → MLflow → Advanced, passed in."""
        assert _judge_sample_count() == gepa_reflection.DEFAULT_JUDGE_SAMPLES
        assert _judge_sample_count(None) == gepa_reflection.DEFAULT_JUDGE_SAMPLES
        assert _judge_sample_count(5) == 5
        assert _judge_sample_count(1) == 1

    def test_bounds(self):
        assert _judge_sample_count(0) == 1
        assert _judge_sample_count(99) == 9

    def test_median_ignores_a_wild_outlier(self):
        """The observed failure: identical prompts graded 0.0 and 4/10 minutes
        apart. A mean would let the 0.0 move the score; the median does not."""
        grade, rationale = _median_sample(
            [(0.0, "zero"), (0.8, "eight"), (0.7, "seven")]
        )
        assert grade == pytest.approx(0.7)
        assert rationale == "seven"

    def test_single_sample_is_returned_untouched(self):
        assert _median_sample([(0.42, "why")]) == (0.42, "why")

    def test_even_count_averages_the_middle_pair(self):
        grade, _ = _median_sample([(0.2, "a"), (0.4, "b"), (0.6, "c"), (0.8, "d")])
        assert grade == pytest.approx(0.5)

    def test_rationale_is_the_sample_nearest_the_median(self):
        # Even count -> median 0.5 lies between samples; the nearest one wins so
        # the text GEPA reads explains the score it was given.
        _, rationale = _median_sample([(0.4, "low"), (0.6, "high")])
        assert rationale in ("low", "high")

    def test_no_samples_is_a_zero(self):
        assert _median_sample([]) == (0.0, "")

    def test_wide_spread_is_reported(self, caplog):
        with caplog.at_level("WARNING"):
            _median_sample([(0.0, "a"), (0.5, "b"), (1.0, "c")])
        assert "disagreed with itself" in caplog.text

    def test_tight_spread_is_quiet(self, caplog):
        with caplog.at_level("WARNING"):
            _median_sample([(0.70, "a"), (0.75, "b"), (0.72, "c")])
        assert "disagreed with itself" not in caplog.text


class TestGradeJudgeVerdict:
    """The parsing contract the multi-sample loop reuses per sample."""

    def test_checklist_wins_over_the_models_own_arithmetic(self):
        # "40" at the end would clamp to a perfect 10/10 if last-number ran.
        grade, rationale = _grade_judge_verdict(
            "R1: FAIL — quotes Geneva\nR2: PASS\nR3: PASS\n\n40", 3
        )
        assert grade == pytest.approx(0.8 * (2 / 3) + 0.1)
        assert "Geneva" in rationale

    def test_last_number_wins_when_no_checklist(self):
        grade, _ = _grade_judge_verdict("thinking about 3 things...\n7", 0)
        assert grade == pytest.approx(0.7)

    def test_above_ten_is_read_as_a_percentage(self):
        assert _grade_judge_verdict("40", 0)[0] == pytest.approx(0.4)

    def test_checklist_mode_falls_back_to_last_number_without_marks(self):
        # No R<n> marks at all — the run still has requirements, but this reply
        # cannot be scored from marks, so last-number parsing applies.
        assert _grade_judge_verdict("Overall I would say 6", 3)[0] == pytest.approx(0.6)

    def test_ungradable_reply_is_none_not_zero(self):
        """A parse miss is not evidence the deliverable was bad — the sample is
        discarded rather than scored 0."""
        assert _grade_judge_verdict("no digits at all", 0) is None
        assert _grade_judge_verdict("", 2) is None
