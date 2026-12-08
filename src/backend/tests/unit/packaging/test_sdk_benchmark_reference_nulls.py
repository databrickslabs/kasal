"""NULL, missing groups and tolerance in the reference comparison.

A group that one side does not return is empty on that side. A cell empty on
both sides is neither compared nor matching; a group present with a value on one
side only is a difference. A measure with no compared cell is "not compared",
never "matched". The shared fixtures are the ones of the reference tests.
"""

import pytest

from kasal.sdk.benchmark import build_record
from kasal.sdk.benchmark.record import NOT_COMPARED, REFERENCE
from kasal.sdk.benchmark.reference import (
    ABS_TOL,
    REL_TOL,
    agree,
    align_cells,
    reference_query,
    view_query,
)
from kasal.sdk.benchmark.reference_compare import reference_answer

from .test_sdk_benchmark_reference import (
    VIEW,
    FakeSql,
    answers_for,
    deploy_answer,
    generator_answer,
    spec_for,
)

# --- the cell rule -----------------------------------------------------------------


def test_a_cell_empty_on_both_sides_is_counted_apart_and_not_compared() -> None:
    alignment = align_cells({("x",): None, ("y",): 1.0}, {("x",): None, ("y",): 1.0})

    assert alignment.empty_on_both == 1
    assert alignment.cells == 1
    assert alignment.matching == 1
    assert alignment.differences == ()


def test_a_group_missing_on_both_sides_is_empty_on_both() -> None:
    alignment = align_cells({("x",): None}, {})

    assert (alignment.cells, alignment.matching, alignment.empty_on_both) == (0, 0, 1)


def test_a_value_on_one_side_and_no_group_on_the_other_is_a_difference() -> None:
    alignment = align_cells({("x",): 1.0}, {})

    assert alignment.cells == 1
    assert alignment.matching == 0
    assert alignment.differences == ((("x",), 1.0, None),)


def test_a_missing_reference_group_with_a_view_value_is_a_difference() -> None:
    alignment = align_cells({}, {("x",): 2.0})

    assert alignment.differences == ((("x",), None, 2.0),)


def test_a_null_on_one_side_and_a_value_on_the_other_is_a_difference() -> None:
    alignment = align_cells({("x",): None}, {("x",): 1.0})

    assert alignment.matching == 0
    assert alignment.differences == ((("x",), None, 1.0),)


def test_agree_compares_numbers_only() -> None:
    assert not agree(None, None)
    assert not agree(None, 0.0)


@pytest.mark.parametrize(
    ("reference", "view", "expected"),
    [
        (1000.0, 1000.0 * (1 + 5e-7), True),  # within REL_TOL
        (1000.0, 1000.0 * (1 + 1e-5), False),
        (0.0, 1e-12, True),  # the absolute floor for values near zero
        (0.0, 1e-6, False),
    ],
)
def test_agree_uses_a_relative_tolerance_with_an_absolute_floor(
    reference: float, view: float, expected: bool
) -> None:
    assert (REL_TOL, ABS_TOL) == (1e-6, 1e-9)
    assert agree(reference, view) is expected


# --- the answer --------------------------------------------------------------------


def null_answers(spec: object) -> dict:
    answers: dict = {}
    for check in spec.measures["Order Count"]:  # type: ignore[attr-defined]
        rows = (
            [{"date_month": "1992-01", "value": None}]
            if check.group_by
            else [{"value": None}]
        )
        answers[reference_query(check)] = rows
        answers[view_query(VIEW, "order_count", check.group_by)] = rows
    return answers


def test_a_measure_empty_on_both_sides_is_not_compared_and_says_why() -> None:
    spec = spec_for("Order Count")
    answer = reference_answer(
        generator=generator_answer(),
        deploy=deploy_answer(),
        spec=spec,
        executor=FakeSql(null_answers(spec)),
    )

    entry = answer["views"]["Fact_Sales"]["measures"]["order_count"]
    assert entry["cells_total"] == 0
    assert entry["pct_aligned"] is None
    assert "empty on both sides" in entry["not_compared"]
    assert "error" not in entry
    assert answer["overall"]["pct_aligned"] is None


def test_such_a_measure_gets_not_compared_and_never_matched() -> None:
    spec = spec_for("Order Count")
    answer = reference_answer(
        generator=generator_answer(),
        deploy=deploy_answer(),
        spec=spec,
        executor=FakeSql(null_answers(spec)),
    )

    record = build_record(
        model="demo",
        date="2026-12-08",
        generator=generator_answer(),
        deploy=deploy_answer(),
        reconciliation=answer,
        comparison=answer["comparison"],
    )
    verdicts = {m.name: m.verdict for m in record.measures}
    assert verdicts["Order Count"] == NOT_COMPARED
    assert record.run_kind == REFERENCE


def test_a_group_missing_on_the_view_side_is_a_difference_in_the_answer() -> None:
    spec = spec_for("Order Count")
    answers = answers_for(spec)
    for check in spec.measures["Order Count"]:
        if check.group_by:
            answers[view_query(VIEW, "order_count", check.group_by)] = []

    answer = reference_answer(
        generator=generator_answer(),
        deploy=deploy_answer(),
        spec=spec,
        executor=FakeSql(answers),
    )

    entry = answer["views"]["Fact_Sales"]["measures"]["order_count"]
    assert entry["cells_aligned"] < entry["cells_total"]
    assert any(d["view"] is None for d in entry["differences"])


def test_the_answer_states_the_tolerances_it_used() -> None:
    spec = spec_for("Order Count")
    answer = reference_answer(
        generator=generator_answer(),
        deploy=deploy_answer(),
        spec=spec,
        executor=FakeSql(answers_for(spec)),
    )

    assert answer["tolerance"] == {"relative": REL_TOL, "absolute": ABS_TOL}


def test_a_measure_with_no_deployed_view_is_named_not_silently_dropped() -> None:
    spec = spec_for("Order Count")
    answer = reference_answer(
        generator=generator_answer(),
        deploy=deploy_answer(status="error"),
        spec=spec,
        executor=FakeSql({}),
    )

    assert answer["not_checked"] == [
        {"measure": "Order Count", "reason": "its view is not deployed"}
    ]
