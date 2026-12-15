"""A measure made of measures with a stated difference (or an approximation) carries it, through
any arithmetic: ``[A PY] - [B PY]`` in the DAX or ``MEASURE(a_py) - MEASURE(b_py)`` in the SQL.

The case: a sum of prior-year measures was emitted with no stated difference, and its value by
company differed from Power BI's with no warning. Made-up names.
"""

from src.services.tools.metric_view_utils import approximations, stated_differences
from src.services.tools.metric_view_utils.data_classes import (
    MetricViewSpec,
    TranslationResult,
)
from src.services.tools.metric_view_utils.selection_grouping import PREFIX
from src.services.tools.metric_view_utils.selection_measures import inherit_differences

PY = {
    "order": "fiscper_key",
    "range": "current",
    "offset": -1000,
    "semiadditive": "last",
}
PY_TEXT = "prior year: correct only when grouped by fiscper_key and by no other time dimension"


def measure(name, original, sql, dax="", window=None, **kw):
    return TranslationResult(
        measure_name=name,
        original_name=original,
        sql_expr=sql,
        is_translatable=True,
        skip_reason="",
        dax_expression=dax,
        confidence="high",
        category="single_table",
        window_spec=window,
        **kw,
    )


def view(name, measures):
    return MetricViewSpec(
        fact_table_key=name,
        source_table=f"main.s.{name.lower()}",
        view_name=f"mv_{name.lower()}",
        comment="",
        joins=[],
        dimensions=[],
        measures=list(measures),
        untranslatable=[],
    )


def costs_view():
    return view(
        "Costs",
        [
            measure("energy", "Energy", "SUM(source.energy)", "SUM(Costs[energy])"),
            measure("freight", "Freight", "SUM(source.freight)", "SUM(Costs[freight])"),
            measure("energy_py", "Energy PY", "MEASURE(energy)", "[Energy] PY", PY),
            measure("freight_py", "Freight PY", "MEASURE(freight)", "[Freight] PY", PY),
            # Only DAX references.
            measure(
                "other_cost_py",
                "Other Cost PY",
                "MEASURE(energy_py) + MEASURE(freight_py)",
                "[Energy PY] + [Freight PY]",
            ),
            # Only SQL references (the DAX reads them through VARs the translator resolved).
            measure(
                "cost_gap_py",
                "Cost Gap PY",
                "MEASURE(energy_py) - MEASURE(freight_py)",
                "VAR a = 1 RETURN a",
            ),
            # Through another dependent, at depth.
            measure(
                "cost_gap_share_py",
                "Cost Gap Share PY",
                "MEASURE(cost_gap_py) / NULLIF(MEASURE(energy), 0)",
                "DIVIDE([Cost Gap PY], [Energy])",
            ),
            measure(
                "energy_plus_freight",
                "Energy Plus Freight",
                "MEASURE(energy) + MEASURE(freight)",
                "[Energy] + [Freight]",
            ),
        ],
    )


def test_a_sum_of_prior_year_measures_carries_their_stated_difference():
    specs = {"Costs": costs_view()}
    stated_differences.apply(specs)
    assert stated_differences.inherit(specs) == ["Costs"]
    found = {m.measure_name: m.stated_difference for m in specs["Costs"].measures}
    assert found["energy_py"] == found["freight_py"] == PY_TEXT
    both = f"through [Energy PY]: {PY_TEXT}; through [Freight PY]: {PY_TEXT}"
    assert found["other_cost_py"] == both
    assert found["cost_gap_py"] == both
    # Each root once, never "through [Cost Gap PY]: through [...]".
    assert found["cost_gap_share_py"] == both
    # A sum of exact measures stays exact.
    assert found["energy_plus_freight"] == found["energy"] == ""
    # The comment says so too.
    other = next(
        m for m in specs["Costs"].measures if m.measure_name == "other_cost_py"
    )
    assert stated_differences.comment_suffix(other) == f" · stated difference: {both}"


def test_a_measure_on_another_view_inherits_too():
    reader = view(
        "Report",
        [measure("total_py", "Total PY", "MEASURE(x)", "[Energy PY] * 2")],
    )
    specs = {"Costs": costs_view(), "Report": reader}
    stated_differences.apply(specs)
    stated_differences.inherit(specs)
    assert reader.measures[0].stated_difference == f"through [Energy PY]: {PY_TEXT}"


def test_a_difference_the_measure_states_itself_is_not_repeated():
    own = measure("a_py", "A PY", "CASE WHEN 1 = 1 THEN MEASURE(a_py_h) END", "[A] PY")
    own.stated_difference = PY_TEXT
    helper = measure(
        "a_py_h", "A PY (helper)", "MEASURE(a)", "[A] PY", PY, helper_of="A PY"
    )
    specs = {"V": view("V", [measure("a", "A", "SUM(source.a)"), helper, own])}
    stated_differences.apply(specs)
    stated_differences.inherit(specs)
    assert own.stated_difference == PY_TEXT


def test_selection_differences_are_left_to_the_selection_pass():
    picked = measure("picked", "Picked", "CASE :m WHEN 'A' THEN 1 END", "SWITCH(...)")
    picked.stated_difference = f"{PREFIX}equals Power BI when the slicer has the value"
    reader = measure(
        "picked_twice", "Picked Twice", "2 * MEASURE(picked)", "2 * [Picked]"
    )
    specs = {"V": view("V", [picked, reader])}
    stated_differences.inherit(specs)
    assert reader.stated_difference == ""
    inherit_differences(specs)
    assert reader.stated_difference.startswith(f"{PREFIX}through [Picked]")


def test_an_approximation_propagates_through_measure_references_in_the_sql():
    approx = measure("share_sel", "Share Sel", "MEASURE(a) / MEASURE(a_all)", "...")
    approx.approximation = "ALLSELECTED read as ALL"
    # The DAX reads nothing by name (VARs resolved by the translator); the SQL does.
    reader = measure(
        "share_sel_x2",
        "Share Sel x2",
        "2 * MEASURE(share_sel)",
        "VAR s = 1 RETURN 2 * s",
    )
    specs = {"V": view("V", [measure("a", "A", "SUM(source.a)"), approx, reader])}
    assert approximations.inherit(specs) == ["V"]
    assert reader.approximation == "through [Share Sel]: ALLSELECTED read as ALL"
