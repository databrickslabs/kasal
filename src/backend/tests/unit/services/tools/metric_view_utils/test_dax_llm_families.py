"""Families of LLM calls (``dax_llm_families``), the borrowed-filter check
(``llm_batch_filter_check``) and the decline requirements (``dax_llm_decline_routes``): pure
functions over made-up measures (fact ``Orders``, another fact ``Returns``, calendar ``Dates``).
"""

from __future__ import annotations

import re

from src.services.tools.metric_view_utils.data_classes import TranslationResult
from src.services.tools.metric_view_utils.dax_llm_decline_routes import (
    RouteInfo,
    describe,
    parse_needs,
    route,
    with_needs,
)
from src.services.tools.metric_view_utils.dax_llm_families import (
    build_families,
    fact_tier,
    family_references,
    levels,
)
from src.services.tools.metric_view_utils.llm_batch_filter_check import (
    borrowed_filter_violation,
)


def _m(name: str, dax: str) -> TranslationResult:
    return TranslationResult(
        measure_name=re.sub(r"\W+", "_", name.lower()).strip("_"),
        original_name=name,
        sql_expr=None,
        is_translatable=False,
        skip_reason="",
        dax_expression=dax,
        confidence="",
        category="single_table",
    )


def _names(families):
    return [[m.original_name for m in f] for f in families]


# -- families ---------------------------------------------------------------------------------------


def test_the_fact_tier_of_a_dax():
    assert fact_tier("COUNTROWS(Dates)", "Orders", {"Returns"}) == 0
    assert fact_tier("SUM(Orders[y])", "Orders", {"Returns"}) == 1
    assert fact_tier("SUM(Orders[y]) - SUM('Returns'[r])", "Orders", {"Returns"}) == 2


def test_levels_put_a_reader_after_what_it_reads_and_survive_a_cycle():
    ms = [
        _m("C", "[B] + 1"),
        _m("B", "[A] * 2"),
        _m("A", "SUM(Orders[y])"),
        _m("X", "[Y]"),
        _m("Y", "[X]"),
    ]
    got = levels(ms)
    assert (got["a"], got["b"], got["c"]) == (0, 1, 2)
    assert {got["x"], got["y"]} == {0, 1}


def test_families_go_dependency_first_then_by_the_facts_read():
    ms = [
        _m("Reader", "[Base] * 2"),
        _m("Cross", "SUM(Orders[y]) - SUM(Returns[r])"),
        _m("Base", "SUM(Orders[y]) * 1.5"),
        _m("Days", "COUNTROWS(Dates)"),
    ]
    assert _names(build_families(ms, "Orders", {"Returns"})) == [
        ["Days"],
        ["Base"],
        ["Cross"],
        ["Reader"],
    ]


def test_measures_sharing_a_base_are_one_family_and_a_popular_base_joins_nothing():
    ms = [
        _m("A1", "[Rev] * 2"),
        _m("B1", "[Cost] * 2"),
        _m("A2", "[Rev] + [Tax]"),
        _m("B2", "[Cost] + [Tax]"),
        _m("C1", "[Tax] * 3"),
    ]
    # Tax is read by 3, more than a cap of 2: it joins nothing; Rev and Cost each make one family.
    assert _names(build_families(ms, "Orders", cap=2)) == [
        ["A1", "A2"],
        ["B1", "B2"],
        ["C1"],
    ]
    # Under a cap of 4 Tax joins them all into one family (input order), split at the cap.
    assert _names(build_families(ms, "Orders", cap=4)) == [
        ["A1", "B1", "A2", "B2"],
        ["C1"],
    ]


def test_a_family_is_split_at_the_cap_and_the_dax_budget():
    ms = [_m(f"M{i}", f"SUM(Orders[c{i}])") for i in range(5)]
    assert [len(f) for f in build_families(ms, "Orders", cap=2)] == [2, 2, 1]
    assert [len(f) for f in build_families(ms, "Orders", cap=10, dax_budget=40)] == [
        2,
        2,
        1,
    ]


def test_the_references_list_what_the_family_reads_first_and_its_untranslated_reads():
    base = {f"aaa_{i:02d}" for i in range(80)} | {"zz_base"}
    o2s = {"ZZ Base": "zz_base", **{n: n for n in base if n != "zz_base"}}
    listed, missing = family_references(
        [_m("R", "[ZZ Base] / [Gone] + [Elsewhere]")],
        base,
        o2s,
        {"ZZ Base": "SUM(Orders[y])", "Gone": "SUM(Orders[g])"},
    )
    assert listed[0] == "zz_base" and len(listed) == 50
    # [Elsewhere] is no measure of this view: nothing is claimed about it.
    assert missing == ["gone"]


def test_a_rule_translated_base_known_only_by_its_view_name_is_listed_not_missing():
    # The rules put "sales_amount" in base_names without an original_to_snake entry.
    listed, missing = family_references(
        [_m("Per Customer", "DIVIDE([Sales Amount], 3)")],
        {"sales_amount", "units"},
        {},
        {"Sales Amount": "SUM(Orders[amount])"},
    )
    assert listed[0] == "sales_amount" and missing == []


# -- the borrowed-filter check ------------------------------------------------------------------

_A = "SUM(Orders[x])"
_B = 'CALCULATE(SUM(Orders[y]), Orders[t] IN {"P", "Q"})'


def test_a_literal_only_a_neighbour_reads_is_borrowed():
    why = borrowed_filter_violation(
        _A, "SUM(source.x) FILTER (WHERE source.t = 'P')", [_A, _B]
    )
    assert why and "'p'" in why


def test_a_column_only_a_neighbour_reads_is_borrowed():
    why = borrowed_filter_violation(
        _A, "SUM(source.x) FILTER (WHERE source.t IS NOT NULL)", [_B]
    )
    assert why and "reads t" in why


def test_what_the_measure_or_the_measures_it_reads_justify_is_not_borrowed():
    assert (
        borrowed_filter_violation(
            _B, "SUM(source.y) FILTER (WHERE source.t IN ('P','Q'))", [_A]
        )
        is None
    )
    # [B] read by the measure justifies its literal.
    reader = "CALCULATE([B], Orders[x] > 0)"
    sql = "SUM(source.y) FILTER (WHERE source.t IN ('P','Q') AND source.x > 0)"
    assert borrowed_filter_violation(reader, sql, [_B], {"B": _B}) is None
    # A literal no measure of the batch reads (a domain-context value) is not judged here.
    assert (
        borrowed_filter_violation(
            _A, "SUM(source.x) FILTER (WHERE source.v = 'Z')", [_B]
        )
        is None
    )


# -- decline requirements -----------------------------------------------------------------------


def test_needs_are_parsed_from_the_answer_in_the_forms_a_model_writes():
    assert parse_needs({"needs": {"kind": "filter_removal", "on": "D[c]"}}) == {
        "kind": "filter_removal",
        "on": "D[c]",
    }
    assert parse_needs({"needs": "ISFILTERED: D[c]"}) == {
        "kind": "selection_test",
        "on": "D[c]",
    }
    assert parse_needs({"needs": [{"kind": "weird", "on": "x"}]}) == {
        "kind": "other",
        "on": "x",
    }
    assert parse_needs({"needs": None}) is None
    assert parse_needs({}) is None


def test_the_requirement_is_written_into_the_reason_once():
    needs = {"kind": "second_fact", "on": "Returns"}
    reason = "LLM declined [architecture_change] — needs a source-model change; reads Returns"
    once = with_needs(reason, needs, "a note")
    assert once.startswith(
        "LLM declined [architecture_change] — needs a second fact, Returns (a note); "
    )
    assert with_needs(once, needs, "a note") == once
    assert describe(needs) == "needs a second fact, Returns"


def _info(**kw):
    base = dict(
        translated={"Base": "base"},
        fact_columns=("y", "_kasal_total_targets_goal_sum"),
        table_context="- slicer parameters of this view ...\n  region_sel: values 'EU'; default 'EU'",
        time_intel_enabled=False,
        approximate=False,
    )
    return RouteInfo(**{**base, **kw})


def test_each_requirement_finds_its_route_or_stays_a_gap():
    assert "RANGE-ALL" in route({"kind": "filter_removal", "on": "D[c]"}, _info())[0]
    assert (
        "region_sel"
        in route({"kind": "selection_test", "on": "Geo[Region]"}, _info())[0]
    )
    assert route({"kind": "selection_test", "on": "Geo[City]"}, _info())[0] is None
    assert (
        "MEASURE(base)" in route({"kind": "missing_measure", "on": "Base"}, _info())[0]
    )
    assert route({"kind": "missing_measure", "on": "Gone"}, _info())[0] is None
    assert route({"kind": "time_intelligence", "on": "Dates"}, _info())[0] is None
    assert (
        "WINDOW ROUTE"
        in route(
            {"kind": "time_intelligence", "on": "Dates"}, _info(time_intel_enabled=True)
        )[0]
    )
    assert (
        "_kasal_total_targets_goal_sum"
        in route({"kind": "disconnected_table", "on": "Targets"}, _info())[0]
    )
    assert route({"kind": "second_fact", "on": "Returns"}, _info())[0] is None
