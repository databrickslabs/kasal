"""A measure is homed on the one fact its table-qualified references name, and a column the source
view projects is a known column whatever its case.

The shape: ``Fact_Union`` is a Table.Combine of several arms, and the parser reads only the columns
the arms share, so ``Cumulative_Qty`` (projected by the view, ``NULL`` in most arms) is missing from
its parsed columns. ``Fact_Other`` has the shared columns too, so a rule that reads only the parsed
columns homes the measure on the wrong fact.
"""

from src.services.tools.metric_view_utils.data_classes import MetricViewSpec, TableInfo
from src.services.tools.metric_view_utils.measure_allocator import reallocate_by_columns
from src.services.tools.metric_view_utils.yaml_known_columns import (
    known_source_columns,
    unknown_column_refs,
)


def _table(name: str, *, parsed: list[str]) -> TableInfo:
    return TableInfo(
        table_name=name,
        source_table=f"cat.sch.{name.lower()}",
        aggregate_columns=[{"name": c, "source_col": c} for c in parsed],
        group_by_columns=[],
        calculated_columns=[],
        is_fact=True,
        full_sql="",
    )


def _measure(name: str, dax: str, home: str) -> dict:
    return {
        "measure_name": name,
        "original_name": name,
        "dax_expression": dax,
        "proposed_allocation": home,
        "all_allocations": [{"table": home, "role": "primary"}],
    }


def _home(entry: dict) -> str | None:
    for alloc in entry.get("all_allocations") or []:
        if alloc.get("role") == "primary":
            return alloc.get("table")
    return None


TABLES = {
    "Fact_Union": _table("Fact_Union", parsed=["plant", "fiscper"]),
    "Fact_Other": _table("Fact_Other", parsed=["plant", "fiscper", "running_scale"]),
}
VIEWS = {
    "Fact_Union": ["plant", "fiscper", "Cumulative_Qty", "scenario"],
    "Fact_Other": ["plant", "fiscper", "running_scale"],
}
RATIO_DAX = (
    'DIVIDE(CALCULATE(SUM(Fact_Union[Cumulative_Qty]), Fact_Union[plant] = "P1"), '
    'CALCULATE(SUM(Fact_Union[Cumulative_Qty]), Fact_Union[plant] = "P2"))'
)


def test_a_measure_on_the_union_is_homed_on_the_union_fact():
    # Homed on Fact_Other by the config; its only qualified reads name Fact_Union.
    mapping = [_measure("ytd_ratio", RATIO_DAX, "Fact_Other")]
    report = reallocate_by_columns(mapping, TABLES, source_columns=VIEWS)
    assert _home(mapping[0]) == "Fact_Union"
    assert report["rehomed"][0]["to"] == "Fact_Union"
    assert "cumulative_qty" in report["rehomed"][0]["columns"]


def test_a_measure_naming_one_fact_is_homed_there_even_when_its_home_owns_the_columns():
    # The home also owns plant and fiscper, so the old "home keeps it" test would have kept it.
    mapping = [_measure("m", "SUM(Fact_Union[plant])", "Fact_Other")]
    reallocate_by_columns(mapping, TABLES, source_columns=VIEWS)
    assert _home(mapping[0]) == "Fact_Union"


def test_a_measure_naming_its_home_is_left_where_it_is():
    mapping = [_measure("m", "SUM(Fact_Union[Cumulative_Qty])", "Fact_Union")]
    report = reallocate_by_columns(mapping, TABLES, source_columns=VIEWS)
    assert _home(mapping[0]) == "Fact_Union"
    assert report["rehomed"] == []


def test_a_qualified_column_the_fact_does_not_project_does_not_move_the_measure():
    # Not a column of Fact_Union: the rule keeps out, the measure goes through the usual verdicts.
    mapping = [_measure("m", "SUM(Fact_Union[not_a_column])", "Fact_Other")]
    reallocate_by_columns(mapping, TABLES, source_columns=VIEWS)
    assert _home(mapping[0]) != "Fact_Union"


def test_a_projected_column_is_known_whatever_the_case_of_the_reference():
    # The fact's columns come lower-cased; the DAX keeps the spelling the model wrote.
    spec = MetricViewSpec(
        fact_table_key="Fact_Union",
        source_table="cat.sch.fact_union",
        view_name="mv_union",
        comment="",
        joins=[],
        dimensions=[],
        measures=[],
        untranslatable=[],
        fact_columns=sorted(c.lower() for c in VIEWS["Fact_Union"]),
    )
    known = known_source_columns(spec, [], [], [])
    assert unknown_column_refs({"Cumulative_Qty"}, known) == set()
    assert unknown_column_refs({"Cumulative_Qty", "not_a_column"}, known) == {
        "not_a_column"
    }
