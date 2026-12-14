"""The combined view writes what its measures read (``multi_fact_projection``).

A made-up model: Fact One and Fact Two share one geography dimension on ``comp_code``.
A measure that reads Fact Two's column in a different case from the SQL (``SUM(F2[Y])`` over
the column ``y``) gave a combined view with every measure dropped by the writer and an empty
YAML. The combined view must write those measures now, and a view the writer cannot write
must not be generated or listed.
"""

from __future__ import annotations

from typing import Any
from unittest.mock import patch

import yaml

from src.services.tools.metric_view_utils import multi_fact_projection as proj
from src.services.tools.metric_view_utils.multi_fact_builder import _Join
from src.services.tools.metric_view_utils.multi_fact_sql import spell_source_refs
from tests.unit.services.tools.metric_view_utils import multi_fact_model as model

SCHEMA = "main.mf_test"
ON = {"multi_fact_views": "conformed"}
VIEW = "multi_fact_f1_f2"
SQL = {
    "F1": f"SELECT comp_code, SUM(x) AS x FROM {SCHEMA}.f1 GROUP BY comp_code",
    "F2": f"SELECT comp_code, SUM(y) AS y FROM {SCHEMA}.f2 GROUP BY comp_code",
    "Dim_Geo": f"SELECT comp_code, country FROM {SCHEMA}.dim_geo",
}
RELATIONSHIPS = [
    ("F1", "comp_code", "Dim_Geo", "comp_code"),
    ("F2", "comp_code", "Dim_Geo", "comp_code"),
]
# The DAX spells Fact Two's column ``Y``; the SQL's column is ``y``.
MIXED_CASE = [
    ("Y Total", "SUM(F2[Y])", "F2"),
    ("Mixed", "SUM(F1[X]) + [Y Total]", "F1"),
]


def _answer() -> dict[str, Any]:
    return model.generate(
        ON, measures_in=MIXED_CASE, sql=SQL, relationships=RELATIONSHIPS
    )


def _unplaced(answer: dict[str, Any]) -> dict[str, str]:
    return {
        u["original_name"]: u["skip_reason"] or ""
        for u in answer.get("untranslatable_items", [])
    }


# ── Spelling ──────────────────────────────────────────────────────────────


def test_a_reference_is_spelled_as_the_union_projects_it() -> None:
    order = ["x", "y", "kasal_dim_geo_key"]
    assert spell_source_refs("SUM(source.Y) + SUM(source.`X`)", order) == (
        "SUM(source.y) + SUM(source.x)"
    )
    # A column no union column has (in any case) is left as it is.
    assert spell_source_refs("SUM(source.Z)", order) == "SUM(source.Z)"


def test_the_combined_view_writes_the_measure_in_the_other_case() -> None:
    answer = _answer()
    view = yaml.safe_load(answer["yaml"][VIEW])
    assert "f.`y` AS `y`" in view["source"]
    exprs = {m["name"]: m["expr"] for m in view["measures"]}
    assert exprs["y_total"] == "SUM(source.y) FILTER (WHERE kasal_fact = 'F2')"
    assert "mixed" in exprs
    assert "Mixed" not in _unplaced(answer)


# ── No empty view ─────────────────────────────────────────────────────────


def test_a_view_the_writer_cannot_write_is_not_generated_nor_listed() -> None:
    """A combined view whose only measures read a column the fact does not have: the writer drops
    them, so the view is not generated and not listed, and its measure has a reason. (Column case
    no longer makes a measure unwritable; a missing column still does.)
    """
    measures_in = [
        ("Z Total", "SUM(F2[Z])", "F2"),
        ("Mixed", "SUM(F1[X]) + [Z Total]", "F1"),
    ]
    with (
        patch(
            "src.services.tools.metric_view_utils.multi_fact_views.spell_all",
            lambda dims, measures, order: (dims, measures),
        ),
        patch(
            "src.services.tools.metric_view_utils.yaml_emitter.spell_spec_columns",
            lambda spec, refs: None,
        ),
    ):
        answer = model.generate(
            ON, measures_in=measures_in, sql=SQL, relationships=RELATIONSHIPS
        )
    assert not any(k.startswith("multi_fact_") for k in answer["yaml"])
    mf = answer["limitations"]["multi_fact_views"]
    assert VIEW not in mf.get("views", {})
    assert "reads columns of none of its facts" in mf["refused"]["Mixed"]
    assert "Mixed" in _unplaced(answer)


def test_a_dax_variable_in_the_other_case_is_resolved_on_the_combined_view() -> None:
    """``var a``/``var c`` read as ``A``/``C`` in ``DIVIDE(A, C, BLANK())``: the variables are
    case-insensitive and CALCULATE-valued, so the ratio is the two measures' ratio, not
    ``A / NULLIF(C, 0)`` (which the warehouse refuses: no column ``A``)."""
    measures_in = [
        ("Y Total", "SUM(F2[Y])", "F2"),
        ("Mixed", "SUM(F1[X]) + [Y Total]", "F1"),
        (
            "Ratio",
            "var a = CALCULATE([Y Total])\nvar c = CALCULATE([Mixed])\n"
            "RETURN\nDIVIDE(A,C,BLANK())",
            "F1",
        ),
    ]
    answer = model.generate(
        ON, measures_in=measures_in, sql=SQL, relationships=RELATIONSHIPS
    )
    view = yaml.safe_load(answer["yaml"][VIEW])
    exprs = {m["name"]: m["expr"] for m in view["measures"]}
    assert exprs["ratio"] == "MEASURE(y_total) / NULLIF(MEASURE(mixed), 0)"
    assert "mixed" in exprs
    assert "Ratio" not in _unplaced(answer)


def test_a_combining_measure_with_a_variable_left_open_is_not_written() -> None:
    """A variable that is a filtered CALCULATE is not inlined, so the RETURN still reads it: the
    measure is not written (no bare name reaches the warehouse) and the view with no other
    combining measure is not generated."""
    measures_in = [
        ("Y Total", "SUM(F2[Y])", "F2"),
        ("F1 Total", "SUM(F1[X])", "F1"),
        (
            "Ratio",
            "var a = CALCULATE([F1 Total], F2[Y] > 1)\nvar c = CALCULATE([Y Total])\n"
            "RETURN\nDIVIDE(A,C,BLANK())",
            "F1",
        ),
    ]
    answer = model.generate(
        ON, measures_in=measures_in, sql=SQL, relationships=RELATIONSHIPS
    )
    assert not any(k.startswith("multi_fact_") for k in answer["yaml"])
    assert "Ratio" in _unplaced(answer)


def test_unknown_identifiers_are_the_names_the_combined_source_lacks() -> None:
    known = ["kasal_fact", "x", "y", "kasal_dim_geo_key", "comp_code"]
    names = proj.unknown_identifiers
    # Columns (any case), SQL words, types, functions, literals and qualified names pass.
    assert names("SUM(source.y) FILTER (WHERE kasal_fact = 'F2')", known) == []
    assert names("MEASURE(a) / NULLIF(MEASURE(b), 0)", known) == []
    assert names("CAST(source.X AS INT) + COALESCE(comp_code, 0)", known) == []
    assert names("CASE WHEN source.Y IS NOT NULL THEN 'A' END", known) == []
    assert names("SUM(source.y) FILTER (WHERE dim_geo.comp_code = 'x')", known) == []
    # A DAX variable the translation left behind is a name the source does not have.
    assert names("A / NULLIF(C, 0)", known) == ["A", "C"]
    assert names("SUM(source.y) + z", known) == ["z"]
    assert names("SUM(source.y) + `Q`", known) == ["Q"]


def test_every_listed_combined_view_has_yaml_and_measures() -> None:
    answer = _answer()
    for key, entry in (
        answer["limitations"]["multi_fact_views"].get("views", {}).items()
    ):
        assert answer["yaml"].get(key, "").strip(), key
        assert entry["measures"], key


# ── Join keys ─────────────────────────────────────────────────────────────


def test_a_conformed_join_key_is_a_dimension_under_the_fact_side_name() -> None:
    join = _Join(
        alias="dim_geo",
        join={
            "name": "dim_geo",
            "join_on": "source.kasal_dim_geo_key = dim_geo.comp_code",
        },
        keys=["kasal_dim_geo_key"],
        own_keys={"F1": ["comp_code"], "F2": ["comp_code"]},
    )
    dims, reach = proj.join_key_dimensions(
        [join],
        {"dim_geo": {"F1", "F2"}},
        [{"name": "country", "expr": "dim_geo.country"}],
    )
    assert [(d["name"], d["expr"]) for d in dims] == [
        ("comp_code", "dim_geo.comp_code")
    ]
    assert reach == {"comp_code": {"F1", "F2"}}


def test_a_join_key_already_a_dimension_is_not_added_again() -> None:
    join = _Join(
        alias="dim_geo",
        join={
            "name": "dim_geo",
            "join_on": "source.kasal_dim_geo_key = dim_geo.comp_code",
        },
        keys=["kasal_dim_geo_key"],
        own_keys={"F1": ["comp_code"]},
    )
    dims, _ = proj.join_key_dimensions(
        [join],
        {"dim_geo": {"F1"}},
        [{"name": "comp_code", "expr": "dim_geo.comp_code"}],
    )
    assert dims == []


def test_a_composite_join_key_gives_one_dimension_per_column() -> None:
    join = _Join(
        alias="dim_geo",
        join={
            "name": "dim_geo",
            "join_on": (
                "source.kasal_dim_geo_key0 = dim_geo.comp_code AND "
                "dim_geo.region = source.kasal_dim_geo_key1"
            ),
        },
        keys=["kasal_dim_geo_key0", "kasal_dim_geo_key1"],
        own_keys={"F1": ["comp_code", "region_code"]},
    )
    dims, _ = proj.join_key_dimensions([join], {"dim_geo": {"F1"}}, [])
    assert [(d["name"], d["expr"]) for d in dims] == [
        ("comp_code", "dim_geo.comp_code"),
        ("region_code", "dim_geo.region"),
    ]
