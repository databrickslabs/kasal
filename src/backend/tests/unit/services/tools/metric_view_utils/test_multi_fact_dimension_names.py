"""One name per dimension table for the multi-fact grouping (``multi_fact_dimension_names``).

A made-up model with the shape of a real one: two facts reach one company dimension, one by the
Power BI table's name (the config's enrichment join) and one by the physical table its Power
Query reads (the join detector's). Both join on ``company_code``, and they share no other
dimension. Measured as one name each, the two facts shared no conformed dimension, so a measure
over both was refused; with the table named once it is placed on one combined view, with one
company join and its company code exposed.
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest
import yaml

from src.services.tools.metric_view_utils import multi_fact_builder as builder
from src.services.tools.metric_view_utils.multi_fact_dimension_names import (
    dimension_names,
)
from tests.unit.services.tools.metric_view_utils import multi_fact_model as model

PHYSICAL = "main.mf_test.raw_company_ca"
COMPANY_M = (
    'let\n    Source = Value.NativeQuery(db, "SELECT *\n'
    f'    from {PHYSICAL}", null, [EnableFolding=true]),\n    Result = Source\nin\n    Result'
)
ENRICHMENT = {
    "Orders": [
        {
            "name": "company",
            "source": "main.mf_test.company",
            "join_on": "source.company_code = company.company_code",
        }
    ],
    "Shipments": [
        {
            "name": "company",
            "source": PHYSICAL,
            "join_on": "source.company_code = company.company_code",
        }
    ],
}
MEASURES = [
    ("Order Amount", "SUM(Orders[amount])", "Orders"),
    ("Shipping Cost", "SUM(Shipments[cost])", "Shipments"),
    ("Net Amount", "[Order Amount] - [Shipping Cost]", "Orders"),
]
RELATIONSHIPS = [
    ("Orders", "company_code", "Company", "company_code"),
    ("Shipments", "company_code", "Company", "company_code"),
]
CONFIG = {
    "multi_fact_views": "conformed",
    "enrichment_joins": ENRICHMENT,
    "table_mquery_expressions": {"Company": COMPANY_M},
}


def _answer() -> dict:
    return model.generate(
        CONFIG, measures_in=MEASURES, relationships=RELATIONSHIPS
    )


def _combined(answer: dict) -> dict:
    (key,) = [k for k in answer["yaml"] if k.startswith("multi_fact_")]
    return yaml.safe_load(answer["yaml"][key])


def _refused(answer: dict) -> dict[str, str]:
    return {
        u["original_name"]: u.get("skip_reason") or ""
        for u in answer.get("untranslatable_items", [])
    }


def test_the_two_spellings_of_one_dimension_share_a_combined_view() -> None:
    answer = _answer()
    assert "Net Amount" not in _refused(answer)
    view = _combined(answer)
    # One company join, not one per spelling.
    assert [j["name"] for j in view["joins"]] == ["company"]
    exprs = {d["name"]: d["expr"] for d in view["dimensions"]}
    assert exprs["company_code"] == "company.company_code"
    assert "company_code_shipments" not in exprs


def test_without_the_mapping_the_same_model_is_refused(monkeypatch) -> None:
    """The defect's shape: each spelling is its own dimension, so the facts share none."""
    monkeypatch.setattr(builder, "dimension_names", lambda pipeline: {})
    reason = _refused(_answer())["Net Amount"]
    assert "share no conformed dimension" in reason


def _pipeline(expressions: dict[str, str], joins: dict[str, list[tuple[str, str]]]):
    specs = {
        fact: SimpleNamespace(
            joins=[{"name": alias, "source": source} for alias, source in pairs]
        )
        for fact, pairs in joins.items()
    }
    return SimpleNamespace(_mquery_expressions=expressions, all_specs=specs)


def test_a_join_by_the_table_name_or_its_physical_name_is_one_table() -> None:
    names = dimension_names(
        _pipeline(
            {"Company": COMPANY_M},
            {
                "Orders": [("company", "main.mf_test.company")],
                "Shipments": [("company", PHYSICAL)],
            },
        )
    )
    assert names[("company", "main.mf_test.company")] == "company"
    assert names[("company", PHYSICAL)] == "company"


def test_a_physical_name_read_by_two_tables_the_alias_cannot_tell_apart_is_not_mapped() -> None:
    shared = (
        'let Source = Value.NativeQuery(db, "SELECT * from main.mf_test.raw_x", null, '
        "[EnableFolding=true]) in Source"
    )
    names = dimension_names(
        _pipeline(
            {"Company": shared, "Dim_Company": shared},
            {"Orders": [("company", "main.mf_test.raw_x")]},
        )
    )
    assert names == {}


def test_a_physical_name_is_mapped_only_when_the_alias_names_its_table() -> None:
    expressions = {"Company": COMPANY_M}
    by_company = dimension_names(
        _pipeline(expressions, {"Orders": [("company", PHYSICAL)]})
    )
    by_plant_alias = dimension_names(
        _pipeline(expressions, {"Orders": [("plant", PHYSICAL)]})
    )
    assert by_company == {("company", PHYSICAL): "company"}
    assert by_plant_alias == {}
