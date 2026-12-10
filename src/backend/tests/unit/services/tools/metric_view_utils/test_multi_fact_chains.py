"""A fact reaches a dimension through a snowflake chain (``multi_fact_chains``).

End to end (a made-up model): Fact One joins the geography dimension directly; Fact Two
joins a company table, which relates many to one to the same geography dimension. The two
facts' measure is combined on one view, the geography dimension is one join keyed by one union
column, and Fact Two's rows read that key through the company join inside their own part.
The chain is used only when every link is an active many-to-one relationship.
"""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import yaml

from src.services.tools.metric_view_utils import multi_fact_chains as chain_mod
from src.services.tools.metric_view_utils.data_classes import MetricViewSpec
from tests.unit.services.tools.metric_view_utils import multi_fact_model as model

SCHEMA = "main.mf_test"
VIEW = "multi_fact_f1_f2"
SQL = {
    "F1": f"SELECT geo_key, SUM(x) AS x FROM {SCHEMA}.f1 GROUP BY geo_key",
    "F2": f"SELECT company_code, SUM(y) AS y FROM {SCHEMA}.f2 GROUP BY company_code",
    "Company": f"SELECT company_code, geo_key FROM {SCHEMA}.company",
    "Dim_Geo": f"SELECT geo_key, country FROM {SCHEMA}.dim_geo",
}
MEASURES = [
    ("X Total", "SUM(F1[x])", "F1"),
    ("Y Total", "SUM(F2[y])", "F2"),
    ("Mixed", "[X Total] + [Y Total]", "F1"),
]
RELATIONSHIPS = [
    ("F1", "geo_key", "Dim_Geo", "geo_key"),
    ("F2", "company_code", "Company", "company_code"),
    ("Company", "geo_key", "Dim_Geo", "geo_key"),
]


def _rel(**changes: Any) -> dict[str, Any]:
    rel = {
        "from_table": "Company",
        "from_column": "geo_key",
        "to_table": "Dim_Geo",
        "to_column": "geo_key",
        "from_cardinality": "Many",
        "to_cardinality": "One",
        "is_active": True,
    }
    rel.update(changes)
    return rel


def test_the_chained_fact_joins_the_dimension_through_its_parent() -> None:
    answer = model.generate(
        {"multi_fact_views": "conformed"},
        measures_in=MEASURES,
        sql=SQL,
        relationships=RELATIONSHIPS,
    )
    mf = answer["limitations"]["multi_fact_views"]
    assert set(mf["views"][VIEW]["facts"]) == {"F1", "F2"}
    assert "Mixed" not in mf["refused"]
    view = yaml.safe_load(answer["yaml"][VIEW])
    # One join to the geography dimension, keyed by one union column.
    geo = [j for j in view["joins"] if j["name"] == "dim_geo"]
    assert geo == [
        {
            "name": "dim_geo",
            "source": "main.mf_test.dim_geo",
            "on": "source.kasal_dim_geo_key = dim_geo.geo_key",
        }
    ]
    # Fact Two's part reads the key through its company join, a LEFT OUTER join in its arm.
    arm_two = view["source"].split("UNION ALL")[1]
    assert "company.`geo_key` AS `kasal_dim_geo_key`" in arm_two
    assert "LEFT OUTER JOIN `main`.`mf_test`.`company` AS company" in arm_two
    # Fact One's part reads its own geography key, with no join of its own.
    assert "f.`geo_key` AS `kasal_dim_geo_key`" in view["source"].split("UNION ALL")[0]


def _pipeline(relationships: list[dict[str, Any]]) -> Any:
    fact_joins = [
        {
            "name": "dim_geo",
            "source": "main.mf_test.dim_geo",
            "join_on": "source.geo_key = dim_geo.geo_key",
        }
    ]
    company = [
        {
            "name": "company",
            "source": "main.mf_test.company",
            "join_on": "source.company_code = company.company_code",
        }
    ]
    specs = {
        "F1": _spec("F1", fact_joins),
        "F2": _spec("F2", company),
    }
    return SimpleNamespace(all_specs=specs, _model_relationships=relationships)


def _spec(fact: str, joins: list[dict[str, Any]]) -> MetricViewSpec:
    return MetricViewSpec(
        fact_table_key=fact,
        source_table=fact.lower(),
        view_name=fact,
        comment="",
        dimensions=[],
        measures=[],
        untranslatable=[],
        joins=joins,
    )


def test_a_chain_is_found_when_every_link_is_many_to_one() -> None:
    relationships = [
        _rel(),
        _rel(
            from_table="F2",
            from_column="company_code",
            to_table="Company",
            to_column="company_code",
        ),
    ]
    found = chain_mod.chains(_pipeline(relationships), ["F1", "F2"])
    assert [(c.fact, c.parent, c.key, c.dim, c.dim_column) for c in found["F2"]] == [
        ("F2", "company", "geo_key", "dim_geo", "geo_key")
    ]


def test_a_reversed_link_is_no_chain() -> None:
    """Dim_Geo many to Company one: the dimension is the many side, so no filter flows
    from it to the company's rows."""
    relationships = [
        _rel(from_cardinality="One", to_cardinality="Many"),
        _rel(
            from_table="F2",
            from_column="company_code",
            to_table="Company",
            to_column="company_code",
        ),
    ]
    assert chain_mod.chains(_pipeline(relationships), ["F1", "F2"]) == {}


def test_an_inactive_link_is_no_chain() -> None:
    relationships = [
        _rel(is_active=False),
        _rel(
            from_table="F2",
            from_column="company_code",
            to_table="Company",
            to_column="company_code",
        ),
    ]
    assert chain_mod.chains(_pipeline(relationships), ["F1", "F2"]) == {}


def test_no_chain_without_the_facts_own_many_to_one_link() -> None:
    relationships = [_rel()]  # F2 has no relationship to Company at all
    assert chain_mod.chains(_pipeline(relationships), ["F1", "F2"]) == {}
