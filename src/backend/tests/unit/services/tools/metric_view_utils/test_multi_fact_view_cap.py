"""A combined multi-fact view holds at most MAX_FACTS_PER_VIEW facts.

Measures chained through a shared dimension used to merge their facts into one group, so a
chain of ten facts became one view over ten facts (the benchmark: 19 facts, 263 dimensions,
refused by the warehouse). Made-up model: facts ``fact_chain_NN`` share one region dimension;
measure ``Pair NN`` reads facts NN and NN+1.
"""

from __future__ import annotations

from typing import Any

import pytest
import yaml

from src.services.tools.metric_view_utils.multi_fact_builder import MAX_FACTS_PER_VIEW
from tests.unit.services.tools.metric_view_utils import multi_fact_model

SCHEMA = "main.mf_chain"
FACTS = [f"fact_chain_{i:02d}" for i in range(MAX_FACTS_PER_VIEW + 2)]


def _answer(measures: list[tuple[str, str, str]]) -> dict[str, Any]:
    sql = {
        f: f"SELECT region_id, SUM(qty) AS qty FROM {SCHEMA}.{f} GROUP BY region_id"
        for f in FACTS
    }
    sql["Region"] = f"SELECT region_id, region_name FROM {SCHEMA}.region"
    relationships = [(f, "region_id", "Region", "region_id") for f in FACTS]
    return multi_fact_model.generate(
        {"multi_fact_views": "conformed"},
        schema="mf_chain",
        sql=sql,
        measures_in=measures,
        relationships=relationships,
    )


def _combined(answer: dict[str, Any]) -> dict[str, dict]:
    views = {}
    for key, text in answer["yaml"].items():
        if key.startswith("multi_fact_"):
            views[key] = yaml.safe_load(text)
    return views


def _chain_measures(names_of_facts: list[str]) -> list[tuple[str, str, str]]:
    """One base measure per fact (``Qty NN``), and ``Pair NN`` adding each fact to the next."""
    base = [(f"Qty {i:02d}", f"SUM({f}[qty])", f) for i, f in enumerate(names_of_facts)]
    pairs = [
        (f"Pair {i:02d}", f"[Qty {i:02d}] + [Qty {i + 1:02d}]", names_of_facts[i])
        for i in range(len(names_of_facts) - 1)
    ]
    return base + pairs


@pytest.fixture(scope="module")
def chained() -> dict[str, Any]:
    return _answer(_chain_measures(FACTS))


def test_a_chain_is_split_into_views_of_at_most_the_cap(
    chained: dict[str, Any],
) -> None:
    views = _combined(chained)
    assert views, "the chained pairs should still get combined views"
    for key, view in views.items():
        arms = view["source"].count("AS kasal_fact")
        assert 2 <= arms <= MAX_FACTS_PER_VIEW, (key, arms)


def test_every_pair_is_in_some_view(chained: dict[str, Any]) -> None:
    placed = set()
    for view in _combined(chained).values():
        placed |= {m["name"] for m in view["measures"]}
    assert {f"pair_{i:02d}" for i in range(len(FACTS) - 1)} <= placed


def test_a_measure_over_more_facts_than_a_view_holds_is_in_no_view() -> None:
    everything = _chain_measures(FACTS) + [
        ("Total Qty", " + ".join(f"[Qty {i:02d}]" for i in range(len(FACTS))), FACTS[0])
    ]
    answer = _answer(everything)
    for view in _combined(answer).values():
        assert "total_qty" not in {m["name"] for m in view["measures"]}
