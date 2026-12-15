"""The combined multi-fact view's name is bounded and stable (``multi_fact_builder.view_key``)."""

from __future__ import annotations

import re
from typing import Any

import pytest
import yaml

from src.services.tools.metric_view_utils.multi_fact_builder import MAX_KEY, view_key
from tests.unit.services.tools.metric_view_utils import multi_fact_many_facts as many


@pytest.fixture(scope="module")
def answer() -> dict[str, Any]:
    return many.generate()


def test_the_largest_group_gives_a_bounded_name(answer: dict[str, Any]) -> None:
    key = many.combined_key(answer)
    assert len(many.JOINED) > 255  # more than Unity Catalog allows for a name
    assert len(key) <= MAX_KEY < 255
    assert re.fullmatch(
        rf"multi_fact_fact_quarterly_supply_chain_kpi_00_{len(many.FACTS)}_facts_[0-9a-f]{{8}}",
        key,
    )


def test_the_same_facts_give_the_same_name() -> None:
    assert view_key(many.FACTS) == view_key(list(reversed(many.FACTS)))
    assert view_key(many.FACTS) != view_key(many.FACTS[:-1])


def test_the_views_comment_lists_every_fact(answer: dict[str, Any]) -> None:
    view = yaml.safe_load(answer["yaml"][many.combined_key(answer)])
    assert all(f in view["comment"] for f in many.FACTS)
    assert "total_qty" in {m["name"] for m in view["measures"]}


def test_a_short_group_keeps_its_joined_name() -> None:
    assert view_key(["Shipments", "Orders"]) == "multi_fact_orders_shipments"
