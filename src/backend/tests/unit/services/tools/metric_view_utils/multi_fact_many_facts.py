"""A made-up model with 20 facts for the multi-fact view name tests.

The facts ``fact_quarterly_supply_chain_kpi_NN`` share one region dimension, and one measure
sums all of them, so the generator builds one combined view over the 20 facts. Their names
joined are over 255 characters.
"""

from __future__ import annotations

from typing import Any

from tests.unit.services.tools.metric_view_utils import multi_fact_model

FACTS = [f"fact_quarterly_supply_chain_kpi_{i:02d}" for i in range(20)]
SCHEMA = "main.mf_many"
JOINED = "multi_fact_" + "_".join(FACTS)


def _parts() -> dict[str, Any]:
    sql = {
        f: f"SELECT region_id, SUM(qty) AS qty FROM {SCHEMA}.{f} GROUP BY region_id"
        for f in FACTS
    }
    sql["Region"] = f"SELECT region_id, region_name FROM {SCHEMA}.region"
    measures = [(f"Qty {i:02d}", f"SUM({f}[qty])", f) for i, f in enumerate(FACTS)]
    measures.append(
        ("Total Qty", " + ".join(f"[Qty {i:02d}]" for i in range(20)), FACTS[0])
    )
    relationships = [(f, "region_id", "Region", "region_id") for f in FACTS]
    return {"sql": sql, "measures_in": measures, "relationships": relationships}


def generate() -> dict[str, Any]:
    """The generator's answer with ``multi_fact_views: conformed``."""
    return multi_fact_model.generate(
        {"multi_fact_views": "conformed"}, schema="mf_many", **_parts()
    )


def combined_key(answer: dict[str, Any]) -> str:
    """The one combined view of the answer."""
    keys = [k for k in answer["yaml"] if k.startswith("multi_fact_")]
    assert len(keys) == 1, keys
    return keys[0]
