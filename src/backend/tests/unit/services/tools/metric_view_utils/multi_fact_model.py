"""A made-up two-fact model for the multi-fact view tests (``multi_fact_views``).

Orders and Shipments share a calendar and a company dimension; only Orders relates to
Product; Budget relates to nothing (a disconnected total); Visits relates only to Channel,
which no other fact shares. A disconnected selector table picks a KPI. The rows are
small enough to compute every Power BI value by hand (``dax_*`` below).
"""

from __future__ import annotations

import json
from typing import Any
from unittest.mock import AsyncMock, patch

SCHEMA = "main.mf_test"

TABLES = {
    "orders": [
        "order_date",
        "company_code",
        "product_id",
        "customer_id",
        "amount",
        "qty",
    ],
    "shipments": ["ship_date", "company_code", "shipped_qty", "cost"],
    "budget": ["scenario", "value"],
    "visits": ["visit_id", "channel_id"],
    "channel": ["channel_id", "channel_name"],
    "calendar": ["date", "year", "month"],
    "company": ["company_code", "company_name"],
    "product": ["product_id", "product_name"],
}

ROWS: dict[str, list[tuple[Any, ...]]] = {
    "orders": [
        ("2024-01-05", "C1", "P1", "K1", 100.0, 10.0),
        ("2024-01-20", "C1", "P2", "K2", 50.0, 5.0),
        ("2024-01-21", "C2", "P1", "K1", 30.0, 3.0),
        ("2024-02-03", "C1", "P1", "K1", 70.0, 7.0),
        ("2024-02-10", "C2", "P2", "K3", 20.0, 2.0),
    ],
    "shipments": [
        ("2024-01-06", "C1", 8.0, 4.0),
        ("2024-01-25", "C2", 3.0, 1.5),
        ("2024-02-04", "C1", 6.0, 3.0),
        ("2024-02-28", "C1", 1.0, 0.5),
        ("2024-03-01", "C2", 2.0, 1.0),
    ],
    "budget": [("Base", 500.0)],
    "visits": [("V1", "WEB"), ("V2", "APP")],
    "channel": [("WEB", "Web"), ("APP", "App")],
    "calendar": [
        (f"2024-{m:02d}-{d:02d}", 2024, m) for m in (1, 2, 3) for d in range(1, 29)
    ]
    + [("2024-01-29", 2024, 1), ("2024-01-30", 2024, 1), ("2024-01-31", 2024, 1)],
    "company": [("C1", "North"), ("C2", "South")],
    "product": [("P1", "Bike"), ("P2", "Helmet")],
}

MEASURES = [
    ("Order Amount", "SUM(Orders[amount])", "Orders"),
    ("Order Qty", "SUM(Orders[qty])", "Orders"),
    ("Customers", "DISTINCTCOUNT(Orders[customer_id])", "Orders"),
    ("Shipped Qty", "SUM(Shipments[shipped_qty])", "Shipments"),
    ("Shipping Cost", "SUM(Shipments[cost])", "Shipments"),
    ("Budget Value", "SUM(Budget[value])", "Budget"),
    ("Fill Rate", "DIVIDE([Shipped Qty], [Order Qty])", "Orders"),
    ("Amount Plus Cost", "[Order Amount] + [Shipping Cost]", "Orders"),
    ("Cost per Customer", "DIVIDE([Shipping Cost], [Customers])", "Orders"),
    ("Net Amount", "[Order Amount] - SUM(Shipments[cost])", "Orders"),
    (
        "Selected KPI",
        'SWITCH(SELECTEDVALUE(KPI_Selector[kpi]), "Orders", [Order Amount], '
        '"Shipped", [Shipped Qty], [Order Amount])',
        "Orders",
    ),
    ("Budget Gap", "[Order Amount] - [Budget Value]", "Orders"),
    ("Visit Count", "COUNTROWS(Visits)", "Visits"),
    ("Orders per Visit", "DIVIDE([Order Qty], [Visit Count])", "Orders"),
]

_SQL = {
    "Orders": "SELECT order_date, company_code, product_id, customer_id, SUM(amount) AS amount, "
    f"SUM(qty) AS qty FROM {SCHEMA}.orders GROUP BY order_date, company_code, product_id, "
    "customer_id",
    "Shipments": "SELECT ship_date, company_code, SUM(shipped_qty) AS shipped_qty, "
    f"SUM(cost) AS cost FROM {SCHEMA}.shipments GROUP BY ship_date, company_code",
    "Budget": f"SELECT scenario, SUM(value) AS value FROM {SCHEMA}.budget GROUP BY scenario",
    "Visits": "SELECT visit_id, channel_id, COUNT(visit_id) AS visit_rows "
    f"FROM {SCHEMA}.visits GROUP BY visit_id, channel_id",
    "Channel": f"SELECT channel_id, channel_name FROM {SCHEMA}.channel",
    "Calendar": f"SELECT date, year, month FROM {SCHEMA}.calendar",
    "Company": f"SELECT company_code, company_name FROM {SCHEMA}.company",
    "Product": f"SELECT product_id, product_name FROM {SCHEMA}.product",
}

_RELATIONSHIPS = [
    ("Orders", "order_date", "Calendar", "date"),
    ("Orders", "company_code", "Company", "company_code"),
    ("Orders", "product_id", "Product", "product_id"),
    ("Shipments", "ship_date", "Calendar", "date"),
    ("Shipments", "company_code", "Company", "company_code"),
    ("Visits", "channel_id", "Channel", "channel_id"),
]


def definition(
    config: dict[str, Any] | None = None,
    measures_in: list[tuple[str, str, str]] | None = None,
    sql: dict[str, str] | None = None,
    relationships: list[tuple[str, str, str, str]] | None = None,
) -> dict[str, str]:
    """The generator's JSON inputs for the model (or for another made-up model's parts)."""
    measures = [
        {
            "measure_name": name.lower().replace(" ", "_"),
            "original_name": name,
            "dax_expression": dax,
            "proposed_allocation": home,
        }
        for name, dax, home in (MEASURES if measures_in is None else measures_in)
    ]
    mquery = [
        {"table_name": t, "transpiled_sql": q, "validation_passed": "Yes"}
        for t, q in (_SQL if sql is None else sql).items()
    ]
    rels = [
        {
            "from_table": a,
            "from_column": ac,
            "to_table": b,
            "to_column": bc,
            "from_cardinality": "Many",
            "to_cardinality": "One",
            "is_active": True,
        }
        for a, ac, b, bc in (_RELATIONSHIPS if relationships is None else relationships)
    ]
    return {
        "measures_json": json.dumps(measures),
        "mquery_json": json.dumps(mquery),
        "relationships_json": json.dumps(rels),
        "config_json": json.dumps(config or {}),
    }


def generate(
    config: dict[str, Any] | None = None,
    schema: str = "mf_test",
    **parts: Any,
) -> dict[str, Any]:
    """The generator's answer on the model (deterministic path, nothing stored); ``parts``
    are ``definition``'s, for another made-up model."""
    from src.services.tools.uc_metric_view_generator_tool import (
        UCMetricViewGeneratorTool,
    )

    with patch.object(
        UCMetricViewGeneratorTool, "_save_dax_to_conversion_history", AsyncMock()
    ):
        raw = UCMetricViewGeneratorTool()._run(
            **definition(config, **parts),
            catalog="main",
            schema_name=schema,
            use_llm_fallback=False,
        )
    return json.loads(raw)
