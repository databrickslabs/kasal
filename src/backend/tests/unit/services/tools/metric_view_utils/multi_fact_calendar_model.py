"""A made-up model where the calendar has measures of its own (``multi_fact_views`` tests).

Sales, Returns and Targets relate to Calendar and Company. Calendar has a measure homed on it
(``Calendar Days``), so the generator builds a view for it; the measures that combine the
facts are homed on Calendar too, the way a report author files "wrapper" measures on the
date table. Stock relates only to Warehouse, which no other fact shares. Daily is a daily
calendar related to nothing (only to an automatic date table): in DAX an aggregate over it is
its grand total. A disconnected selector table (``KPI_Pick``) picks a KPI. Small enough to
compute Power BI's values by hand.
"""

from __future__ import annotations

from typing import Any

from tests.unit.services.tools.metric_view_utils import multi_fact_model

SCHEMA_NAME = "mf_cal"
SCHEMA = f"main.{SCHEMA_NAME}"

TABLES = {
    "sales": ["date_key", "company_code", "amount"],
    "returns": ["date_key", "company_code", "refund"],
    "targets": ["date_key", "company_code", "target"],
    "stock": ["warehouse_id", "qty"],
    "warehouse": ["warehouse_id", "warehouse_name"],
    "calendar": ["date_key", "year", "month"],
    "company": ["company_code", "company_name"],
    "daily": ["day", "month", "date_flag"],
}

_DATES = [f"{y}-{m:02d}-01" for y in (2023, 2024) for m in (1, 2)]

ROWS: dict[str, list[tuple[Any, ...]]] = {
    "sales": [
        ("2023-01-01", "C1", 10.0),
        ("2023-02-01", "C2", 20.0),
        ("2024-01-01", "C1", 100.0),
        ("2024-01-01", "C2", 50.0),
        ("2024-02-01", "C1", 70.0),
    ],
    "returns": [
        ("2023-01-01", "C1", 1.0),
        ("2024-01-01", "C1", 5.0),
        ("2024-02-01", "C2", 2.0),
    ],
    "targets": [
        ("2024-01-01", "C1", 90.0),
        ("2024-02-01", "C1", 80.0),
        ("2024-02-01", "C2", 40.0),
    ],
    "stock": [("W1", 7.0)],
    "warehouse": [("W1", "Main")],
    "calendar": [(d, int(d[:4]), int(d[5:7])) for d in _DATES],
    "company": [("C1", "North"), ("C2", "South")],
    "daily": [(f"2024-0{m}-{d:02d}", m, "") for m in (1, 2) for d in (1, 2)]
    + [("2024-03-01", 3, None), ("2024-03-02", 3, "Yesterday")]
    + [("2024-03-03", 3, "Current Date")],
}

_KPI = (
    'SWITCH(SELECTEDVALUE(KPI_Pick[kpi]), "Sales", [Sales Amount], '
    '"Returns", [Refunds], "Target", [Target Value], [Sales Amount])'
)

MEASURES = [
    ("Sales Amount", "SUM(Sales[amount])", "Sales"),
    ("Refunds", "SUM(Returns[refund])", "Returns"),
    ("Target Value", "SUM(Targets[target])", "Targets"),
    ("Stock Qty", "SUM(Stock[qty])", "Stock"),
    # Homed on the calendar: the calendar gets a view of its own.
    ("Calendar Days", "COUNTROWS(Calendar)", "Calendar"),
    ("Last Month", "MAX(Calendar[month])", "Calendar"),
    # Measures over several facts, homed on the calendar.
    ("Net Sales", "[Sales Amount] - [Refunds]", "Calendar"),
    ("Total Activity", "[Sales Amount] + [Refunds] + [Target Value]", "Calendar"),
    ("KPI Value", _KPI, "Calendar"),
    # One that reads a measure homed on the calendar as well (a to-date average).
    ("Net Sales per Month", "DIVIDE([Net Sales], [Last Month])", "Calendar"),
    # ... and one homed on a fact.
    ("Return Rate", "DIVIDE([Refunds], [Sales Amount])", "Sales"),
    # Prior-year branches.
    (
        "Sales PY",
        "CALCULATE([Sales Amount], SAMEPERIODLASTYEAR(Calendar[date_key]))",
        "Sales",
    ),
    (
        "Refunds PY",
        "CALCULATE([Refunds], SAMEPERIODLASTYEAR(Calendar[date_key]))",
        "Returns",
    ),
    ("Net Sales PY", "[Sales PY] - [Refunds PY]", "Calendar"),
    (
        "KPI PY",
        'SWITCH(SELECTEDVALUE(KPI_Pick[kpi]), "Sales", [Sales PY], "Returns", [Refunds PY])',
        "Calendar",
    ),
    # Homed on the disconnected daily calendar, and wrappers over two facts that read them.
    ("Days In Calendar", "COUNTROWS(Daily)", "Daily"),
    ("Latest Daily Month", "MAX(Daily[month])", "Daily"),
    ("Net Sales per Day", "DIVIDE([Net Sales], [Days In Calendar])", "Calendar"),
    (
        "Activity x Latest Month",
        "([Sales Amount] + [Refunds]) * [Latest Daily Month]",
        "Calendar",
    ),
    # Filtered on the daily calendar's own columns: still one number in every cell.
    (
        "Net Sales per January Day",
        "DIVIDE([Net Sales], CALCULATE(COUNTROWS(Daily), Daily[month] = 1))",
        "Calendar",
    ),
    (
        "Current Month",
        'CALCULATE(MAX(Daily[month]), Daily[date_flag] = "Current Date")',
        "Daily",
    ),
    ("Net Sales x Current Month", "[Net Sales] * [Current Month]", "Calendar"),
    (
        "Late Flagged Days",
        'CALCULATE(COUNTROWS(Daily), Daily[date_flag] IN {"current date", "YESTERDAY"} '
        "&& Daily[month] <> 1)",
        "Daily",
    ),
    (
        "Not Current Days",
        'CALCULATE(COUNTROWS(Daily), Daily[date_flag] <> "Current Date")',
        "Daily",
    ),
    ("Blank Flag Days", 'CALCULATE(COUNTROWS(Daily), Daily[date_flag] = "")', "Daily"),
    (
        "Days From February",
        "CALCULATE(COUNTROWS(Daily), FILTER(ALL(Daily), Daily[month] >= 2))",
        "Daily",
    ),
    (
        "Net Sales per Flagged Day",
        "DIVIDE([Net Sales], [Late Flagged Days] + [Not Current Days] + [Blank Flag Days] "
        "+ [Days From February])",
        "Calendar",
    ),
    # A filter that depends on the query (TODAY()) is no constant: refused with the reason.
    (
        "Net Sales per Day To Date",
        "DIVIDE([Net Sales], CALCULATE(COUNTROWS(Daily), Daily[day] <= TODAY()))",
        "Calendar",
    ),
    # On a single fact's view (disconnected_totals).
    (
        "Sales per Current Month",
        'DIVIDE([Sales Amount], CALCULATE(MAX(Daily[month]), Daily[date_flag] = "Current Date"))',
        "Sales",
    ),
    (
        "Sales per Day To Date",
        "DIVIDE([Sales Amount], CALCULATE(COUNTROWS(Daily), Daily[day] <= TODAY()))",
        "Sales",
    ),
    # Facts that share nothing: Stock relates only to Warehouse.
    ("Stock per Sale", "DIVIDE([Stock Qty], [Sales Amount])", "Sales"),
]

SQL = {
    # The facts' queries aggregate (that is what makes them facts to the generator).
    "Sales": "SELECT date_key, company_code, SUM(amount) AS amount "
    f"FROM {SCHEMA}.sales GROUP BY date_key, company_code",
    "Returns": "SELECT date_key, company_code, SUM(refund) AS refund "
    f"FROM {SCHEMA}.returns GROUP BY date_key, company_code",
    "Targets": "SELECT date_key, company_code, SUM(target) AS target "
    f"FROM {SCHEMA}.targets GROUP BY date_key, company_code",
    "Stock": f"SELECT warehouse_id, SUM(qty) AS qty FROM {SCHEMA}.stock GROUP BY warehouse_id",
    "Warehouse": f"SELECT warehouse_id, warehouse_name FROM {SCHEMA}.warehouse",
    "Calendar": f"SELECT date_key, year, month FROM {SCHEMA}.calendar",
    "Company": f"SELECT company_code, company_name FROM {SCHEMA}.company",
    "Daily": f"SELECT day, month, date_flag FROM {SCHEMA}.daily",
}

RELATIONSHIPS = [
    ("Sales", "date_key", "Calendar", "date_key"),
    ("Sales", "company_code", "Company", "company_code"),
    ("Returns", "date_key", "Calendar", "date_key"),
    ("Returns", "company_code", "Company", "company_code"),
    ("Targets", "date_key", "Calendar", "date_key"),
    ("Targets", "company_code", "Company", "company_code"),
    ("Stock", "warehouse_id", "Warehouse", "warehouse_id"),
    # Power BI's automatic date table: no relationship to the model's other tables.
    ("Daily", "day", "LocalDateTable_0001", "Date"),
]


def generate(
    config: dict[str, Any] | None = None,
    measures: list[tuple[str, str, str]] | None = None,
) -> dict[str, Any]:
    """The generator's answer on the model (deterministic path, nothing stored)."""
    return multi_fact_model.generate(
        config,
        schema=SCHEMA_NAME,
        measures_in=MEASURES if measures is None else measures,
        sql=SQL,
        relationships=RELATIONSHIPS,
    )
