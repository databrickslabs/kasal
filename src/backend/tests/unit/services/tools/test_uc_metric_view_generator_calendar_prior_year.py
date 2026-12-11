"""Calendar rows (``calendar_rows: calendar``) and a prior-year measure grouped by company: the
calendar's rows must not change a value grouped by a dimension that is not the calendar's.

The case: with calendar rows, prior-year measures showed a value for the empty company member where
Power BI (and the same view without calendar rows) is blank. The cause: a window with an
``offset`` and ``semiadditive: last`` queried without its order dimension is read at the LAST
period of the group. The calendar's rows have NULL in every fact column, so they share the empty
member with the fact rows whose company has no match, and they move that group's last period
(and the grand total's) to the calendar's end. So the empty member showed the year before the
calendar's end, which holds rows of the unmatched company.

The model, made up: a fact ``Bookings`` (day, company, amount) with a calendar ``Cal`` and a
``Company`` table; ``Amount PY`` = ``SAMEPERIODLASTYEAR``. The view's source, joins and base
measures run on SQLite; the windows are evaluated here the way a metric view reads them, as
checked on a warehouse (``calendar_row_offsets`` says how): at one period the value a year before
in the same group, without the order the value a year before the group's last period.

A second case (``calendar_match``): fact rows whose day has no row in the calendar. Their period
is NULL, and a window reads a group whose periods are all NULL at NULL, i.e. its own value: the
prior year of a company with only such rows was its current value, where Power BI is blank.
"""

import json
import re
import sqlite3
from unittest.mock import AsyncMock, patch

import yaml

from src.services.tools.uc_metric_view_generator_tool import UCMetricViewGeneratorTool

MEASURES = [
    {
        "measure_name": "amount",
        "original_name": "Amount",
        "dax_expression": "SUM(Bookings[amount])",
    },
    {
        "measure_name": "amount_py",
        "original_name": "Amount PY",
        "dax_expression": "CALCULATE([Amount], SAMEPERIODLASTYEAR(Cal[day]))",
    },
    {
        "measure_name": "amount_vs_py",
        "original_name": "Amount vs PY",
        "dax_expression": "[Amount] - [Amount PY]",
    },
]
for _m in MEASURES:
    _m["proposed_allocation"] = "Bookings"
MQUERY = [
    {
        "table_name": "Bookings",
        "transpiled_sql": "SELECT day, company_id, amount FROM cat.sch.bookings",
        "validation_passed": "Yes",
    },
    {
        "table_name": "Company",
        "transpiled_sql": "SELECT company_id, company FROM cat.sch.company",
        "validation_passed": "Yes",
    },
    {
        "table_name": "Cal",
        "transpiled_sql": "SELECT day, month FROM cat.sch.cal",
        "validation_passed": "Yes",
    },
]
RELATIONSHIPS = [
    {
        "from_table": "Bookings",
        "from_column": table_column,
        "to_table": to_table,
        "to_column": table_column,
        "from_cardinality": "Many",
        "to_cardinality": "One",
        "is_active": True,
    }
    for to_table, table_column in (("Cal", "day"), ("Company", "company_id"))
]


def generate(**options):
    with patch.object(
        UCMetricViewGeneratorTool, "_save_dax_to_conversion_history", AsyncMock()
    ):
        raw = UCMetricViewGeneratorTool()._run(
            measures_json=json.dumps(MEASURES),
            mquery_json=json.dumps(MQUERY),
            relationships_json=json.dumps(RELATIONSHIPS),
            config_json="{}",
            catalog="cat",
            schema_name="out",
            use_llm_fallback=False,
            **options,
        )
    view = yaml.safe_load(json.loads(raw)["yaml"]["Bookings"])
    return view, {m["name"]: m for m in view["measures"]}


def database() -> sqlite3.Connection:
    db = sqlite3.connect(":memory:")
    db.executescript("""
        CREATE TABLE bookings (day TEXT, company_id INT, amount REAL);
        CREATE TABLE company (company_id INT, company TEXT);
        CREATE TABLE cal (day TEXT, month TEXT);
        -- AT has a prior year; DE has none; company 9 has no row in Company (Power BI's
        -- blank member), with a booking a year before the calendar's last month.
        INSERT INTO bookings VALUES ('2023-01-01', 1, 10), ('2023-03-01', 1, 30),
                                    ('2024-01-01', 1, 11), ('2024-03-01', 1, 31),
                                    ('2024-02-01', 2, 5), ('2024-03-01', 9, 8),
                                    ('2031-05-01', 3, 50), ('2031-05-01', 1, 70);
        -- FR (3) has rows only on a day the calendar does not have, and so has AT once:
        -- Power BI's time intelligence filters the calendar, so they count in no prior year.
        INSERT INTO company VALUES (1, 'AT'), (2, 'DE'), (3, 'FR');
        """)
    months = [f"{y}-{m:02d}" for y in (2023, 2024, 2025) for m in range(1, 13)][:27]
    db.executemany("INSERT INTO cal VALUES (?, ?)", [(f"{m}-01", m) for m in months])
    return db


_MONTH = re.compile(r"DATE_TRUNC\('MONTH', TRY_CAST\((\w+\.\w+) AS DATE\)\)")
_GUARD = re.compile(
    r"^CASE WHEN MIN\((.+)\) = MAX\(\1\) THEN MEASURE\((\w+)\) ELSE MEASURE\((\w+)\) END$"
)


def sqlite_sql(expr: str) -> str:
    return _MONTH.sub(r"substr(\1, 1, 7)", expr.replace("`", ""))


def year_before(month: str) -> str:
    return f"{int(month[:4]) - 1}{month[4:]}"


class View:
    """A query of the view on SQLite: GROUP BY one dimension (or none), one measure."""

    def __init__(self, view: dict, measures: dict):
        self.measures = measures
        self.dims = {d["name"]: sqlite_sql(d["expr"]) for d in view["dimensions"]}
        source = view["source"]
        if " " not in source.strip():
            source = f"SELECT * FROM {source}"
        joins = " ".join(
            f"LEFT JOIN {j['source'].split('.')[-1]} {j['name']} ON {j['on']}"
            for j in view["joins"]
        )
        self.rows = (
            f"FROM ({sqlite_sql(source).replace('cat.sch.', '')}) source {joins}"
        )
        self.db = database()

    def _base(self, by: list[str], measure: str, expr: str | None = None) -> dict:
        exprs = [self.dims[d] for d in by] or ["1"]
        sql = sqlite_sql(expr if expr is not None else self.measures[measure]["expr"])
        out = self.db.execute(
            f"SELECT {', '.join(exprs)}, {sql} {self.rows} GROUP BY {', '.join(exprs)}"
        )
        return {tuple(row[:-1]): row[-1] for row in out}

    def query(self, by: str | None, name: str) -> dict:
        """``{group: value}``; the group is the ``by`` value (``None`` for the grand total).

        A window as the warehouse reads it: over the measure's own expression, at a period the
        value a year before; without the order, at the group's last non-NULL period, and at NULL
        (a group whose rows all have no period) the group's own value at NULL."""
        measure = self.measures[name]
        groups = [by] if by else []
        if measure.get("window"):
            (spec,) = measure["window"]
            assert spec["offset"] == "-1 year" and spec["semiadditive"] == "last"
            order = spec["order"]
            if by == order:  # at one period: the value a year before; NULL reads itself
                base = self._base([order], name)
                return {
                    k[0]: base.get((year_before(k[0]),) if k[0] else k) for k in base
                }
            base = self._base([*groups, order], name)
            last: dict = {}
            for key in base:
                group, period = key[:-1], key[-1]
                last.setdefault(group, None)
                if period is not None and (last[group] is None or period > last[group]):
                    last[group] = period
            return {
                (group[0] if group else None): base.get(
                    (*group, year_before(period) if period else None)
                )
                for group, period in last.items()
            }
        guard = _GUARD.match(measure["expr"])
        if guard:
            expr, at_period, otherwise = guard.groups()
            one = sqlite_sql(f"MIN({expr}) = MAX({expr})")
            keys = [self.dims[by]] if by else ["1"]
            single = {
                (row[0] if by else None): row[1]
                for row in self.db.execute(
                    f"SELECT {keys[0]}, {one} {self.rows} GROUP BY {keys[0]}"
                )
            }
            first, second = self.query(by, at_period), self.query(by, otherwise)
            return {k: (first if single[k] else second).get(k) for k in single}
        return {(k[0] if by else None): v for k, v in self._base(groups, name).items()}


def test_without_calendar_rows_the_prior_year_by_company_is_the_one_power_bi_shows():
    view = View(*generate())
    assert view.query("company", "amount_py") == {
        "AT": 30.0,
        "DE": None,
        "FR": None,
        None: None,
    }
    assert view.query(None, "amount_py") == {None: 30.0}


def test_the_cause_a_window_over_unmatched_rows_reads_its_own_value_as_the_prior_year():
    view = View(*generate())
    # The window as it was, over every fact row: FR's rows have no calendar month, so FR's last
    # period is NULL, and the window at NULL is FR's own value; so is the empty month's.
    view.measures["amount_py"] = {
        **view.measures["amount_py"],
        "expr": "SUM(source.amount)",
    }
    assert view.query("company", "amount_py")["FR"] == 50.0
    assert view.query("day_month", "amount_py")[None] == 120.0
    assert view.query(None, "amount_py") == {None: 30.0}


def test_a_prior_year_counts_only_the_rows_the_calendar_matches():
    view, measures = generate()
    expr = measures["amount_py"]["expr"]
    assert "cal.day IS NOT NULL" in expr and "MEASURE(" not in expr
    query = View(view, measures)
    # Power BI: blank for a company whose rows are on no calendar date, and for the empty month.
    assert query.query("day_month", "amount_py")[None] is None
    assert query.query("day_month", "amount_py")["2024-03"] == 30.0
    # The current value is unchanged: Power BI counts the unmatched rows there.
    assert query.query("company", "amount")["FR"] == 50.0
    # With calendar rows too: both windows count only the matched rows.
    on = View(*generate(calendar_rows="calendar"))
    assert on.query("company", "amount_py")["FR"] is None
    assert on.query(None, "amount_py") == {None: 30.0}


def test_the_cause_the_calendar_window_alone_moves_the_empty_member_and_the_total():
    view = View(*generate(calendar_rows="calendar"))
    # The window ordered by the calendar, as the view had it: the calendar's rows move the last
    # month of the empty member and of the total to 2025-03; its year before holds company 9.
    by_company = view.query("company", "amount_py_calendar_rows")
    assert by_company[None] == 8.0
    assert by_company["AT"] == 30.0 and by_company["DE"] is None
    assert view.query(None, "amount_py_calendar_rows") == {None: 39.0}


def test_with_calendar_rows_no_value_grouped_by_company_changes():
    off = View(*generate())
    on = View(*generate(calendar_rows="calendar"))
    for name in ("amount", "amount_py"):
        assert on.query("company", name) == off.query("company", name), name
        assert on.query(None, name) == off.query(None, name), name
    # Power BI: blank for a company with no prior-year rows.
    assert on.query("company", "amount_py")["DE"] is None


def test_by_month_the_calendar_rows_still_show_the_prior_year_of_months_without_facts():
    on = View(*generate(calendar_rows="calendar"))
    by_month = on.query("day_month", "amount_py")
    assert by_month["2024-03"] == 30.0
    assert (
        by_month["2025-01"] == 11.0
    )  # no booking in 2025: Power BI shows the year before
    assert by_month["2025-03"] == 39.0
    off = View(*generate())
    assert "2025-01" not in off.query("day_month", "amount_py")


def test_the_measure_states_its_difference_and_a_measure_reading_it_carries_it():
    _, measures = generate(calendar_rows="calendar")
    text = "prior year: correct only when grouped by day_month and by no other time dimension"
    assert f"stated difference: {text}" in measures["amount_py"]["comment"]
    assert f"through [Amount PY]: {text}" in measures["amount_vs_py"]["comment"]
    # The helpers are the measure's own: a fact-row dimension orders the second.
    assert (
        measures["amount_py_fact_rows"]["window"][0]["order"] == "kasal_fact_day_month"
    )
    assert measures["amount_py_calendar_rows"]["window"][0]["order"] == "day_month"
