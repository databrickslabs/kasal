"""Measures over several facts placed on their main fact as approximations (``cross_fact_parts``).

Made-up models only. The generated source and measure SQL are run in SQLite (window functions,
LEFT JOIN, COALESCE) so the values are checked, not only the text: the grand total and the total of
a query grouped by the shared key, the fan-out of the main fact's rows, and the refusals.
"""

import sqlite3

import pytest

from src.services.tools.metric_view_utils import approximations, cross_fact_parts
from src.services.tools.metric_view_utils.data_classes import MetricViewSpec, TableInfo
from src.services.tools.metric_view_utils.dax_translator import DaxTranslator
from src.services.tools.metric_view_utils.multi_fact_builder import REASON_KEY

REASON = "multi-fact view: the facts it reads share no conformed dimension"


def _join(name, source, keys):
    """A dimension join of a fact on ``keys`` (fact column = dimension column)."""
    on = " AND ".join(f"source.{k} = {name}.{k}" for k in keys)
    return {"name": name, "source": source, "join_on": on}


def _fact(key, joins, columns, sql):
    spec = MetricViewSpec(
        fact_table_key=key,
        source_table=f"main.made_up.{key.lower()}",
        view_name=f"{key.lower()}_view",
        comment="",
        joins=joins,
        dimensions=[],
        measures=[],
        untranslatable=[],
    )
    spec.source_sql = sql
    info = TableInfo(
        table_name=key,
        source_table=spec.source_table,
        aggregate_columns=[{"name": c, "source_col": c} for c in columns],
        group_by_columns=[k for j in joins for k in _keys(j)],
        calculated_columns=[],
        is_fact=True,
        full_sql="",
    )
    return spec, info


def _keys(join):
    return [part.split(".")[1].split(" ")[0] for part in join["join_on"].split(" AND ")]


def _triangle():
    """Orders (store, product), Shipments (store, calendar), Stock (product, calendar): every two
    share a dimension, and no dimension is shared by all three."""
    orders, oi = _fact(
        "Orders",
        [
            _join("store", "main.made_up.store", ["store_id"]),
            _join("product", "main.made_up.product", ["product_id"]),
        ],
        ["qty", "amount"],
        "SELECT store_id, product_id, qty, amount FROM orders",
    )
    ship, si = _fact(
        "Shipments",
        [
            _join("store", "main.made_up.store", ["store_id"]),
            _join("calendar", "main.made_up.calendar", ["ship_date"]),
        ],
        ["shipped_qty"],
        "SELECT store_id, ship_date, shipped_qty FROM shipments",
    )
    stock, ti = _fact(
        "Stock",
        [
            _join("product", "main.made_up.product", ["product_id"]),
            _join("calendar", "main.made_up.calendar", ["snapshot_date"]),
        ],
        ["on_hand"],
        "SELECT product_id, snapshot_date, on_hand FROM stock",
    )
    specs = {"Orders": orders, "Shipments": ship, "Stock": stock}
    infos = {"Orders": oi, "Shipments": si, "Stock": ti}
    return specs, infos


def _row(name, dax, main):
    return {
        "measure_name": name.lower().replace(" ", "_"),
        "original_name": name,
        "dax_expression": dax,
        "proposed_allocation": main,
        REASON_KEY: REASON,
    }


def _place(specs, infos, rows, config=None):
    limitations: dict = {}
    translator = DaxTranslator(config={})
    translator.set_model_relationships([])
    changed = cross_fact_parts.place(
        rows,
        specs,
        infos,
        translator,
        {"approximations": "label"} if config is None else config,
        limitations,
    )
    return changed, limitations


def _placed(spec, name):
    return next((m for m in spec.measures if m.original_name == name), None)


ORDERS = [("S1", "P1", 2, 0), ("S1", "P2", 3, 0), ("S2", "P1", 5, 0)]
SHIPMENTS = [("S1", "D1", 10), ("S1", "D2", 1), ("S2", "D1", 4), ("S3", "D1", 7)]
STOCK = [("P1", "D1", 100), ("P2", "D1", 50), ("P3", "D1", 9)]


def _database():
    db = sqlite3.connect(":memory:")
    db.execute(
        "CREATE TABLE orders (store_id TEXT, product_id TEXT, qty INT, amount INT)"
    )
    db.executemany("INSERT INTO orders VALUES (?,?,?,?)", ORDERS)
    db.execute(
        "CREATE TABLE shipments (store_id TEXT, ship_date TEXT, shipped_qty INT)"
    )
    db.executemany("INSERT INTO shipments VALUES (?,?,?)", SHIPMENTS)
    db.execute("CREATE TABLE stock (product_id TEXT, snapshot_date TEXT, on_hand INT)")
    db.executemany("INSERT INTO stock VALUES (?,?,?)", STOCK)
    return db


def _run(db, spec, measure_sql, group=None):
    """The view's value of a measure: its source query, aggregated as a metric view would."""
    source = f"({spec.source_sql}) AS source"
    if group:
        cols = ", ".join(f"source.{g}" for g in group)
        sql = f"SELECT {cols}, {measure_sql} FROM {source} GROUP BY {cols} ORDER BY {cols}"
    else:
        sql = f"SELECT {measure_sql} FROM {source}"
    return db.execute(sql).fetchall()


def test_three_facts_pairwise_shared_is_placed_on_main_fact_with_label():
    specs, infos = _triangle()
    rows = [
        _row(
            "Stock Balance Gap",
            "SUM(Orders[qty]) - SUM(Shipments[shipped_qty]) + SUM(Stock[on_hand])",
            "Orders",
        )
    ]
    changed, limitations = _place(specs, infos, rows)

    assert changed == ["Orders"]
    measure = _placed(specs["Orders"], "Stock Balance Gap")
    assert measure is not None and measure.sql_expr
    assert measure.approximation.startswith(
        "the part from Shipments is joined on store_id, the part from Stock is joined on product_id"
    )
    assert "equal to Power BI at the grand total;" in measure.approximation
    assert "grouped by" not in measure.approximation.split(";")[0]
    assert approximations.listing(specs)["by_source"] == {"cross_fact": 1}
    assert limitations["cross_fact_parts"][0]["facts"] == ["Shipments", "Stock"]


def test_source_joins_one_row_per_key_and_keeps_the_fact_rows():
    specs, infos = _triangle()
    _place(
        specs,
        infos,
        [
            _row(
                "Stock Balance Gap",
                "SUM(Orders[qty]) - SUM(Shipments[shipped_qty]) + SUM(Stock[on_hand])",
                "Orders",
            )
        ],
    )
    spec = specs["Orders"]
    db = _database()
    rows = db.execute(f"SELECT COUNT(*) FROM ({spec.source_sql})").fetchone()[0]
    assert rows == len(ORDERS)  # no fan-out: one row per order row, parts are columns
    assert "LEFT JOIN" in spec.source_sql and "ROW_NUMBER() OVER" in spec.source_sql
    assert all(
        c in spec.derived_source_columns
        for c in ("_kasal_part_shipments_shipped_qty", "_kasal_part_stock_on_hand")
    )


def test_grand_total_is_the_sum_of_each_part_once_and_excludes_keys_main_does_not_have():
    specs, infos = _triangle()
    _place(
        specs,
        infos,
        [
            _row(
                "Stock Balance Gap",
                "SUM(Orders[qty]) - SUM(Shipments[shipped_qty]) + SUM(Stock[on_hand])",
                "Orders",
            )
        ],
    )
    spec = specs["Orders"]
    measure = _placed(spec, "Stock Balance Gap")
    db = _database()
    # Orders qty 10; shipments of the stores Orders has (S1 11, S2 4), S3 is not Orders' key;
    # stock of the products Orders has (P1 100, P2 50), P3 is not.
    assert _run(db, spec, measure.sql_expr) == [(10 - 15 + 150,)]


def test_grouped_by_the_one_shared_key_equals_each_group():
    specs, infos = _triangle()
    rows = [
        _row(
            "Orders Less Shipped",
            "SUM(Orders[qty]) - SUM(Shipments[shipped_qty])",
            "Orders",
        )
    ]
    _place(specs, infos, rows)
    spec = specs["Orders"]
    measure = _placed(spec, "Orders Less Shipped")
    assert "grouped by store_id alone" in measure.approximation
    db = _database()
    # S1: orders 5, shipments 11; S2: orders 5, shipments 4.
    assert _run(db, spec, measure.sql_expr, group=["store_id"]) == [
        ("S1", 5 - 11),
        ("S2", 5 - 4),
    ]
    assert _run(db, spec, measure.sql_expr) == [(10 - 15,)]


def test_a_grouping_other_than_the_keys_still_sums_to_the_total():
    specs, infos = _triangle()
    _place(
        specs,
        infos,
        [
            _row(
                "Stock Balance Gap",
                "SUM(Orders[qty]) - SUM(Shipments[shipped_qty]) + SUM(Stock[on_hand])",
                "Orders",
            )
        ],
    )
    spec = specs["Orders"]
    measure = _placed(spec, "Stock Balance Gap")
    db = _database()
    by_product = _run(db, spec, measure.sql_expr, group=["product_id"])
    total = _run(db, spec, measure.sql_expr)[0][0]
    # Only the sum over the groups is Power BI's; a group holds the parts whose first row it has.
    assert sum(v for _, v in by_product) == total


def test_a_filter_on_another_column_can_remove_a_key_part():
    specs, infos = _triangle()
    _place(
        specs,
        infos,
        [
            _row(
                "Orders Less Shipped",
                "SUM(Orders[qty]) - SUM(Shipments[shipped_qty])",
                "Orders",
            )
        ],
    )
    spec = specs["Orders"]
    measure = _placed(spec, "Orders Less Shipped")
    db = _database()
    # Filter to the product P2: the store S1's part was on its first row (product P1), which the
    # filter removes, so the part is lost with it. The label names this difference.
    filtered = f"SELECT {measure.sql_expr} FROM ({spec.source_sql}) AS source WHERE source.product_id = 'P2'"
    value = db.execute(filtered).fetchone()[0]
    assert value == 3  # the P2 order only; S1's shipments (11) are not in it
    assert "removes a key's first row" in measure.approximation


def test_the_part_is_refused_without_a_shared_key():
    specs, infos = _triangle()
    specs["Stock"].joins = [
        _join("calendar", "main.made_up.calendar", ["snapshot_date"])
    ]
    rows = [_row("Stock Gap", "SUM(Orders[qty]) + SUM(Stock[on_hand])", "Orders")]
    changed, _ = _place(specs, infos, rows)
    assert changed == []
    assert "shares no join key with Orders" in rows[0][REASON_KEY]


def test_an_aggregate_other_than_sum_of_the_other_fact_is_refused():
    specs, infos = _triangle()
    rows = [
        _row(
            "Average Shipped",
            "AVERAGE(Orders[qty]) + AVERAGE(Shipments[shipped_qty])",
            "Orders",
        )
    ]
    changed, _ = _place(specs, infos, rows)
    assert changed == []
    assert "other than as a SUM of one of its columns" in rows[0][REASON_KEY]


def test_a_measure_reference_to_a_plain_sum_is_expanded():
    specs, infos = _triangle()
    rows = [
        _row("Shipped Qty", "SUM(Shipments[shipped_qty])", "Shipments"),
        _row("Orders Less Shipped", "SUM(Orders[qty]) - [Shipped Qty]", "Orders"),
    ]
    changed, _ = _place(specs, infos, rows)
    assert changed == ["Orders"]
    assert _placed(specs["Orders"], "Orders Less Shipped").sql_expr


def test_the_pass_is_off_with_approximations_off_and_for_the_refused_scope():
    for config in (
        {"approximations": "off"},
        {"approximations": "label", "approximation_scope": "refused"},
    ):
        specs, infos = _triangle()
        rows = [
            _row(
                "Orders Less Shipped",
                "SUM(Orders[qty]) - SUM(Shipments[shipped_qty])",
                "Orders",
            )
        ]
        changed, limitations = _place(specs, infos, rows, config)
        assert changed == []
        assert "cross_fact_parts" not in limitations
        assert _placed(specs["Orders"], "Orders Less Shipped") is None
        assert rows[0][REASON_KEY] == REASON


def test_the_label_names_only_the_grand_total_when_the_parts_have_different_keys():
    specs, infos = _triangle()
    _place(
        specs,
        infos,
        [
            _row(
                "Stock Balance Gap",
                "SUM(Orders[qty]) - SUM(Shipments[shipped_qty]) + SUM(Stock[on_hand])",
                "Orders",
            )
        ],
    )
    text = _placed(specs["Orders"], "Stock Balance Gap").approximation
    assert "at the grand total; in another grouping" in text


@pytest.mark.parametrize(
    "dax, parts",
    [
        ("SUM(a[x]) - SUM(b[y])", ["SUM(a[x])", "SUM(b[y])"]),
        (
            "SUM(a[x]) + SUM('T 1'[y]) - SUM(c[z])",
            ["SUM(a[x])", "SUM('T 1'[y])", "SUM(c[z])"],
        ),
        ("DIVIDE(SUM(a[x]), SUM(b[y])) + 1", ["DIVIDE(SUM(a[x]), SUM(b[y]))", "1"]),
    ],
)
def test_top_level_terms_split_at_plus_and_minus_outside_brackets(dax, parts):
    assert [term for _, term in cross_fact_parts._terms(dax)] == parts


def test_a_leading_sign_is_not_split():
    assert cross_fact_parts._terms("-SUM(a[x]) + SUM(b[y])") is None


# --- multi_fact_views off, a measure homed on no table, many facts -------------------------------

OFF = {"approximations": "label", "multi_fact_views": "off"}


def _bare(name, dax):
    """A measure the planner did not refuse (multi_fact_views off): no reason, no home."""
    return {
        "measure_name": name.lower().replace(" ", "_"),
        "original_name": name,
        "dax_expression": dax,
        "proposed_allocation": "__unassigned__",
    }


def _star(others):
    """Sales (store, product; qty, amount) and ``others`` facts F00.. each joined to store only."""
    sales, si = _fact(
        "Sales",
        [
            _join("store", "main.made_up.store", ["store_id"]),
            _join("product", "main.made_up.product", ["product_id"]),
        ],
        ["qty", "amount"],
        "SELECT store_id, product_id, qty, amount FROM sales",
    )
    specs, infos = {"Sales": sales}, {"Sales": si}
    for i in range(others):
        key = f"F{i:02d}"
        spec, info = _fact(
            key,
            [_join("store", "main.made_up.store", ["store_id"])],
            [f"v{i:02d}"],
            f"SELECT store_id, v{i:02d} FROM f{i:02d}",
        )
        specs[key], infos[key] = spec, info
    return specs, infos


def _star_database(others):
    db = sqlite3.connect(":memory:")
    db.execute(
        "CREATE TABLE sales (store_id TEXT, product_id TEXT, qty INT, amount INT)"
    )
    db.executemany(
        "INSERT INTO sales VALUES (?,?,?,?)",
        [("S1", "P1", 2, 1), ("S1", "P2", 3, 1), ("S2", "P1", 5, 1)],
    )
    for i in range(others):
        db.execute(f"CREATE TABLE f{i:02d} (store_id TEXT, v{i:02d} INT)")
        # Two rows for S1 (pre-aggregated per key), one for S2, one for S3 (not a key of Sales).
        db.executemany(
            f"INSERT INTO f{i:02d} VALUES (?,?)",
            [("S1", i + 1), ("S1", 1), ("S2", 10), ("S3", 100)],
        )
    return db


def test_six_facts_homed_on_no_table_are_placed_with_views_off_and_summed_in_sqlite():
    others = 5
    specs, infos = _star(others)
    dax = "SUM(Sales[qty]) + SUM(Sales[amount]) + " + " + ".join(
        f"SUM(F{i:02d}[v{i:02d}])" for i in range(others)
    )
    rows = [_bare("Grand Gap", dax)]
    changed, limitations = _place(specs, infos, rows, OFF)

    assert changed == ["Sales"]
    assert REASON_KEY not in rows[0]
    spec = specs["Sales"]
    measure = _placed(spec, "Grand Gap")
    assert measure is not None and measure.sql_expr
    # Every other fact and its key is named, once each.
    for i in range(others):
        assert f"the part from F{i:02d} is joined on store_id" in measure.approximation
    assert measure.approximation.count("the part from ") == others
    assert limitations["cross_fact_parts"][0]["facts"] == [
        f"F{i:02d}" for i in range(others)
    ]
    assert spec.source_sql.count("LEFT JOIN") == others

    db = _star_database(others)
    assert db.execute(f"SELECT COUNT(*) FROM ({spec.source_sql})").fetchone()[0] == 3
    # Sales 10 (qty) + 3 (amount); each fact's part is its S1 sum (i + 1 + 1) and its S2 row (10).
    expected = 13 + sum((i + 2) + 10 for i in range(others))
    assert _run(db, spec, measure.sql_expr) == [(expected,)]


def test_the_main_fact_is_the_one_read_most():
    specs, infos = _triangle()
    rows = [
        _bare(
            "Shipped Twice",
            "SUM(Shipments[shipped_qty]) + SUM(Shipments[shipped_qty]) + SUM(Orders[qty])",
        )
    ]
    changed, _ = _place(specs, infos, rows, OFF)
    assert changed == ["Shipments"]
    assert _placed(specs["Shipments"], "Shipped Twice") is not None
    assert _placed(specs["Orders"], "Shipped Twice") is None


def test_a_tie_on_reads_goes_to_the_fact_sharing_keys_with_most_others():
    # Returns shares store with Sales only; Stock shares product with Sales only; Sales shares
    # with both. Each is read once, so Sales (sharing with two) wins over Returns (first by name).
    specs, infos = _star(0)
    returns, ri = _fact(
        "Returns",
        [_join("store", "main.made_up.store", ["store_id"])],
        ["returned"],
        "SELECT store_id, returned FROM returns",
    )
    stock, ti = _fact(
        "Stock",
        [_join("product", "main.made_up.product", ["product_id"])],
        ["on_hand"],
        "SELECT product_id, on_hand FROM stock",
    )
    specs.update(Returns=returns, Stock=stock)
    infos.update(Returns=ri, Stock=ti)
    rows = [
        _bare(
            "Returns Less Stock",
            "SUM(Returns[returned]) + SUM(Sales[qty]) + SUM(Stock[on_hand])",
        )
    ]
    changed, _ = _place(specs, infos, rows, OFF)
    assert changed == ["Sales"]
    measure = _placed(specs["Sales"], "Returns Less Stock")
    assert "the part from Returns is joined on store_id" in measure.approximation
    assert "the part from Stock is joined on product_id" in measure.approximation


def test_a_tie_on_reads_and_sharing_goes_to_the_name():
    specs, infos = _triangle()
    rows = [
        _bare(
            "Three Way",
            "SUM(Shipments[shipped_qty]) + SUM(Orders[qty]) + SUM(Stock[on_hand])",
        )
    ]
    changed, _ = _place(specs, infos, rows, OFF)
    assert changed == ["Orders"]


def test_reads_count_the_facts_of_referenced_measures_once_each():
    by_name = {
        "Shipped Once": {
            "original_name": "Shipped Once",
            "dax_expression": "SUM(Shipments[shipped_qty])",
        },
        "Shipped Also": {
            "original_name": "Shipped Also",
            "dax_expression": "SUM(Shipments[shipped_qty]) * 2",
        },
    }
    fact_keys = {"Shipments", "Orders"}
    counts = cross_fact_parts._reads(
        "[Shipped Once] + [Shipped Also] + SUM(Orders[qty]) + [Shipped Once]",
        by_name,
        fact_keys,
    )
    # Shipments: one read in each of the two measures; the second [Shipped Once] is not counted again.
    assert counts == {"Shipments": 2, "Orders": 1}


def test_sixteen_other_facts_are_placed_and_seventeen_are_refused():
    # Sales is read twice, so it is the main fact whatever the sharing of the others.
    specs, infos = _star(16)
    dax = "SUM(Sales[qty]) + SUM(Sales[amount]) + " + " + ".join(
        f"SUM(F{i:02d}[v{i:02d}])" for i in range(16)
    )
    changed, _ = _place(specs, infos, [_bare("Sixteen", dax)], OFF)
    assert changed == ["Sales"]

    specs, infos = _star(17)
    dax = "SUM(Sales[qty]) + SUM(Sales[amount]) + " + " + ".join(
        f"SUM(F{i:02d}[v{i:02d}])" for i in range(17)
    )
    rows = [_bare("Seventeen", dax)]
    changed, _ = _place(specs, infos, rows, OFF)
    assert changed == []
    assert "takes at most 16 parts" in rows[0][REASON_KEY]
    assert "not placed as an approximation" in rows[0][REASON_KEY]


def test_a_selector_wrapper_over_facts_stays_refused():
    specs, infos = _triangle()
    rows = [
        _bare(
            "Picked",
            "SWITCH(SELECTEDVALUE(Pick[Index]), 1, SUM(Orders[qty]) - SUM(Shipments[shipped_qty]), "
            "2, SUM(Stock[on_hand]) + SUM(Orders[qty]))",
        )
    ]
    changed, _ = _place(specs, infos, rows, OFF)
    assert changed == []
    assert _placed(specs["Orders"], "Picked") is None
    assert "not placed as an approximation" in rows[0][REASON_KEY]
