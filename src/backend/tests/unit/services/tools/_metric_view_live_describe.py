"""What a Databricks SQL warehouse really answers about a metric view.

Captured on 2026-12-07 from a serverless SQL warehouse, through the SQL Statement API,
for one view on ``samples.tpch.orders``. Each ``*_DOCUMENT`` is the JSON document that
``DESCRIBE TABLE EXTENDED <view> AS JSON`` returned as the single cell of its result.

Changed after capture, and nothing else: the catalog and schema names, the owner, the
pipeline id and the host of the refresh link are placeholders, and
``view_creation_spark_configuration`` keeps 3 of its 193 session settings (the others
are settings of the warehouse session and say nothing about the view).

``YAML`` is the text Kasal deployed, in the form the generator writes. The warehouse did
not hand that text back: compare it with ``DEPLOYED_DOCUMENT["view_text"]``.
"""

import json

#: The YAML handed to the deployer (version quoted, a block comment, section comments).
YAML = """version: '1.1'

source: samples.tpch.orders

comment: |-
  Orders of the TPC-H sample, for a live test of the deployer.

# ─── Dimensions ─────────────────────────────────────────────

dimensions:
  - name: order_status
    expr: source.o_orderstatus
    comment: Status of the order
  - name: order_priority
    expr: source.o_orderpriority
  - name: order_year
    expr: YEAR(source.o_orderdate)

# ─── Measures ───────────────────────────────────────────────

measures:
  - name: total_price
    expr: SUM(source.o_totalprice)
    comment: Sum of the order totals
  - name: order_count
    expr: COUNT(1)
"""

#: After the deployer created the view from ``YAML``.
DEPLOYED_DOCUMENT = {
    "table_name": "orders",
    "catalog_name": "test_catalog",
    "namespace": ["test_schema"],
    "schema_name": "test_schema",
    "columns": [
        {
            "name": "order_status",
            "type": {"name": "string", "collation": "UTF8_BINARY"},
            "nullable": True,
            "comment": "Status of the order",
        },
        {
            "name": "order_priority",
            "type": {"name": "string", "collation": "UTF8_BINARY"},
            "nullable": True,
        },
        {"name": "order_year", "type": {"name": "int"}, "nullable": True},
        {
            "name": "total_price",
            "type": {"name": "decimal", "precision": 28, "scale": 2},
            "nullable": True,
            "comment": "Sum of the order totals",
            "is_measure": True,
        },
        {
            "name": "order_count",
            "type": {"name": "bigint"},
            "nullable": False,
            "is_measure": True,
        },
    ],
    "owner": "owner@example.com",
    "created_time": "2026-12-07T15:59:47Z",
    "last_access": "UNKNOWN",
    "created_by": "Spark ",
    "type": "METRIC_VIEW",
    "comment": "Orders of the TPC-H sample, for a live test of the deployer.",
    "view_text": "version: 1.1\n"
    "\n"
    "source: samples.tpch.orders\n"
    "\n"
    'comment: "Orders of the TPC-H sample, for a live test of the deployer."\n'
    "\n"
    "dimensions:\n"
    "  - name: order_status\n"
    "    expr: source.o_orderstatus\n"
    "    comment: Status of the order\n"
    "\n"
    "  - name: order_priority\n"
    "    expr: source.o_orderpriority\n"
    "\n"
    "  - name: order_year\n"
    "    expr: YEAR(source.o_orderdate)\n"
    "\n"
    "measures:\n"
    "  - name: total_price\n"
    "    expr: SUM(source.o_totalprice)\n"
    "    comment: Sum of the order totals\n"
    "\n"
    "  - name: order_count\n"
    "    expr: COUNT(1)",
    "language": "YAML",
    "table_properties": {
        "metric_view.from.name": "samples.tpch.orders",
        "metric_view.from.type": "ASSET",
        "metric_view.materialization.enabled": "false",
    },
    "view_creation_spark_configuration": {
        "spark.sql.ansi.enabled": "false",
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.sources.default": "delta",
    },
    "collation": "UTF8_BINARY",
}

#: After ``ALTER VIEW ... AS $$ ... $$`` from outside Kasal added the dimensions
#: ``order_month`` and ``clerk``.
ALTERED_DOCUMENT = {
    "table_name": "orders",
    "catalog_name": "test_catalog",
    "namespace": ["test_schema"],
    "schema_name": "test_schema",
    "columns": [
        {
            "name": "order_status",
            "type": {"name": "string", "collation": "UTF8_BINARY"},
            "nullable": True,
            "comment": "Status of the order",
        },
        {
            "name": "order_priority",
            "type": {"name": "string", "collation": "UTF8_BINARY"},
            "nullable": True,
        },
        {"name": "order_year", "type": {"name": "int"}, "nullable": True},
        {
            "name": "order_month",
            "type": {"name": "int"},
            "nullable": True,
            "comment": "Month of the order: 1-12",
        },
        {
            "name": "clerk",
            "type": {"name": "string", "collation": "UTF8_BINARY"},
            "nullable": True,
            "metadata": {"display_name": "Clerk"},
        },
        {
            "name": "total_price",
            "type": {"name": "decimal", "precision": 28, "scale": 2},
            "nullable": True,
            "comment": "Sum of the order totals",
            "is_measure": True,
        },
        {
            "name": "order_count",
            "type": {"name": "bigint"},
            "nullable": False,
            "is_measure": True,
        },
    ],
    "owner": "owner@example.com",
    "created_time": "2026-12-07T15:31:29Z",
    "last_access": "UNKNOWN",
    "created_by": "Spark ",
    "type": "METRIC_VIEW",
    "comment": "Orders of the TPC-H sample, for a live test of the deployer.",
    "view_text": "version: 1.1\n"
    "\n"
    "source: samples.tpch.orders\n"
    "\n"
    'comment: "Orders of the TPC-H sample, for a live test of the deployer."\n'
    "\n"
    "dimensions:\n"
    "  - name: order_status\n"
    "    expr: source.o_orderstatus\n"
    "    comment: Status of the order\n"
    "\n"
    "  - name: order_priority\n"
    "    expr: source.o_orderpriority\n"
    "\n"
    "  - name: order_year\n"
    "    expr: YEAR(source.o_orderdate)\n"
    "\n"
    "  - name: order_month\n"
    "    expr: MONTH(source.o_orderdate)\n"
    '    comment: "Month of the order: 1-12"\n'
    "\n"
    "  - name: clerk\n"
    "    expr: source.o_clerk\n"
    "    display_name: Clerk\n"
    "\n"
    "measures:\n"
    "  - name: total_price\n"
    "    expr: SUM(source.o_totalprice)\n"
    "    comment: Sum of the order totals\n"
    "\n"
    "  - name: order_count\n"
    "    expr: COUNT(1)",
    "language": "YAML",
    "table_properties": {
        "metric_view.from.name": "samples.tpch.orders",
        "metric_view.from.type": "ASSET",
        "metric_view.materialization.enabled": "false",
    },
    "view_creation_spark_configuration": {
        "spark.sql.ansi.enabled": "false",
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.sources.default": "delta",
    },
    "collation": "UTF8_BINARY",
}

#: After an ``ALTER VIEW`` from outside that added the same two dimensions and a
#: ``materialization`` block. It was sent as ``schedule: every 6 hours``.
MATERIALIZED_DOCUMENT = {
    "table_name": "orders",
    "catalog_name": "test_catalog",
    "namespace": ["test_schema"],
    "schema_name": "test_schema",
    "columns": [
        {
            "name": "order_status",
            "type": {"name": "string", "collation": "UTF8_BINARY"},
            "nullable": True,
            "comment": "Status of the order",
        },
        {
            "name": "order_priority",
            "type": {"name": "string", "collation": "UTF8_BINARY"},
            "nullable": True,
        },
        {"name": "order_year", "type": {"name": "int"}, "nullable": True},
        {
            "name": "order_month",
            "type": {"name": "int"},
            "nullable": True,
            "comment": "Month of the order: 1-12",
        },
        {
            "name": "clerk",
            "type": {"name": "string", "collation": "UTF8_BINARY"},
            "nullable": True,
            "metadata": {"display_name": "Clerk"},
        },
        {
            "name": "total_price",
            "type": {"name": "decimal", "precision": 28, "scale": 2},
            "nullable": True,
            "comment": "Sum of the order totals",
            "is_measure": True,
        },
        {
            "name": "order_count",
            "type": {"name": "bigint"},
            "nullable": False,
            "is_measure": True,
        },
    ],
    "owner": "owner@example.com",
    "created_time": "2026-12-07T15:47:19Z",
    "last_access": "UNKNOWN",
    "created_by": "Spark ",
    "type": "METRIC_VIEW",
    "comment": "Orders of the TPC-H sample, for a live test of the deployer.",
    "view_text": "version: 1.1\n"
    "\n"
    "source: samples.tpch.orders\n"
    "\n"
    'comment: "Orders of the TPC-H sample, for a live test of the deployer."\n'
    "\n"
    "dimensions:\n"
    "  - name: order_status\n"
    "    expr: source.o_orderstatus\n"
    "    comment: Status of the order\n"
    "\n"
    "  - name: order_priority\n"
    "    expr: source.o_orderpriority\n"
    "\n"
    "  - name: order_year\n"
    "    expr: YEAR(source.o_orderdate)\n"
    "\n"
    "  - name: order_month\n"
    "    expr: MONTH(source.o_orderdate)\n"
    '    comment: "Month of the order: 1-12"\n'
    "\n"
    "  - name: clerk\n"
    "    expr: source.o_clerk\n"
    "    display_name: Clerk\n"
    "\n"
    "measures:\n"
    "  - name: total_price\n"
    "    expr: SUM(source.o_totalprice)\n"
    "    comment: Sum of the order totals\n"
    "\n"
    "  - name: order_count\n"
    "    expr: COUNT(1)\n"
    "\n"
    "materialization:\n"
    "  schedule: EVERY 6 HOURS\n"
    "  mode: relaxed\n"
    "  materialized_views:\n"
    "    - name: baseline\n"
    "      type: unaggregated",
    "language": "YAML",
    "table_properties": {
        "metric_view.from.name": "samples.tpch.orders",
        "metric_view.from.type": "ASSET",
        "metric_view.materialization.enabled": "true",
        "metric_view.materialization.mode": "relaxed",
        "metric_view.materialization.pipelineUuid": "00000000-0000-0000-0000-000000000000",
        "metric_view.materialization.schedule": '{"type":"periodic","interval":6,"unit":"HOURS"}',
        "metric_view.materialization.sqlConfig.spark.databricks.sqlgateway.thriftServer.queryTimeout.enabled": "true",
        "metric_view.materialization.sqlConfig.spark.databricks.sqlgateway.thriftServer.queryTimeout.maxTimeout": "172800",
        "metric_view.materialization.sqlConfig.spark.sql.thriftServer.queryTimeout": "10800",
        "spark.internal.materialized_view.last_update.end_time": "2026-12-07T15:52:33Z",
    },
    "view_creation_spark_configuration": {
        "spark.sql.ansi.enabled": "false",
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.sources.default": "delta",
    },
    "refresh_information": {
        "last_refreshed_at": "2026-12-07T15:52:33Z",
        "latest_refresh_status": "Succeeded",
        "latest_refresh_link": "https://example.com/#joblist/pipelines/00000000-0000-0000-0000-000000000000/updates/00000000-0000-0000-0000-000000000000",
        "refresh_schedule": "EVERY 6 HOURS",
    },
    "collation": "UTF8_BINARY",
}

#: The error of a DESCRIBE on a view that does not exist (a first deploy).
MISSING_VIEW_ERROR = (
    "[TABLE_OR_VIEW_NOT_FOUND] The table or view `test_catalog`.`test_schema`.`orders` "
    "cannot be found. Verify the spelling and correctness of the schema and catalog.\n"
    "Search path: [`system`.`session`, `system`.`builtin`, `system`.`ai`, "
    "`main`.`default`].\nIf you did not qualify the name with a schema, verify the "
    "current_schema() output, or qualify the name with the correct schema and catalog.\n"
    "To tolerate the error on drop use DROP VIEW IF EXISTS or DROP TABLE IF EXISTS. "
    "SQLSTATE: 42P01; line 1 pos 24"
)

#: The error of a CREATE OR REPLACE whose kept dimension reads a column the new source
#: does not have.
UNRESOLVED_COLUMN_ERROR = (
    "[UNRESOLVED_COLUMN.WITH_SUGGESTION] A column, variable, or function parameter with "
    "name `source`.`o_clerk` cannot be resolved. Did you mean one of the following? "
    "[`source`.`o_orderdate`, `source`.`o_totalprice`, `source`.`o_orderstatus`, "
    "`source`.`o_orderpriority`]. SQLSTATE: 42703; line 1 pos 0"
)

#: The error of a definition with two names that differ only in case.
DUPLICATE_NAME_ERROR = (
    "[METRIC_VIEW_INVALID_VIEW_DEFINITION] The metric view definition is invalid. "
    "Reason: Measure and dimension names must be unique. Duplicate names: order_status. "
    "SQLSTATE: 42K0E"
)


def describe_result(document: dict) -> dict:
    """The deployer's result of a successful DESCRIBE that returned ``document``."""
    cell = json.dumps(document, separators=(",", ":"))
    return {
        "success": True,
        "state": "SUCCEEDED",
        "data": {"result": {"data_array": [[cell]]}},
    }


def failed(message: str) -> dict:
    """The deployer's result of a statement the warehouse refused."""
    return {"success": False, "state": "FAILED", "error": message}
