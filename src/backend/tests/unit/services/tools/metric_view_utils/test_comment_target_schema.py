"""A metric view's comment names the catalog and schema it is written to.

The line was built from the fact's SOURCE table: a live run's views (written to
``david_test_metrics.kasal_e2e_20261215``) said ``Target catalog/schema:
david_test_metrics.udm_datamart_fm``, the schema of a table the model reads. It is now the
target of the emit."""

import yaml

from src.services.tools.metric_view_utils.config_target import with_target_line
from src.services.tools.metric_view_utils.mquery_parser import MQueryParser
from src.services.tools.metric_view_utils.pipeline import MetricViewPipeline


def test_the_target_line_is_replaced():
    comment = (
        "X — UC Metric View (X)\n\nSource: t\nTarget catalog/schema: a.b\n\n1 base"
    )
    assert with_target_line(comment, "cat", "sch") == (
        "X — UC Metric View (X)\n\nSource: t\nTarget catalog/schema: cat.sch\n\n1 base"
    )


def test_a_comment_without_the_line_is_unchanged():
    assert with_target_line("no line here", "cat", "sch") == "no line here"


MQUERY = [
    {
        "table_name": "Fact_Sales",
        "transpiled_sql": "SELECT region, SUM(amount) AS amount FROM prod.raw_sales.sales "
        "GROUP BY region",
        "validation_passed": "Yes",
    }
]


def test_the_emitted_view_names_the_emit_target_not_the_source_schema():
    pipeline = MetricViewPipeline(
        mapping=[],
        mquery_tables=MQueryParser().parse_json(MQUERY),
        config={},
    )
    pipeline.run()
    out = pipeline.emit_all_yaml(catalog="tgt", schema="ucmv")
    comment = yaml.safe_load(out["Fact_Sales"])["comment"]
    assert "Target catalog/schema: tgt.ucmv" in comment
    assert "raw_sales" not in comment.split("Target catalog/schema:")[1].splitlines()[0]
