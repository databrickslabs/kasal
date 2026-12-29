"""Fixtures shared by the YAML emitter tests."""

import pytest

from src.services.tools.metric_view_utils.data_classes import (
    MetricViewSpec,
    TranslationResult,
)


@pytest.fixture
def basic_spec():
    return MetricViewSpec(
        fact_table_key="fact_test",
        source_table="catalog.schema.test_table",
        view_name="fact_test_uc_metric_view",
        comment="Test metric view",
        joins=[],
        dimensions=[{"name": "region", "expr": "source.region", "comment": "Region"}],
        measures=[
            TranslationResult(
                measure_name="total_sales",
                original_name="Total Sales",
                sql_expr="SUM(source.sales)",
                is_translatable=True,
                skip_reason="Total sales",
                dax_expression="SUM(Sales[Amount])",
                confidence="high",
                category="base",
            )
        ],
        untranslatable=[],
    )
