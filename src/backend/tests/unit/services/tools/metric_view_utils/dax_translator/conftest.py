"""The translators the DaxTranslator helper suites run against."""

from __future__ import annotations

import pytest

from src.services.tools.metric_view_utils.dax_translator import DaxTranslator


@pytest.fixture
def translator():
    return DaxTranslator()


@pytest.fixture
def translator_with_config():
    cfg = {
        "filter_sets": {"CWC_FILTER": ["A", "B"], "MY_SET": ["X", "Y"]},
        "column_overrides": {"Sales.Amount": "amount_usd"},
        "fact_join_map": {
            "Budget": {
                "alias": "budget_fact",
                "column_map": {"Value": "budget_value"},
                "implicit_filters": ["{alias}.is_active = 1"],
                "filter_columns": {"Status": "status_code"},
            }
        },
        "measure_resolutions": {
            "Revenue": {"base_expr": "SUM(source.revenue)", "base_filters": []},
            "Cost": {
                "base_expr": "SUM(source.cost)",
                "base_filters": ["source.cost > 0"],
            },
        },
        "dim_alias_map": {"Calendar": "cal", "Fiscal": "fiscal_dim"},
        "cwc_filter_column": "cost_category",
    }
    return DaxTranslator(config=cfg)
