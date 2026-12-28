"""process_table: the basic table, dimensions, overrides, period dims, source SQL and static filters."""

from unittest.mock import MagicMock, patch

from src.services.tools.metric_view_utils.data_classes import TranslationResult
from src.services.tools.metric_view_utils.dax_translator import DaxTranslator
from src.services.tools.metric_view_utils.table_processor import process_table

from .support import PROCESS_TABLE_CALLBACKS, make_context, make_table_info


class TestProcessTableBasic:
    def test_minimal_run(self):
        ti = make_table_info()
        ctx = make_context()
        spec = process_table("fact_test", ti, [], ctx, **PROCESS_TABLE_CALLBACKS)
        assert spec is not None
        assert len(spec.measures) >= 1  # at least the base SUM measure

    def test_with_dax_measures(self):
        ti = make_table_info()
        ctx = make_context()
        dax = [
            {
                "measure_name": "total",
                "dax_expression": "SUM(Sales[amount])",
                "original_name": "Total",
            }
        ]
        spec = process_table("fact_test", ti, dax, ctx, **PROCESS_TABLE_CALLBACKS)
        assert spec is not None

    def test_with_calculated_columns(self):
        ti = make_table_info(
            calculated_columns=[
                {"name": "fiscal_year", "expr": "DATE(fiscal_year, 1, 1)"}
            ],
            group_by_columns=["region"],
        )
        ctx = make_context()
        spec = process_table("fact_test", ti, [], ctx, **PROCESS_TABLE_CALLBACKS)
        # DATE( → MAKE_DATE( normalization
        dim_exprs = [d["expr"] for d in spec.dimensions]
        assert any("MAKE_DATE" in e for e in dim_exprs)

    def test_with_enrichment_joins(self):
        ti = make_table_info()
        ctx = make_context(
            enrichment_joins={
                "fact_test": [
                    {
                        "name": "dim_calendar",
                        "source": "cat.sch.calendar",
                        "join_on": "source.date_key = dim_calendar.date_key",
                        "dim_columns": ["year", "month"],
                    }
                ]
            }
        )
        spec = process_table("fact_test", ti, [], ctx, **PROCESS_TABLE_CALLBACKS)
        join_names = [j["name"] for j in spec.joins]
        assert "dim_calendar" in join_names

    def test_enrichment_join_with_dict_columns(self):
        ti = make_table_info()
        ctx = make_context(
            enrichment_joins={
                "fact_test": [
                    {
                        "name": "dim_cal",
                        "source": "cat.sch.cal",
                        "join_on": "source.date_key = dim_cal.date_key",
                        "dim_columns": [{"name": "year_label", "expr": "year_num"}],
                    }
                ]
            }
        )
        spec = process_table("fact_test", ti, [], ctx, **PROCESS_TABLE_CALLBACKS)
        dim_names = [d["name"] for d in spec.dimensions]
        assert "year_label" in dim_names

    def test_enrichment_join_already_detected(self):
        """When enrichment join alias already in detected joins, should skip."""
        jd = MagicMock()
        jd.detect.return_value = [
            {"name": "dim_calendar", "source": "x", "join_on": "a=b"}
        ]
        jd.detect_fact_joins.return_value = []
        jd.get_dim_dimensions.return_value = []
        ti = make_table_info()
        ctx = make_context(
            join_detector=jd,
            enrichment_joins={
                "fact_test": [
                    {
                        "name": "dim_calendar",
                        "source": "cat.sch.calendar",
                        "join_on": "x",
                        "dim_columns": [],
                    }
                ]
            },
        )
        spec = process_table("fact_test", ti, [], ctx, **PROCESS_TABLE_CALLBACKS)
        # Should only have one join with name dim_calendar
        join_names = [j["name"] for j in spec.joins]
        assert join_names.count("dim_calendar") == 1


class TestProcessTableDimensionExclusion:
    def test_excludes_dimensions(self):
        ti = make_table_info(group_by_columns=["region", "join_key"])
        ctx = make_context(dimension_exclusions={"fact_test": {"join_key"}})
        spec = process_table("fact_test", ti, [], ctx, **PROCESS_TABLE_CALLBACKS)
        dim_names = [d["name"] for d in spec.dimensions]
        assert "join_key" not in dim_names
        assert "region" in dim_names

    def test_no_exclusion_when_no_config(self):
        ti = make_table_info(group_by_columns=["region", "product_key"])
        ctx = make_context()
        spec = process_table("fact_test", ti, [], ctx, **PROCESS_TABLE_CALLBACKS)
        dim_names = [d["name"] for d in spec.dimensions]
        assert "region" in dim_names


class TestProcessTableDimensionNorm:
    def test_uppercase_dim_names_lowercased(self):
        ti = make_table_info(group_by_columns=["Region", "ProductKey"])
        ctx = make_context()
        spec = process_table("fact_test", ti, [], ctx, **PROCESS_TABLE_CALLBACKS)
        dim_names = [d["name"] for d in spec.dimensions]
        assert "region" in dim_names
        assert "productkey" in dim_names


class TestProcessTableManualOverrides:
    def test_manual_override_added(self):
        ti = make_table_info()
        ctx = make_context(
            config={
                "manual_overrides": {
                    "fact_test": [
                        {
                            "name": "manual_kpi",
                            "expr": "SUM(source.kpi_col)",
                            "comment": "Manual KPI",
                        }
                    ]
                }
            }
        )
        spec = process_table("fact_test", ti, [], ctx, **PROCESS_TABLE_CALLBACKS)
        names = [m.measure_name for m in spec.measures]
        assert "manual_kpi" in names

    def test_manual_override_removes_from_untranslatable(self):
        """Override for a measure that's in untranslatable list removes it from untranslatable."""
        ti = make_table_info()
        ctx = make_context(
            config={
                "manual_overrides": {
                    "fact_test": [
                        {
                            "name": "tricky_measure",
                            "expr": "SUM(source.x)",
                            "original_name": "Tricky",
                        }
                    ]
                }
            }
        )
        dax = [
            {
                "measure_name": "tricky_measure",
                "dax_expression": "SELECTEDVALUE(T[X])",
                "original_name": "Tricky",
            }
        ]
        spec = process_table("fact_test", ti, dax, ctx, **PROCESS_TABLE_CALLBACKS)
        names = [m.measure_name for m in spec.measures]
        assert "tricky_measure" in names

    def test_manual_override_skipped_when_already_translated(self):
        ti = make_table_info(
            aggregate_columns=[{"name": "amount", "source_col": "amount"}]
        )
        ctx = make_context(
            config={
                "manual_overrides": {
                    "fact_test": [{"name": "amount", "expr": "SUM(source.new_amount)"}]
                }
            }
        )
        spec = process_table("fact_test", ti, [], ctx, **PROCESS_TABLE_CALLBACKS)
        # 'amount' comes from base_measures — override should be skipped
        amount_measures = [m for m in spec.measures if m.measure_name == "amount"]
        assert len(amount_measures) == 1


class TestProcessTablePeriodDim:
    def test_period_dim_priority_override(self):
        """Lines 256-264 — window.order uses priority dim from config."""
        ti = make_table_info(group_by_columns=["fiscper", "product_key"])
        ctx = make_context(
            config={"period_dim_priority": ["fiscper", "fiscal_year_period"]}
        )
        dax = [
            {
                "measure_name": "py",
                "original_name": "PY",
                "dax_expression": 'CALCULATE(SUMX(FILTER(Sales, Sales[Type]="A"), Sales[Amount]), SAMEPERIODLASTYEAR(Calendar[Date]))',
            }
        ]
        spec = process_table("fact_test", ti, dax, ctx, **PROCESS_TABLE_CALLBACKS)
        # window measures should have order = 'fiscper'
        window_measures = [m for m in spec.measures if m.window_spec]
        for wm in window_measures:
            assert wm.window_spec.get("order") == "fiscper"

    def test_int_period_dims_drops_window(self):
        """Lines 267-280 — INT period dim drops window measures."""
        ti = make_table_info(group_by_columns=["fiscper", "product_key"])
        ctx = make_context(
            config={
                "period_dim_priority": ["fiscper"],
                "int_period_dims": ["fiscper"],
            }
        )
        dax = [
            {
                "measure_name": "py",
                "original_name": "PY",
                "dax_expression": 'CALCULATE(SUMX(FILTER(Sales, Sales[Type]="A"), Sales[Amount]), SAMEPERIODLASTYEAR(Calendar[Date]))',
            }
        ]
        spec = process_table("fact_test", ti, dax, ctx, **PROCESS_TABLE_CALLBACKS)
        # Window measures should be untranslatable
        untranslatable_reasons = [m.skip_reason for m in spec.untranslatable]
        assert any("INT period" in r for r in untranslatable_reasons)


class TestProcessTableSourceSQL:
    def test_raw_transpiled_sql_used_when_no_scan(self):
        """Lines 753-769 — raw_transpiled_sql with AS + SELECT."""
        raw_sql = (
            "SELECT * AS\nSELECT region, SUM(amount) FROM raw.sales GROUP BY region"
        )
        ti = make_table_info(raw_transpiled_sql=raw_sql)
        ctx = make_context()
        spec = process_table("fact_test", ti, [], ctx, **PROCESS_TABLE_CALLBACKS)
        assert spec is not None

    def test_raw_transpiled_sql_as_select_inline(self):
        """Lines 758-768 — AS SELECT pattern."""
        raw_sql = "VIEW fact_test AS SELECT region, amount FROM raw.sales"
        ti = make_table_info(raw_transpiled_sql=raw_sql)
        ctx = make_context()
        spec = process_table("fact_test", ti, [], ctx, **PROCESS_TABLE_CALLBACKS)
        assert spec is not None


class TestProcessTableStaticFilters:
    def test_valid_filter_passes(self):
        ti = make_table_info(
            group_by_columns=["region", "status"],
            full_sql="SELECT region, status, SUM(amount) AS amount FROM raw.t GROUP BY region, status",
            static_filters=["source.status = 1"],
        )
        ctx = make_context()
        spec = process_table("fact_test", ti, [], ctx, **PROCESS_TABLE_CALLBACKS)
        # No filter warnings for valid filter
        assert spec is not None

    def test_cte_artifact_column_dropped(self):
        """Lines 725-727 — row_num column in filter → dropped with warning."""
        ti = make_table_info(
            static_filters=["row_num = 1"],
        )
        filter_warnings = []
        ctx = make_context(filter_warnings=filter_warnings)
        process_table("fact_test", ti, [], ctx, **PROCESS_TABLE_CALLBACKS)
        assert any("CTE artifact" in w for w in ctx.filter_warnings)

    def test_unknown_source_column_dropped(self):
        """Lines 729-733 — unknown source.col in filter → dropped with warning."""
        ti = make_table_info(
            group_by_columns=["region"],
            static_filters=["source.unknown_col = 1"],
        )
        filter_warnings = []
        ctx = make_context(filter_warnings=filter_warnings)
        process_table("fact_test", ti, [], ctx, **PROCESS_TABLE_CALLBACKS)
        assert any("unknown column" in w for w in ctx.filter_warnings)


class TestProcessTableDimSourceTablesFallback:
    def test_auto_add_join_uses_dim_source_tables(self):
        """Lines 590-593 — dim_source_tables fallback for auto-add join source."""
        ti = make_table_info(dim_source_tables={"dim_product": "cat.sch.dim_product"})
        jd = MagicMock()
        jd.detect.return_value = []
        jd.detect_fact_joins.return_value = []
        jd.get_dim_dimensions.return_value = []
        ctx = make_context(
            join_detector=jd,
            config={
                "join_key_map": {
                    "product": {
                        "alias": "dim_product",
                        "join_key": "product_key",
                        "dim_key": "product_key",
                        "dim_columns": [],
                    }
                },
                "switch_decompositions": {
                    "fact_test": [
                        {"name": "prod_rev", "raw_expr": "SUM(dim_product.rev)"}
                    ]
                },
            },
        )
        spec = process_table("fact_test", ti, [], ctx, **PROCESS_TABLE_CALLBACKS)
        join_names = [j["name"] for j in spec.joins]
        assert "dim_product" in join_names

    def test_auto_add_join_uses_source_table_from_config(self):
        """Lines 607-608 — source_table from join_key_map config."""
        ti = make_table_info()
        jd = MagicMock()
        jd.detect.return_value = []
        jd.detect_fact_joins.return_value = []
        jd.get_dim_dimensions.return_value = []
        ctx = make_context(
            join_detector=jd,
            config={
                "join_key_map": {
                    "static_dim": {
                        "alias": "static_alias",
                        "join_key": "id",
                        "dim_key": "id",
                        "source_table": "cat.sch.static_dim",
                        "dim_columns": [{"name": "label", "expr": "label"}],
                    }
                },
                "switch_decompositions": {
                    "fact_test": [
                        {"name": "static_metric", "raw_expr": "SUM(static_alias.val)"}
                    ]
                },
            },
        )
        spec = process_table("fact_test", ti, [], ctx, **PROCESS_TABLE_CALLBACKS)
        join_names = [j["name"] for j in spec.joins]
        assert "static_alias" in join_names


class TestProcessTableWindowOrderOverride:
    def test_window_order_overridden_when_date_key(self):
        """Lines 262-264 — window.order = 'date_key' overridden to period_dim."""

        class MockTranslator(DaxTranslator):
            def translate(self, measure, table_key, trivial_only=False):
                return TranslationResult(
                    measure_name="py_revenue",
                    original_name="PY Revenue",
                    sql_expr="SUM(source.revenue)",
                    is_translatable=True,
                    skip_reason="",
                    dax_expression="",
                    confidence="high",
                    category="single_table",
                    window_spec={
                        "order": "date_key",
                        "range": "trailing 12 month",
                        "semiadditive": "last",
                    },
                )

        ti = make_table_info(group_by_columns=["cal_date", "product_key"])
        jd = MagicMock()
        jd.detect.return_value = []
        jd.detect_fact_joins.return_value = []
        jd.get_dim_dimensions.return_value = []
        ctx2 = make_context(
            translator=MockTranslator(),
            join_detector=jd,
            config={
                "period_dim_priority": ["cal_date", "fiscper"],
            },
        )
        dax = [
            {
                "measure_name": "py_revenue",
                "original_name": "PY Revenue",
                "dax_expression": "SPLY()",
            }
        ]
        spec = process_table("fact_test", ti, dax, ctx2, **PROCESS_TABLE_CALLBACKS)
        # Check window.order was overridden to cal_date
        window_measures = [m for m in spec.measures if m.window_spec]
        for wm in window_measures:
            assert wm.window_spec.get("order") == "cal_date"


class TestProcessTableUnionArmLoss:
    def test_union_arm_loss_fallback(self):
        """Lines 804-809 — UNION arm loss during fold falls back to unfolded."""
        scan_info = MagicMock()
        scan_info.native_sql = (
            "SELECT region, SUM(a) AS a FROM r.t1 GROUP BY region\n"
            "UNION ALL\n"
            "SELECT region, SUM(a) AS a FROM r.t2 GROUP BY region"
        )
        scan_info.m_steps = []
        scan_info.pbi_columns = {}
        scan_info.storage_mode = "DirectQuery"

        ti = make_table_info()
        # Patch fold to return single-arm SQL (simulating arm loss)
        from src.services.tools.metric_view_utils.m_transform_folder import (
            MTransformFolder,
        )

        with patch.object(
            MTransformFolder,
            "fold",
            return_value="SELECT region, SUM(a) AS a FROM r.t1 GROUP BY region",
        ):
            ctx = make_context(scan_data={"fact_test": scan_info})
            spec = process_table("fact_test", ti, [], ctx, **PROCESS_TABLE_CALLBACKS)
        assert spec is not None


class TestReferencedByPopulation:
    """process_table populates TranslationResult.referenced_by from config
    ['measure_usage'] (global) with a local-graph fallback when absent."""

    def test_from_config_measure_usage(self):
        ti = make_table_info()
        ctx = make_context(config={"measure_usage": {"Total": 5}})
        dax = [
            {
                "measure_name": "total",
                "dax_expression": "SUM(Sales[amount])",
                "original_name": "Total",
            }
        ]
        spec = process_table("fact_test", ti, dax, ctx, **PROCESS_TABLE_CALLBACKS)
        by_name = {m.original_name: m for m in spec.measures}
        assert "Total" in by_name
        assert by_name["Total"].referenced_by == 5

    def test_local_fallback_when_config_absent(self):
        # No measure_usage in config → local graph over this table's measures.
        # 'Base' is referenced by 'Derived' → Base.referenced_by == 1.
        ti = make_table_info()
        ctx = make_context(config={})
        dax = [
            {
                "measure_name": "base",
                "dax_expression": "SUM(Sales[amount])",
                "original_name": "Base",
            },
            {
                "measure_name": "derived",
                "dax_expression": "[Base] * 2",
                "original_name": "Derived",
            },
        ]
        spec = process_table("fact_test", ti, dax, ctx, **PROCESS_TABLE_CALLBACKS)
        by_name = {m.original_name: m for m in (spec.measures + spec.untranslatable)}
        assert by_name["Base"].referenced_by == 1


class TestPromotedConverterEmitterSurvival:
    """Regression guard for the alias risk: a promoted SUMX-filter measure must
    survive process_table -> emit_yaml without being dropped by the emitter's
    undeclared-alias gate, and its FILTER clause must normalize to source.<col>
    (not a raw DAX table alias like sales.<col>)."""

    def test_sumx_filter_survives_and_uses_source_alias(self):
        # table_key matches the DAX table name (Sales) — mirrors a real run where
        # mquery maps the DAX table to the fact source, so a FILTER over the
        # fact's OWN column resolves to source.<col> (not a raw sales.<col> alias
        # that the emitter's undeclared-alias gate would drop).
        from src.services.tools.metric_view_utils.yaml_emitter import emit_yaml

        ti = make_table_info(
            source_table="cat.sch.sales",
            aggregate_columns=[{"name": "amount", "source_col": "amount"}],
            group_by_columns=["region"],
        )
        ti.table_name = "Sales"
        ctx = make_context()
        dax = [
            {
                "measure_name": "eu_amt",
                "original_name": "EU Amt",
                "dax_expression": 'SUMX(FILTER(Sales, Sales[region]="EU"), Sales[amount])',
            }
        ]
        spec = process_table("Sales", ti, dax, ctx, **PROCESS_TABLE_CALLBACKS)
        yaml = emit_yaml(spec)
        # Survives emission (not dropped) and uses source. — no raw table alias.
        assert "eu_amt" in yaml
        assert "sales." not in yaml.lower().replace("cat.sch.", "")


class TestCommonExclusionLifting:
    """PROP-5: recurring DAX exclusion predicates on source cols lift to view filter."""

    def _D(self, ms, cols):
        from src.services.tools.metric_view_utils.table_processor import (
            _detect_common_exclusions,
        )

        return _detect_common_exclusions(ms, cols)

    def test_shared_not_equal_lifted(self):
        ms = [
            {"dax_expression": 'DIVIDE(SUMX(f,f[a]),FILTER(f,f[comp_code]<>"0307"))'},
            {"dax_expression": 'DIVIDE(SUMX(f,f[b]),FILTER(f,f[comp_code]<>"0307"))'},
            {"dax_expression": "SUM(f[c])"},
        ]
        assert self._D(ms, {"comp_code", "a", "b", "c"}) == [
            "source.comp_code <> '0307'"
        ]

    def test_shared_not_in_lifted(self):
        ms = [
            {
                "dax_expression": 'CALCULATE(SUM(f[x]), NOT f[comp_code] IN {"0403","0550","0307"})'
            },
            {
                "dax_expression": 'CALCULATE(SUM(f[y]), NOT f[comp_code] IN {"0403","0550","0307"})'
            },
        ]
        out = self._D(ms, {"comp_code", "x", "y"})
        assert out == ["source.comp_code NOT IN ('0403', '0550', '0307')"]

    def test_dim_column_not_lifted(self):
        # column absent from source cols -> never lifted (avoids wrong filter)
        ms = [
            {"dax_expression": 'FILTER(f,f[company_code]<>"0307")'},
            {"dax_expression": 'FILTER(f,f[company_code]<>"0307")'},
        ]
        assert self._D(ms, {"a", "b"}) == []

    def test_one_off_not_lifted(self):
        ms = [
            {"dax_expression": 'SUMX(f,f[a]) FILTER(f,f[comp_code]<>"0307")'},
            {"dax_expression": "SUM(f[b])"},
            {"dax_expression": "SUM(f[c])"},
        ]
        assert self._D(ms, {"comp_code", "a", "b", "c"}) == []
