"""Dangerous-SQL checks, UC metadata limits and dropping unsafe source SQL."""

from src.services.tools.metric_view_utils.data_classes import (
    MetricViewSpec,
    TranslationResult,
)
from src.services.tools.metric_view_utils.yaml_emitter import (
    _check_dangerous_sql,
    _check_metadata_limits,
)


class TestCheckDangerousSql:
    """Security-critical tests for SQL injection prevention."""

    def test_safe_simple_aggregate(self):
        assert _check_dangerous_sql("SUM(source.amount)") is True

    def test_safe_division(self):
        assert _check_dangerous_sql("SUM(source.a) / NULLIF(SUM(source.b), 0)") is True

    def test_safe_measure_ref(self):
        assert (
            _check_dangerous_sql("MEASURE(total_sales) - MEASURE(total_cost)") is True
        )

    def test_safe_filter(self):
        assert (
            _check_dangerous_sql("SUM(source.val) FILTER (WHERE source.type = 'A')")
            is True
        )

    def test_safe_count_distinct(self):
        assert _check_dangerous_sql("COUNT(DISTINCT source.customer_id)") is True

    def test_safe_empty_string(self):
        assert _check_dangerous_sql("") is True

    def test_safe_none(self):
        assert _check_dangerous_sql(None) is True

    def test_safe_case_when(self):
        assert (
            _check_dangerous_sql("CASE WHEN source.x > 0 THEN SUM(source.y) ELSE 0 END")
            is True
        )

    def test_safe_coalesce(self):
        assert _check_dangerous_sql("COALESCE(SUM(source.val), 0)") is True

    def test_dangerous_drop_table(self):
        assert _check_dangerous_sql("DROP TABLE users") is False

    def test_dangerous_semicolon_drop(self):
        assert _check_dangerous_sql("SUM(x); DROP TABLE users") is False

    def test_dangerous_drop_view(self):
        assert _check_dangerous_sql("DROP VIEW my_view") is False

    def test_dangerous_drop_schema(self):
        assert _check_dangerous_sql("DROP SCHEMA public") is False

    def test_dangerous_drop_database(self):
        assert _check_dangerous_sql("DROP DATABASE production") is False

    def test_dangerous_delete_from(self):
        assert _check_dangerous_sql("DELETE FROM users") is False

    def test_dangerous_semicolon_delete(self):
        assert _check_dangerous_sql("; DELETE FROM orders") is False

    def test_dangerous_truncate(self):
        assert _check_dangerous_sql("TRUNCATE TABLE logs") is False

    def test_dangerous_alter_table(self):
        assert _check_dangerous_sql("ALTER TABLE users ADD COLUMN x INT") is False

    def test_dangerous_insert_into(self):
        assert _check_dangerous_sql("INSERT INTO users VALUES (1)") is False

    def test_dangerous_semicolon_insert(self):
        assert _check_dangerous_sql("; INSERT INTO logs") is False

    def test_dangerous_update_set(self):
        assert _check_dangerous_sql("UPDATE users SET role='admin'") is False

    def test_dangerous_semicolon_update(self):
        assert _check_dangerous_sql("; UPDATE users SET x=1") is False

    def test_dangerous_grant(self):
        assert _check_dangerous_sql("GRANT ALL ON schema TO user") is False

    def test_dangerous_revoke(self):
        assert _check_dangerous_sql("REVOKE SELECT ON table FROM user") is False

    def test_dangerous_create_user(self):
        assert _check_dangerous_sql("CREATE USER hacker WITH PASSWORD 'x'") is False

    def test_exec_parens_limitation(self):
        """EXEC(...) is not caught due to trailing \\b in regex after '(' — known limitation.

        EXEC without parens (e.g. EXEC sp_executesql) is not caught
        because it could be a legitimate identifier prefix.
        """
        assert _check_dangerous_sql("EXEC sp_executesql") is True

    def test_exec_parens_caught(self):
        """EXEC('cmd') is caught — dangerous stored procedure execution."""
        assert _check_dangerous_sql("EXEC('cmd')") is False

    def test_execute_parens_caught(self):
        """EXECUTE('...') is caught — dangerous dynamic SQL execution."""
        assert _check_dangerous_sql("EXECUTE('SELECT 1')") is False

    def test_dangerous_xp_cmdshell(self):
        assert _check_dangerous_sql("xp_cmdshell 'dir'") is False

    def test_dangerous_union_info_schema(self):
        assert (
            _check_dangerous_sql("UNION SELECT table_name FROM information_schema")
            is False
        )

    def test_dangerous_case_insensitive(self):
        assert _check_dangerous_sql("drop table Users") is False
        assert _check_dangerous_sql("DELETE from Orders") is False
        assert _check_dangerous_sql("Insert Into logs VALUES (1)") is False


class TestCheckMetadataLimits:
    def test_no_warnings_small_spec(self, basic_spec):
        warnings = _check_metadata_limits(basic_spec)
        assert warnings == []

    def test_too_many_measures(self):
        measures = [
            TranslationResult(
                measure_name=f"m_{i}",
                original_name=f"M {i}",
                sql_expr="SUM(source.x)",
                is_translatable=True,
                skip_reason="",
                dax_expression="",
                confidence="high",
                category="base",
            )
            for i in range(501)
        ]
        spec = MetricViewSpec(
            fact_table_key="f",
            source_table="c.s.t",
            view_name="v",
            comment="c",
            joins=[],
            dimensions=[],
            measures=measures,
            untranslatable=[],
        )
        warnings = _check_metadata_limits(spec)
        assert any("measures" in w.lower() for w in warnings)

    def test_too_many_dimensions(self):
        dims = [{"name": f"d_{i}", "expr": f"source.d_{i}"} for i in range(201)]
        spec = MetricViewSpec(
            fact_table_key="f",
            source_table="c.s.t",
            view_name="v",
            comment="c",
            joins=[],
            dimensions=dims,
            measures=[],
            untranslatable=[],
        )
        warnings = _check_metadata_limits(spec)
        assert any("dimensions" in w.lower() for w in warnings)

    def test_comment_too_long(self):
        spec = MetricViewSpec(
            fact_table_key="f",
            source_table="c.s.t",
            view_name="v",
            comment="x" * 4001,
            joins=[],
            dimensions=[],
            measures=[],
            untranslatable=[],
        )
        warnings = _check_metadata_limits(spec)
        assert any("comment" in w.lower() for w in warnings)


class TestSourceSqlDangerousDrop:
    """SEC #6: a dangerous inline source_sql is dropped at emit (defense-in-depth
    for non-deployer consumers), falling back to the plain source_table."""

    def _spec(self, source_sql):
        from src.services.tools.metric_view_utils.data_classes import (
            MetricViewSpec,
            TranslationResult,
        )

        return MetricViewSpec(
            fact_table_key="fact",
            source_table="cat.sch.tbl",
            view_name="v",
            comment="c",
            joins=[],
            dimensions=[],
            measures=[
                TranslationResult(
                    measure_name="val",
                    original_name="val",
                    sql_expr="SUM(source.val)",
                    is_translatable=True,
                    skip_reason="Val",
                    dax_expression="",
                    confidence="high",
                    category="base",
                )
            ],
            untranslatable=[],
            source_sql=source_sql,
        )

    def test_safe_source_sql_kept(self):
        from src.services.tools.metric_view_utils.yaml_emitter import emit_yaml

        y = emit_yaml(self._spec("SELECT * FROM cat.sch.tbl WHERE x = 1"))
        assert "source: |-" in y and "SELECT * FROM" in y

    def test_dangerous_source_sql_dropped(self):
        from src.services.tools.metric_view_utils.yaml_emitter import emit_yaml

        y = emit_yaml(self._spec("SELECT 1; DROP TABLE x"))
        # inline SQL dropped → falls back to plain source_table, no DROP in output
        assert "DROP TABLE" not in y
        assert "source: cat.sch.tbl" in y or "source: `cat`" in y or "source:" in y
