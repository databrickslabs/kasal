"""YAML scalar quoting, filter-prefix cleanup and dimension/join de-duplication."""

from src.services.tools.metric_view_utils.data_classes import (
    MetricViewSpec,
    TranslationResult,
)
from src.services.tools.metric_view_utils.yaml_emitter import (
    _clean_filter_prefixes,
    _yaml_needs_quoting,
    _yaml_scalar,
    _yaml_val,
    emit_yaml,
)


class TestYamlScalar:
    def test_empty(self):
        assert _yaml_scalar("") == "''"

    def test_plain(self):
        assert _yaml_scalar("hello") == "hello"

    def test_special_chars_quoted(self):
        result = _yaml_scalar("key: value")
        assert result.startswith('"') or result.startswith("'")

    def test_backtick_single_quoted(self):
        result = _yaml_scalar("`column`")
        assert result == "'`column`'"

    def test_multiline_block(self):
        result = _yaml_scalar("line1\nline2")
        assert result.startswith("|-")

    def test_double_quote_passthrough(self):
        """Double quotes alone don't trigger quoting — they're not in the special-char list."""
        result = _yaml_scalar('say "hello"')
        assert result == 'say "hello"'

    def test_colon_with_quotes_escaped(self):
        """A value with both colon and double quotes gets escaped properly."""
        result = _yaml_scalar('key: say "hello"')
        assert result.startswith('"')
        assert '\\"' in result


class TestYamlNeedsQuoting:
    def test_empty(self):
        assert _yaml_needs_quoting("") is True

    def test_plain(self):
        assert _yaml_needs_quoting("hello") is False

    def test_colon(self):
        assert _yaml_needs_quoting("key: val") is True

    def test_hash(self):
        assert _yaml_needs_quoting("# comment") is True

    def test_leading_space(self):
        assert _yaml_needs_quoting(" hello") is True

    def test_trailing_space(self):
        assert _yaml_needs_quoting("hello ") is True


class TestYamlVal:
    def test_safe_value(self):
        assert _yaml_val("hello") == "hello"

    def test_colon_quoted(self):
        result = _yaml_val("key: val")
        assert result.startswith('"')


class TestCleanFilterPrefixes:
    def test_strip_source_prefix(self):
        result = _clean_filter_prefixes(
            "SUM(x) FILTER (WHERE source.type = 'A')",
            fact_table_key="fact",
        )
        assert "type = 'A'" in result
        assert "source.type" not in result

    def test_strip_fact_table_prefix(self):
        result = _clean_filter_prefixes(
            "SUM(x) FILTER (WHERE fact.type = 'A')",
            fact_table_key="fact",
        )
        assert "type = 'A'" in result
        assert "fact.type" not in result

    def test_deduplicate_and_conditions(self):
        result = _clean_filter_prefixes(
            "SUM(x) FILTER (WHERE source.a = 1 AND source.a = 1)",
            fact_table_key="fact",
        )
        assert result.count("a = 1") == 1

    def test_no_filter_passthrough(self):
        expr = "SUM(source.val)"
        result = _clean_filter_prefixes(expr, fact_table_key="fact")
        assert result == expr


class TestDimensionAndJoinDedup:
    """P2: duplicate dimension/join names are invalid UCMV YAML — must be deduped."""

    def _spec(self, dims, joins):
        return MetricViewSpec(
            fact_table_key="fact_test",
            source_table="cat.sch.test_table",
            view_name="fact_test_uc_metric_view",
            comment="c",
            joins=joins,
            dimensions=dims,
            measures=[
                TranslationResult(
                    measure_name="m",
                    original_name="M",
                    sql_expr="SUM(source.x)",
                    is_translatable=True,
                    skip_reason="m",
                    dax_expression="SUM(T[x])",
                    confidence="high",
                    category="base",
                )
            ],
            untranslatable=[],
        )

    def test_duplicate_dimension_names_collapsed(self):
        # Use join-alias exprs (no source. prefix) so they survive the phantom
        # dimension validation and we test dedup specifically.
        dims = [
            {"name": "date", "expr": "dim_calendar.date", "comment": "Date"},
            {"name": "date", "expr": "dim_calendar_dummy.date", "comment": "Dup"},
            {"name": "date", "expr": "c_dim_calendar.date", "comment": "Dup2"},
            {"name": "market", "expr": "dim_geo.market", "comment": "Market"},
        ]
        spec = self._spec(dims, [])
        out = emit_yaml(spec)
        # 'date' emitted exactly once, market once
        assert out.count("  - name: date") == 1
        assert out.count("  - name: market") == 1
        # first occurrence wins
        assert "dim_calendar.date" in out
        assert "dim_calendar_dummy.date" not in out

    def test_duplicate_join_names_collapsed(self):
        joins = [
            {
                "name": "dim_plant",
                "source": "cat.sch.plant_a",
                "on": "source.p = dim_plant.p",
            },
            {
                "name": "dim_plant",
                "source": "cat.sch.plant_b",
                "on": "source.p = dim_plant.p",
            },
        ]
        spec = self._spec([{"name": "region", "expr": "source.region"}], joins)
        out = emit_yaml(spec)
        assert out.count("- name: dim_plant") == 1
        assert "cat.sch.plant_a" in out  # first wins


class TestDimMeasureNameCollision:
    """P7: a UCMV cannot have a dimension and a measure with the same name."""

    def test_colliding_dimension_dropped(self):
        spec = MetricViewSpec(
            fact_table_key="fact_x",
            source_table="cat.sch.t",
            view_name="fact_x_uc_metric_view",
            comment="c",
            joins=[],
            dimensions=[
                {
                    "name": "kbi_value",
                    "expr": "source.kbi_value",
                },  # collides with measure
                {"name": "region", "expr": "dim_geo.region"},  # keep
            ],
            measures=[
                TranslationResult(
                    measure_name="kbi_value",
                    original_name="KBI Value",
                    sql_expr="SUM(source.kbi_value)",
                    is_translatable=True,
                    skip_reason="kbi",
                    dax_expression="SUM(T[kbi_value])",
                    confidence="high",
                    category="base",
                )
            ],
            untranslatable=[],
        )
        out = emit_yaml(spec)
        # kbi_value appears once, as a measure (SUM), not as a bare dimension
        assert out.count("- name: kbi_value") == 1
        assert "SUM(source.kbi_value)" in out
        # region dimension survives
        assert "- name: region" in out
