"""emit_yaml output, comment fitting, and how untranslatable measures are categorised."""

from src.services.tools.metric_view_utils.data_classes import (
    MetricViewSpec,
    TranslationResult,
)
from src.services.tools.metric_view_utils.yaml_emitter import (
    _UC_MAX_COMMENT_LENGTH,
    _fit_comment,
    emit_yaml,
)


def test_fit_comment_truncates_over_the_uc_limit():
    long = "line\n" * 3000  # ~15000 chars, well over 4000
    out = _fit_comment(long)
    assert len(out) <= _UC_MAX_COMMENT_LENGTH
    assert "truncated" in out


def test_fit_comment_leaves_short_comment_untouched():
    assert _fit_comment("short comment") == "short comment"
    assert _fit_comment("") == ""


class TestEmitYaml:
    def test_basic_output(self, basic_spec):
        yaml = emit_yaml(basic_spec)
        assert "version: '1.1'" in yaml
        assert "source: catalog.schema.test_table" in yaml
        assert "measures:" in yaml
        assert "total_sales" in yaml
        assert "SUM(source.sales)" in yaml
        # Note: 'region' dimension gets dropped by phantom detection
        # (it doesn't appear in any measure expression) — correct behavior

    def test_with_joins(self):
        spec = MetricViewSpec(
            fact_table_key="fact",
            source_table="cat.sch.tbl",
            view_name="test_view",
            comment="Test",
            joins=[
                {
                    "name": "dim_geo",
                    "source": "cat.sch.dim",
                    "join_on": "source.key = dim_geo.key",
                }
            ],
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
        )
        yaml = emit_yaml(spec)
        assert "joins:" in yaml
        assert "dim_geo" in yaml

    def test_with_source_sql(self):
        spec = MetricViewSpec(
            fact_table_key="fact",
            source_table="cat.sch.tbl",
            view_name="test_view",
            comment="Test",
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
            source_sql="SELECT * FROM cat.sch.tbl WHERE x = 1",
        )
        yaml = emit_yaml(spec)
        assert "source: |-" in yaml
        assert "SELECT * FROM" in yaml

    def test_empty_measures_returns_empty(self):
        spec = MetricViewSpec(
            fact_table_key="fact",
            source_table="cat.sch.tbl",
            view_name="test_view",
            comment="Test",
            joins=[],
            dimensions=[],
            measures=[],
            untranslatable=[],
        )
        yaml = emit_yaml(spec)
        assert yaml == ""

    def test_dangerous_sql_blocked(self):
        """Measures with dangerous SQL are removed from output (emit_yaml deep-copies)."""
        spec = MetricViewSpec(
            fact_table_key="fact",
            source_table="cat.sch.tbl",
            view_name="test_view",
            comment="Test",
            joins=[],
            dimensions=[],
            measures=[
                TranslationResult(
                    measure_name="safe_val",
                    original_name="Safe Val",
                    sql_expr="SUM(source.val)",
                    is_translatable=True,
                    skip_reason="",
                    dax_expression="",
                    confidence="high",
                    category="base",
                ),
                TranslationResult(
                    measure_name="evil",
                    original_name="Evil",
                    sql_expr="SUM(source.val); DROP TABLE users",
                    is_translatable=True,
                    skip_reason="",
                    dax_expression="",
                    confidence="high",
                    category="base",
                ),
            ],
            untranslatable=[],
        )
        yaml = emit_yaml(spec)
        assert "safe_val" in yaml
        # The dangerous measure appears only in the not-emitted comments section
        assert "Not emitted as measures" in yaml
        assert "Evil" in yaml

    def test_dax_measures_emitted(self):
        """DAX-translated measures appear in a separate section."""
        spec = MetricViewSpec(
            fact_table_key="fact",
            source_table="cat.sch.tbl",
            view_name="test_view",
            comment="Test",
            joins=[],
            dimensions=[],
            measures=[
                TranslationResult(
                    measure_name="base_val",
                    original_name="Base Val",
                    sql_expr="SUM(source.val)",
                    is_translatable=True,
                    skip_reason="",
                    dax_expression="",
                    confidence="high",
                    category="base",
                ),
                TranslationResult(
                    measure_name="dax_ratio",
                    original_name="DAX Ratio",
                    sql_expr="MEASURE(base_val) / NULLIF(SUM(source.val), 0)",
                    is_translatable=True,
                    skip_reason="",
                    dax_expression="DIVIDE(...)",
                    confidence="medium",
                    category="single_table",
                ),
            ],
            untranslatable=[],
        )
        yaml = emit_yaml(spec)
        assert "base_val" in yaml
        assert "dax_ratio" in yaml
        assert "DAX-Translated" in yaml

    def test_switch_measures_emitted(self):
        """SWITCH-decomposed measures appear in their own section."""
        spec = MetricViewSpec(
            fact_table_key="fact",
            source_table="cat.sch.tbl",
            view_name="test_view",
            comment="Test",
            joins=[],
            dimensions=[],
            measures=[
                TranslationResult(
                    measure_name="base_val",
                    original_name="Base Val",
                    sql_expr="SUM(source.val)",
                    is_translatable=True,
                    skip_reason="",
                    dax_expression="",
                    confidence="high",
                    category="base",
                ),
                TranslationResult(
                    measure_name="sw_branch",
                    original_name="SW Branch",
                    sql_expr="SUM(source.val) FILTER (WHERE source.type = 'A')",
                    is_translatable=True,
                    skip_reason="SWITCH branch: type=A",
                    dax_expression="",
                    confidence="high",
                    category="switch_decomposition",
                ),
            ],
            untranslatable=[],
        )
        yaml = emit_yaml(spec)
        assert "sw_branch" in yaml
        assert "SWITCH-Decomposed" in yaml

    def test_source_filter_emitted(self):
        """source_filter appears as filter: key in YAML."""
        spec = MetricViewSpec(
            fact_table_key="fact",
            source_table="cat.sch.tbl",
            view_name="test_view",
            comment="Test",
            joins=[],
            dimensions=[],
            measures=[
                TranslationResult(
                    measure_name="val",
                    original_name="Val",
                    sql_expr="SUM(source.val)",
                    is_translatable=True,
                    skip_reason="",
                    dax_expression="",
                    confidence="high",
                    category="base",
                ),
            ],
            untranslatable=[],
            source_filter="source.active = 1",
        )
        yaml = emit_yaml(spec)
        assert "filter:" in yaml

    def test_untranslatable_listed_as_comments(self):
        """Untranslatable measures appear as YAML comments."""
        spec = MetricViewSpec(
            fact_table_key="fact",
            source_table="cat.sch.tbl",
            view_name="test_view",
            comment="Test",
            joins=[],
            dimensions=[],
            measures=[
                TranslationResult(
                    measure_name="val",
                    original_name="Val",
                    sql_expr="SUM(source.val)",
                    is_translatable=True,
                    skip_reason="",
                    dax_expression="",
                    confidence="high",
                    category="base",
                ),
            ],
            untranslatable=[
                TranslationResult(
                    measure_name="complex",
                    original_name="Complex Measure",
                    sql_expr=None,
                    is_translatable=False,
                    skip_reason="Cross-table reference unsupported",
                    dax_expression="CALCULATE(...)",
                    confidence="none",
                    category="cross_table",
                ),
            ],
        )
        yaml = emit_yaml(spec)
        assert "Not emitted as measures" in yaml
        assert "Complex Measure" in yaml
        # The full original DAX is preserved in the comment block so a reviewer
        # can hand-translate without re-opening the PBIX.
        assert "DAX:" in yaml
        assert "CALCULATE(...)" in yaml

    def test_untranslatable_preserves_multiline_dax_as_valid_yaml(self):
        """Multi-line DAX is emitted as one comment line each, keeping the YAML
        parseable (a raw newline in a comment would otherwise break it)."""
        import yaml as _yaml

        multiline_dax = (
            'IF([Same Month Flag]="N",\n   MONTH(source.a),\n   MONTH(source.b))'
        )
        spec = MetricViewSpec(
            fact_table_key="fact",
            source_table="cat.sch.tbl",
            view_name="test_view",
            comment="Test",
            joins=[],
            dimensions=[],
            measures=[
                TranslationResult(
                    measure_name="val",
                    original_name="Val",
                    sql_expr="SUM(source.val)",
                    is_translatable=True,
                    skip_reason="",
                    dax_expression="",
                    confidence="high",
                    category="base",
                ),
            ],
            untranslatable=[
                TranslationResult(
                    measure_name="cur_yr",
                    original_name="Cur Yr",
                    sql_expr=None,
                    is_translatable=False,
                    skip_reason="complex",
                    dax_expression=multiline_dax,
                    confidence="none",
                    category="cross_table",
                ),
            ],
        )
        yaml_out = emit_yaml(spec)
        # Every DAX line is present as its own comment line
        assert "MONTH(source.a)," in yaml_out
        assert "MONTH(source.b))" in yaml_out
        # And the document still parses (no bare newline leaked out of a comment)
        assert _yaml.safe_load(yaml_out) is not None


class TestUntranslatableCategorization:
    """Not-emitted measures are grouped by a clear human category + why (PROP #19)."""

    def _emit(self, untranslatable):
        spec = MetricViewSpec(
            fact_table_key="f",
            source_table="c.s.t",
            view_name="v",
            comment="c",
            joins=[],
            dimensions=[],
            measures=[
                TranslationResult(
                    measure_name="base",
                    original_name="base",
                    sql_expr="SUM(source.x)",
                    is_translatable=True,
                    skip_reason="",
                    dax_expression="",
                    confidence="high",
                    category="base",
                )
            ],
            untranslatable=untranslatable,
        )
        return emit_yaml(spec)

    def _u(self, name, dax, reason="no matching pattern"):
        return TranslationResult(
            measure_name=name.lower(),
            original_name=name,
            sql_expr=None,
            is_translatable=False,
            skip_reason=reason,
            dax_expression=dax,
            confidence="none",
            category="unassigned",
        )

    def test_prior_year_grouped_with_reason(self):
        y = self._emit(
            [self._u("NSR PY", "CALCULATE(SUM(t[nsr]), SAMEPERIODLASTYEAR(cal[d]))")]
        )
        assert "[prior-year time-intelligence]" in y
        assert "NSR PY" in y
        assert "not expressible in a static" in y

    def test_dynamic_selector_grouped(self):
        y = self._emit(
            [
                self._u(
                    "Mega", "var x=SELECTEDVALUE(m[k]) return SWITCH(TRUE(), x=1, [A])"
                )
            ]
        )
        assert "[dynamic KPI selector]" in y

    def test_display_artifact_grouped(self):
        y = self._emit([self._u("CF_vs_%_Color", "KBI_Display_calculate")])
        assert "[display artifact]" in y

    def test_complex_dax_bucket(self):
        y = self._emit([self._u("Weird", "SOMEFUNC(x, y, z)")])
        assert "needs manual translation" in y

    # ── Construct-specific guidance (Tier 3): honest unlock or honest skip ────

    def test_treatas_dispatch_grouped(self):
        y = self._emit(
            [self._u("KPI Dispatch", "CALCULATE([M], TREATAS({kbiName}, T[Name]))")]
        )
        assert "[disconnected-slicer dispatch (TREATAS)]" in y
        assert "display-layer" in y and "no source-view unlock" in y

    def test_lookupvalue_label_grouped(self):
        y = self._emit(
            [
                self._u(
                    "Title",
                    "LOOKUPVALUE(p[Parameter], p[Field], SELECTEDVALUE(p[Field]))",
                )
            ]
        )
        assert "[parameter/label lookup (LOOKUPVALUE)]" in y
        assert "join (RELATED)" in y

    def test_topn_grouped(self):
        y = self._emit(
            [
                self._u(
                    "TopPrice",
                    'CALCULATE(SELECTEDVALUE(P[Price]), TOPN(1, SUMMARIZE(P, P[Price], "c", COUNTROWS(P)), [c], DESC))',
                )
            ]
        )
        # SUMMARIZE also present, but TOPN guidance is what a reviewer needs first
        assert "[top-N row selection (TOPN)]" in y
        assert "ROW_NUMBER" in y

    def test_allexcept_fixed_lod_grouped(self):
        y = self._emit(
            [self._u("YearWeight", "CALCULATE(SUM(t[weight]), ALLEXCEPT(t, t[Year]))")]
        )
        assert "[fixed-LOD (ALLEXCEPT)]" in y
        assert "kept-column grain" in y

    def test_summarize_group_then_aggregate_grouped(self):
        y = self._emit(
            [
                self._u(
                    "MatContr",
                    "SUMX(SUMMARIZE(F, F[comp_code], F[material]), [x]*CALCULATE(SUM(F[s])))",
                )
            ]
        )
        assert "[group-then-aggregate (SUMMARIZE/CALCULATETABLE)]" in y
        assert "GROUP BY" in y and "identity dimension" in y
