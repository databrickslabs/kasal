"""How emit_yaml surfaces measure usage and the visual-usage suffixes."""

from src.services.tools.metric_view_utils.data_classes import (
    MetricViewSpec,
    TranslationResult,
)
from src.services.tools.metric_view_utils.yaml_emitter import emit_yaml


class TestMeasureUsageSurfacing:
    """referenced_by count surfaced in per-measure comments + sorted TODO block.

    Counts measure→measure references so reviewers prioritize high-impact gaps.
    """

    def _base(self, name, ref):
        return TranslationResult(
            measure_name=name,
            original_name=name,
            sql_expr=f"SUM(source.{name})",
            is_translatable=True,
            skip_reason="",
            dax_expression="",
            confidence="high",
            category="base",
            referenced_by=ref,
        )

    def test_comment_shows_count_when_referenced(self):
        spec = MetricViewSpec(
            fact_table_key="fact",
            source_table="cat.sch.tbl",
            view_name="v",
            comment="Test",
            joins=[],
            dimensions=[],
            measures=[self._base("epl", 1)],
            untranslatable=[],
        )
        yaml = emit_yaml(spec)
        assert "referenced by 1 measure" in yaml
        # singular, not "1 measures"
        assert "referenced by 1 measures" not in yaml

    def test_plural_wording(self):
        spec = MetricViewSpec(
            fact_table_key="fact",
            source_table="cat.sch.tbl",
            view_name="v",
            comment="Test",
            joins=[],
            dimensions=[],
            measures=[self._base("epl", 3)],
            untranslatable=[],
        )
        yaml = emit_yaml(spec)
        assert "referenced by 3 measures" in yaml

    def test_no_suffix_at_zero(self):
        spec = MetricViewSpec(
            fact_table_key="fact",
            source_table="cat.sch.tbl",
            view_name="v",
            comment="Test",
            joins=[],
            dimensions=[],
            measures=[self._base("epl", 0)],
            untranslatable=[],
        )
        yaml = emit_yaml(spec)
        assert "referenced by" not in yaml

    def test_untranslatable_block_sorted_desc_and_annotated(self):
        def _todo(name, ref):
            return TranslationResult(
                measure_name=name.lower(),
                original_name=name,
                sql_expr=None,
                is_translatable=False,
                skip_reason="TODO gap",
                dax_expression="SWITCH(...)",
                confidence="none",
                category="unassigned",
                referenced_by=ref,
            )

        spec = MetricViewSpec(
            fact_table_key="fact",
            source_table="cat.sch.tbl",
            view_name="v",
            comment="Test",
            joins=[],
            dimensions=[],
            measures=[self._base("anchor", 0)],
            untranslatable=[
                _todo("LowImpact", 1),
                _todo("HighImpact", 9),
                _todo("MidImpact", 4),
            ],
        )
        yaml = emit_yaml(spec)
        # Annotated with counts
        assert "referenced by 9 measures" in yaml
        assert "referenced by 1 measure" in yaml
        # Sorted highest-first: HighImpact appears before MidImpact before LowImpact
        i_high = yaml.index("HighImpact")
        i_mid = yaml.index("MidImpact")
        i_low = yaml.index("LowImpact")
        assert i_high < i_mid < i_low


class TestVisualUsageSuffix:
    """The measure comment's "Used on" annotation carries HOW OFTEN (count),
    HOW (drawn/filter) and WHERE (page + visual type). The review UI's "Used on"
    column parses it back out, so the format is a contract."""

    @staticmethod
    def _suffix(used_in_visuals):
        from types import SimpleNamespace

        from src.services.tools.metric_view_utils.yaml_emitter import (
            _visual_usage_suffix,
        )

        return _visual_usage_suffix(SimpleNamespace(used_in_visuals=used_in_visuals))

    def test_empty_when_no_usage(self):
        assert self._suffix([]) == ""
        assert self._suffix(None) == ""

    def test_single_visual_carries_count_type_and_role(self):
        s = self._suffix(
            [{"page": "OTC Scorecard", "visual_type": "card", "role": "drawn"}]
        )
        assert s == " · Used on 1 visual: OTC Scorecard (card·drawn)"

    def test_counts_every_occurrence_and_dedupes_pages_with_multiple_types(self):
        # Three occurrences (HOW OFTEN=3) across two pages; the first page has
        # two visuals (×2) of two types collapsed with "/", the second a lone
        # visual (no ×1).
        s = self._suffix(
            [
                {"page": "OTC Scorecard", "visual_type": "card", "role": "drawn"},
                {"page": "OTC Scorecard", "visual_type": "tableEx", "role": "drawn"},
                {"page": "OTC NPS", "visual_type": "slicer", "role": "filter"},
            ]
        )
        assert s == (
            " · Used on 3 visuals: OTC Scorecard ×2 (card/tableEx·drawn), "
            "OTC NPS (slicer·filter)"
        )

    def test_all_occurrences_on_one_page_show_the_page_tally(self):
        # The confusing case from the field: 7 visuals, all on one page → the
        # page chip carries ×7 so the total and the single chip reconcile.
        s = self._suffix(
            [
                {"page": "OTC Scorecard", "visual_type": "pivotTable", "role": "filter"}
                for _ in range(6)
            ]
            + [
                {
                    "page": "OTC Scorecard",
                    "visual_type": "clusteredBarChart",
                    "role": "filter",
                }
            ]
        )
        assert s == (
            " · Used on 7 visuals: OTC Scorecard ×7 "
            "(pivotTable/clusteredBarChart·filter)"
        )

    def test_filter_only_page_is_marked_filter(self):
        s = self._suffix([{"page": "P", "visual_type": "slicer", "role": "filter"}])
        assert "(slicer·filter)" in s

    def test_caps_at_three_pages_then_plus_n_more(self):
        s = self._suffix(
            [
                {"page": f"Page {i}", "visual_type": "card", "role": "drawn"}
                for i in range(5)
            ]
        )
        assert "Used on 5 visuals:" in s
        assert "(+2 more)" in s
        # Only the first three pages are named explicitly.
        assert "Page 0" in s and "Page 2" in s and "Page 3" not in s

    def test_missing_type_still_emits_role(self):
        s = self._suffix([{"page": "P", "role": "drawn"}])
        assert s == " · Used on 1 visual: P (drawn)"


class TestIndirectVisualUsageSuffix:
    """The '· Indirectly used via [Parent] on: <pages>' clause — backtraced
    sub-KPI usage, kept separate from the direct 'Used on' suffix."""

    @staticmethod
    def _suffix(indirect):
        from types import SimpleNamespace

        from src.services.tools.metric_view_utils.yaml_emitter import (
            _indirect_visual_usage_suffix,
        )

        return _indirect_visual_usage_suffix(
            SimpleNamespace(indirect_visual_usage=indirect)
        )

    def test_empty(self):
        assert self._suffix([]) == ""
        assert self._suffix(None) == ""

    def test_single_via_lists_its_pages(self):
        s = self._suffix(
            [
                {"page": "OTC Scorecard", "via": "OTC Health Score", "role": "drawn"},
                {"page": "Exec Summary", "via": "OTC Health Score", "role": "drawn"},
            ]
        )
        assert (
            s
            == " · Indirectly used via [OTC Health Score] on: OTC Scorecard, Exec Summary"
        )

    def test_caps_parents_at_two_then_plus_more(self):
        s = self._suffix([{"page": "P", "via": f"KPI {i}"} for i in range(4)])
        assert "Indirectly used via [KPI 0]" in s
        assert "[KPI 1]" in s
        assert "[KPI 2]" not in s
        assert "(+2 more)" in s
