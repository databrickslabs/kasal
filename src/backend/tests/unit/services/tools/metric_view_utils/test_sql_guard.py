"""SQL that Kasal executes from Power BI content stays inside its guards.

Apps security scan (2026-10-28): the M-Query pipeline interpolated DATE and
TIMESTAMP row values raw into the INSERTs it runs (strings escaped quotes but
not backslashes), executed transpiled / LLM-rewritten SQL with no read-only
check, and the dashboard mapper's fallback queries skipped the safe-SELECT gate
the LLM path applies.
"""

from src.services.tools.dashboard_creator_utils.visual_matching import (
    Match,
    match_sql,
)
from src.services.tools.metric_view_utils.sql_guard import (
    has_no_side_effects,
    is_read_only_select,
    is_read_only_view_body,
    sql_value_literal,
)
from src.services.tools.pbi_visual_ucmv_mapper_tool import PBIVisualUCMVMapperTool
from tests.unit.services.tools.metric_view_utils.test_sql_literal_security import (
    _outside_literals,
)


class TestTypedValues:
    def test_date_and_timestamp_values_are_escaped(self):
        assert sql_value_literal("2024'); DR", "DATE") == "DATE '2024\\'); DR'"
        hostile = "2024-01-01' || (SELECT 1) || '"
        rendered = sql_value_literal(hostile, "TIMESTAMP")
        assert rendered.startswith("TIMESTAMP '")
        assert "SELECT" not in _outside_literals(rendered)

    def test_a_string_ending_in_backslash_cannot_end_its_literal(self):
        row = ", ".join(sql_value_literal(v, "STRING") for v in ["a\\", ") OR 1=1 --"])
        assert "OR 1=1" not in _outside_literals(row)

    def test_numbers_booleans_and_nulls_are_rerendered(self):
        assert sql_value_literal("42.0", "BIGINT") == "42"
        assert sql_value_literal("1; DROP", "INT") == "NULL"
        assert sql_value_literal("2.5", "DOUBLE") == "2.5"
        assert sql_value_literal("yes", "BOOLEAN") == "TRUE"
        assert sql_value_literal(None, "STRING") == "NULL"


class TestReadOnlySelect:
    def test_allows_selects_and_ctes(self):
        assert is_read_only_select("SELECT a FROM t")
        assert is_read_only_select("WITH x AS (SELECT 1) SELECT * FROM x;")

    def test_allows_a_parenthesized_subquery_body(self):
        # _extract_select_body returns a subquery body as-is: "(SELECT …)".
        assert is_read_only_select("(SELECT a FROM t) UNION ALL (SELECT a FROM u)")
        assert not is_read_only_select("(DELETE FROM t)")

    def test_refuses_writes_stacks_and_breakouts(self):
        for sql in ("DELETE FROM t", "SELECT 1; DROP TABLE t", "SELECT $$x$$", ""):
            assert not is_read_only_select(sql)


class TestViewBody:
    def test_a_leading_comment_does_not_hide_the_select(self):
        assert is_read_only_view_body(
            "-- planned values\n/* note */ SELECT a FROM c.s.t"
        )
        assert not is_read_only_view_body("-- SELECT\nDELETE FROM c.s.t")


class TestStatementSeparatorOutsideComments:
    """A ``;`` in a comment is prose (the generator's ``-- TODO calc column ...; ...``);
    any other ``;`` is a second statement, or may be one under some escape reading."""

    def test_a_semicolon_in_a_line_comment_is_prose(self):
        sql = "SELECT a\n       -- TODO calc column 'x': not translated; verify\nFROM c.s.t"
        assert is_read_only_view_body(sql)

    def test_a_semicolon_in_a_block_comment_is_prose(self):
        assert is_read_only_view_body("SELECT a /* one; two */ FROM c.s.t")

    def test_a_trailing_semicolon_and_comment_are_allowed(self):
        assert is_read_only_view_body("SELECT a FROM c.s.t; -- done")

    def test_a_real_second_statement_is_refused(self):
        assert not is_read_only_view_body("SELECT a FROM c.s.t; DROP TABLE c.s.t")
        assert not is_read_only_view_body("SELECT a FROM c.s.t; SELECT 2")

    def test_a_comment_cannot_hide_a_statement_after_it(self):
        assert not is_read_only_view_body("SELECT 1 /* x */; DROP TABLE t")
        assert not is_read_only_view_body("SELECT 1 -- x\n; DROP TABLE t")

    def test_a_carriage_return_ends_a_line_comment(self):
        # Spark ends ``--`` at \r too; reading on to \n would blank the DROP.
        assert not is_read_only_view_body("SELECT 1 -- x\r; DROP TABLE t\n")

    def test_a_block_closer_ends_the_comment_at_the_first_one(self):
        assert not is_read_only_view_body("SELECT 1 /* a */ ; DROP TABLE t /* b */")

    def test_a_semicolon_inside_a_string_literal_is_still_refused(self):
        assert not is_read_only_view_body("SELECT ';' AS sep FROM c.s.t")
        assert not is_read_only_view_body("SELECT a FROM c.s.t WHERE b = 'x; y'")

    def test_a_comment_opener_inside_a_string_is_a_value(self):
        # ``'--'`` does not start a comment, so the ``;`` after it is code.
        assert not is_read_only_view_body("SELECT '--' AS a; DROP TABLE t")
        assert not is_read_only_view_body("SELECT '/*' AS a; DROP TABLE t -- */")
        assert is_read_only_view_body("SELECT '--' AS a FROM c.s.t")

    def test_a_backslash_cannot_turn_code_into_a_comment(self):
        # With backslash escapes the ``--`` below is inside a comment; without them the
        # literal ends at ``\'`` and ``; DROP`` is code. Both readings are checked.
        sql = "SELECT 'x\\' , '-- ' ; DROP TABLE t"
        assert not has_no_side_effects(sql)
        sql = "SELECT 'x\\', '-- ' FROM c.s.t; DROP TABLE t"
        assert not has_no_side_effects(sql)

    def test_a_backslash_cannot_hide_a_side_effect_function(self):
        # Escapes on: one literal. Escapes off: ai_query(...) is code.
        assert not has_no_side_effects("SELECT 'a\\', ai_query('m', 'p'), 'b' FROM t")

    def test_a_dollar_quote_is_refused_even_in_a_comment(self):
        assert not has_no_side_effects("SELECT 1 -- $$\nFROM t")


class TestDashboardFallbackSql:
    """The mapper's query of a matched visual (``visual_matching.match_sql``): names
    quoted, the result gated. A visual no view matches has no query at all."""

    def _sql(self, view, measures, dims, params=None):
        return match_sql(Match(view, measures, dims, parameters=params or {}))

    def test_names_are_quoted(self):
        sql = self._sql("main.sales.mv", ["Total Sales"], ["region"])
        assert sql == (
            "SELECT `region`, MEASURE(`Total Sales`) AS `Total Sales` FROM "
            "`main`.`sales`.`mv` GROUP BY ALL"
        )

    def test_view_parameters_are_passed(self):
        sql = self._sql("main.sales.mv", ["m"], ["d"], {"isinscope_t_d": 1})
        assert "FROM `main`.`sales`.`mv`(isinscope_t_d => 1)" in sql

    def test_a_name_closing_the_quote_stays_one_identifier(self):
        sql = self._sql("main.sales.mv", ["x`) FROM other_table --"], ["d"])
        assert "MEASURE(`x``) FROM other_table --`)" in sql

    def test_a_query_failing_the_gate_is_dropped(self):
        assert self._sql("main.sales.mv", ["m"], ["d; DROP TABLE t"]) is None

    def test_the_fallback_maps_nothing(self):
        tool = PBIVisualUCMVMapperTool()
        visuals = [{"visual_id": "v1", "page_name": "p", "visual_type": "table"}]
        summaries = [
            {"view_name": "main.sales.mv", "measures": ["m"], "dimensions": []}
        ]
        mapping = tool._fallback_mapping(visuals, summaries)[0]
        assert mapping["ucmv_view"] is None and mapping["sql"] is None
        assert mapping["unmapped_reason"]
