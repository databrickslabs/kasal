"""Power Query steps are compiled to SQL only where the SQL holds the same rows; any other
step is refused by name. Made-up queries throughout."""

import pytest

from src.services.tools.metric_view_utils.m_exact_steps import (
    CompileContext,
    NotExact,
    Relation,
    RowLimit,
    compile_let,
    m_equal_sql,
    native_columns,
    row_limit_refusal,
)


def _ctx(parameters=None, external=None):
    def no_external(name):
        raise NotExact(f"{name} is not a query the model extract carries")

    return CompileContext(parameters=parameters or {}, external=external or no_external)


def _native(sql: str, steps: str = "", last: str = "Source") -> str:
    body = f'    Source = Value.NativeQuery(Conn, "{sql}", null, [EnableFolding=true])'
    if steps:
        body += ",\n" + steps
    return f"let\n{body}\nin\n    {last}"


class TestNativeColumns:
    def test_aliases_keep_their_case_and_a_qualified_column_its_name(self):
        sql = "SELECT t.period, SUM(t.amount) AS Amount, 'x' AS Origin FROM c.s.t t GROUP BY ALL"
        assert native_columns(sql) == ("period", "Amount", "Origin")

    def test_after_a_with_block_the_final_select_counts(self):
        sql = "WITH a AS (SELECT x, y FROM c.s.t) SELECT x AS Key, SUM(y) AS Total FROM a GROUP BY ALL"
        assert native_columns(sql) == ("Key", "Total")

    def test_star_except_over_a_subquery_reads_the_subquery(self):
        sql = (
            "-- the open lines\nselect * EXCEPT(flag) From (SELECT region, flag, "
            "SUM(v) AS v FROM c.s.t GROUP BY ALL) where flag = 0"
        )
        assert native_columns(sql) == ("region", "v")

    def test_an_unnamed_expression_makes_the_columns_unknown(self):
        assert native_columns("SELECT a, b + 1 FROM c.s.t") is None


class TestMEquality:
    def test_text_compares_only_with_a_text_column_and_never_casts_the_literal(self):
        sql = m_equal_sql("code", "text", "0000")
        assert "typeof(`code`) = 'string'" in sql
        assert "CAST(`code` AS STRING) = '0000'" in sql
        assert sql.startswith("COALESCE(")  # never NULL: M's <> keeps a null row

    def test_number_compares_only_with_a_numeric_column(self):
        sql = m_equal_sql("flag", "number", "0")
        assert "RLIKE" in sql and "CAST(`flag` AS DOUBLE) = 0" in sql

    def test_null_is_is_null(self):
        assert m_equal_sql("code", "null", None) == "(`code` IS NULL)"


class TestSteps:
    def test_a_row_limit_parameter_that_is_null_reads_every_row_and_says_so(self):
        m = _native(
            "SELECT a, b FROM c.s.t",
            '    #"Kept First Rows" = Table.FirstN(Source, RowLimit),\n'
            '    Result = if RowLimit > 0 then #"Kept First Rows" else Source',
            "Result",
        )
        ctx = _ctx({"RowLimit": None})
        rel = compile_let(m, ctx)
        assert rel.sql == "SELECT a, b FROM c.s.t"
        assert "RowLimit is null" in ctx.notes[0]

    def test_a_positive_row_limit_reads_all_rows_and_is_recorded(self):
        m = _native(
            "SELECT a FROM c.s.t",
            "    Kept = Table.FirstN(Source, RowLimit),\n"
            "    Result = if RowLimit > 0 then Kept else Source",
            "Result",
        )
        ctx = _ctx({"RowLimit": 100.0})
        rel = compile_let(m, ctx)
        # All rows, no LIMIT: M's row order is not defined for a SQL source.
        assert rel.sql == "SELECT a FROM c.s.t"
        assert ctx.row_limits == [RowLimit("Kept", "RowLimit", 100.0)]
        assert row_limit_refusal(ctx.row_limits[0]) == (
            "step 'Kept' (Table.FirstN) keeps only the rows that come first (RowLimit = 100)"
        )

    @pytest.mark.parametrize(
        "count, params",
        [("10", {}), ("RowLimit", {"RowLimit": None}), ("RowLimit", {"RowLimit": 0.0}), ("Other", {})],
    )
    def test_a_first_n_by_a_literal_or_an_unset_parameter_is_refused(self, count, params):
        m = _native("SELECT a FROM c.s.t", f"    Kept = Table.FirstN(Source, {count})", "Kept")
        with pytest.raises(NotExact, match="Table.FirstN"):
            compile_let(m, _ctx(params))

    def test_select_rows_each_true_is_the_identity_and_a_condition_is_a_where(self):
        m = _native(
            "SELECT region, flag FROM c.s.t",
            "    All = Table.SelectRows(Source, each true),\n"
            '    Kept = Table.SelectRows(All, each ([region] <> "XX" and [flag] = 0))',
            "Kept",
        )
        rel = compile_let(m, _ctx())
        assert rel.columns == ("region", "flag")
        assert "WHERE ((NOT COALESCE(typeof(`region`) = 'string'" in rel.sql
        assert "CAST(`flag` AS DOUBLE) = 0" in rel.sql

    def test_constant_column_rename_replace_and_select(self):
        m = _native(
            "SELECT Kbi, region, amount FROM c.s.t",
            '    Added = Table.AddColumn(Source, "Origin", each "plan"),\n'
            '    Renamed = Table.RenameColumns(Added, {{"Kbi", "line"}}),\n'
            '    Replaced = Table.ReplaceValue(Renamed, "C", "", Replacer.ReplaceText, {"region"}),\n'
            '    Kept = Table.SelectColumns(Replaced, {"line", "region", "amount", "Origin"})',
            "Kept",
        )
        rel = compile_let(m, _ctx())
        assert rel.columns == ("line", "region", "amount", "Origin")
        assert "'plan' AS `Origin`" in rel.sql
        assert "`Kbi` AS `line`" in rel.sql
        assert "replace(`region`, 'C', '') AS `region`" in rel.sql

    def test_unpivot_other_columns_is_unpivot_excluding_nulls(self):
        m = _native(
            "SELECT period, SUM(a) AS Goods, SUM(b) AS Services FROM c.s.t GROUP BY ALL",
            '    Unpivoted = Table.UnpivotOtherColumns(Source, {"period"}, "line", "amount")',
            "Unpivoted",
        )
        rel = compile_let(m, _ctx())
        assert rel.columns == ("period", "line", "amount")
        assert (
            "UNPIVOT EXCLUDE NULLS (`amount` FOR `line` IN (`Goods`, `Services`))"
            in rel.sql
        )

    def test_a_computed_column_is_refused_by_name(self):
        m = _native(
            "SELECT a FROM c.s.t",
            '    Added = Table.AddColumn(Source, "b", each [a] * 2)',
            "Added",
        )
        with pytest.raises(NotExact, match="'Added'.*computed column"):
            compile_let(m, _ctx())

    def test_a_step_with_no_sql_equivalent_is_refused_by_name(self):
        m = _native(
            "SELECT a FROM c.s.t",
            "    Grouped = Table.Group(Source, {}, {})",
            "Grouped",
        )
        with pytest.raises(NotExact, match="'Grouped' \\(Table.Group\\)"):
            compile_let(m, _ctx())

    def test_a_native_query_with_an_unknown_parameter_is_refused(self):
        m = 'let Source = Value.NativeQuery(Conn, "SELECT a FROM c.s.t WHERE v = \'" & Version & "\'", null) in Source'
        with pytest.raises(NotExact, match="Version"):
            compile_let(m, _ctx())
        rel = compile_let(m, _ctx({"Version": "V1"}))
        assert rel.sql == "SELECT a FROM c.s.t WHERE v = 'V1'"

    def test_a_reference_to_another_query_goes_to_the_resolver(self):
        other = Relation("SELECT a FROM c.s.t", ("a",))
        m = 'let Source = Other, Kept = Table.SelectRows(Source, each [a] = "x") in Kept'
        rel = compile_let(m, _ctx(external=lambda name: other))
        assert "FROM (\nSELECT a FROM c.s.t\n)" in rel.sql


class TestCombine:
    def test_members_are_projected_onto_the_union_of_their_columns(self):
        members = {
            "First": Relation("SELECT a, b FROM c.s.one", ("a", "b")),
            "Second": Relation("SELECT a, c FROM c.s.two", ("a", "c")),
        }
        m = 'let Source = Table.Combine({First, #"Second"}) in Source'
        rel = compile_let(m, _ctx(external=members.__getitem__))
        assert rel.columns == ("a", "b", "c")
        first, second = rel.sql.split("\nUNION ALL\n")
        assert "NULL AS `c`" in first and "`b` AS `b`" in first
        assert "NULL AS `b`" in second and "`c` AS `c`" in second

    def test_a_member_that_is_not_reproduced_names_the_member(self):
        def external(name):
            if name == "Bad":
                raise NotExact("step 'Grouped' (Table.Group) is not reproduced")
            return Relation("SELECT a FROM c.s.t", ("a",))

        m = "let Source = Table.Combine({Good, Bad}) in Source"
        with pytest.raises(NotExact, match="member Bad: step 'Grouped'"):
            compile_let(m, _ctx(external=external))
