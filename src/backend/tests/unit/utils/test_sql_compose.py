"""Tests for src.utils.sql_compose: typed SQL composition, one renderer per dialect."""

import pytest

from src.utils.sql_compose import SQL, AuthoredSQL, Composed, Identifier, Literal


class TestFormat:
    def test_named_and_positional_fields_take_composables(self):
        stmt = SQL("SELECT {cols} FROM {} WHERE id = :id").format(
            Identifier("memories"),
            cols=SQL(", ").join([Identifier("a"), Identifier("b")]),
        )
        assert stmt.render("postgresql") == "SELECT a, b FROM memories WHERE id = :id"

    def test_a_plain_string_is_refused(self):
        with pytest.raises(TypeError, match="not a Composable"):
            SQL("SELECT * FROM {t}").format(t="memories; DROP TABLE x")

    def test_doubled_braces_stay_literal(self):
        stmt = SQL("DEFAULT '{{}}'::jsonb, {col}").format(col=Identifier("meta"))
        assert stmt.render("postgresql") == "DEFAULT '{}'::jsonb, meta"

    def test_numbered_fields(self):
        stmt = SQL("{0} = {1} OR {1} = {0}").format(Identifier("a"), Identifier("b"))
        assert stmt.render("sqlite") == "a = b OR b = a"

    def test_missing_part_and_spec_are_errors(self):
        with pytest.raises(KeyError):
            SQL("{missing}").format()
        with pytest.raises(IndexError):
            SQL("{} {}").format(Identifier("a"))
        with pytest.raises(ValueError, match="not supported"):
            SQL("{x:>10}").format(x=Identifier("a"))
        with pytest.raises(ValueError, match="not supported"):
            SQL("{x!r}").format(x=Identifier("a"))

    def test_sql_takes_only_str(self):
        with pytest.raises(TypeError):
            SQL(42)  # type: ignore[arg-type]


class TestIdentifier:
    def test_a_plain_name_is_written_bare_in_every_dialect(self):
        for dialect in ("postgresql", "sqlite", "databricks"):
            assert Identifier("crew_id").render(dialect) == "crew_id"

    def test_an_unsafe_name_is_quoted_and_escaped(self):
        name = 'x"; DROP TABLE y; --'
        assert Identifier(name).render("postgresql") == '"x""; DROP TABLE y; --"'
        assert Identifier("a`b c").render("databricks") == "`a``b c`"

    def test_dotted_names_quote_each_part_on_its_own(self):
        ident = Identifier("main", "my schema", "t")
        assert ident.render("databricks") == "main.`my schema`.t"
        assert ident.render("postgresql") == 'main."my schema".t'

    def test_quote_true_always_quotes(self):
        assert Identifier("group", quote=True).render("postgresql") == '"group"'
        assert Identifier("col", quote=True).render("databricks") == "`col`"

    def test_quote_false_is_strict(self):
        assert Identifier("ok_name", quote=False).render("sqlite") == "ok_name"
        with pytest.raises(ValueError):
            Identifier("not ok", quote=False)
        with pytest.raises(ValueError):
            Identifier("agents\n", quote=False)

    def test_empty_nul_and_missing_names_are_rejected(self):
        for bad in ("", "a\x00b"):
            with pytest.raises(ValueError):
                Identifier(bad)
        with pytest.raises(ValueError):
            Identifier()

    def test_unknown_dialect(self):
        with pytest.raises(ValueError, match="dialect"):
            Identifier("a").render("oracle")  # type: ignore[arg-type]


class TestLiteral:
    def test_scalars(self):
        assert Literal(None).render("databricks") == "NULL"
        assert Literal(True).render("databricks") == "TRUE"
        assert Literal(False).render("postgresql") == "FALSE"
        assert Literal(3).render("sqlite") == "3"
        assert Literal(2.5).render("databricks") == "2.5"

    def test_strings_escape_per_dialect(self):
        text = "it's a \\ path"
        assert Literal(text).render("postgresql") == "'it''s a \\ path'"
        assert Literal(text).render("sqlite") == "'it''s a \\ path'"
        # Databricks reads '' as two adjacent literals ('It''s' is "Its") and a
        # backslash as an escape, so both are written with a backslash.
        assert Literal(text).render("databricks") == "'it\\'s a \\\\ path'"

    def test_non_finite_nul_and_other_types_are_rejected(self):
        with pytest.raises(ValueError):
            Literal(float("nan"))
        with pytest.raises(ValueError):
            Literal("a\x00")
        with pytest.raises(TypeError):
            Literal([1, 2])  # type: ignore[arg-type]


class TestComposed:
    def test_concatenation_and_join(self):
        clause = SQL("a = :a") + SQL(" AND ") + SQL("b = :b")
        assert isinstance(clause, Composed)
        assert clause.render("sqlite") == "a = :a AND b = :b"
        joined = SQL(" AND ").join([SQL("x = 1"), SQL("y = 2")])
        assert joined.render("sqlite") == "x = 1 AND y = 2"

    def test_composed_parts_nest(self):
        inner = SQL("SELECT {c} FROM {t}").format(
            c=Identifier("v"), t=Identifier("s", "t")
        )
        outer = SQL("SELECT COUNT(*) FROM ({q}) AS sub").format(q=inner)
        assert (
            outer.render("databricks")
            == "SELECT COUNT(*) FROM (SELECT v FROM s.t) AS sub"
        )

    def test_join_refuses_strings(self):
        with pytest.raises(TypeError):
            SQL(", ").join(["a", "b"])  # type: ignore[list-item]

    def test_adding_a_string_is_not_supported(self):
        with pytest.raises(TypeError):
            SQL("a") + "b"  # type: ignore[operator]


class TestAuthoredSQL:
    def test_renders_the_authors_text_verbatim_in_every_dialect(self):
        text = "SELECT `a`, \"b\", 'c\\d' FROM t -- note"
        for dialect in ("postgresql", "sqlite", "databricks"):
            assert AuthoredSQL(text).render(dialect) == text

    def test_fills_a_field_that_refuses_a_plain_str(self):
        template = SQL("SELECT COUNT(*) AS n FROM (\n{body}\n)")
        with pytest.raises(TypeError):
            template.format(body="SELECT 1")
        statement = template.format(body=AuthoredSQL("SELECT 1"))
        assert (
            statement.render("databricks") == "SELECT COUNT(*) AS n FROM (\nSELECT 1\n)"
        )

    def test_refuses_non_text_and_nul(self):
        with pytest.raises(TypeError):
            AuthoredSQL(b"SELECT 1")  # type: ignore[arg-type]
        with pytest.raises(ValueError):
            AuthoredSQL("SELECT 1\x00")

    def test_rejects_an_unknown_dialect(self):
        with pytest.raises(ValueError):
            AuthoredSQL("SELECT 1").render("oracle")  # type: ignore[arg-type]
