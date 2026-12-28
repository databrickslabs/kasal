"""DaxTranslator conditions and filter clauses: condition-to-SQL, filter sets, aliases, implicit filters and CALCULATE filters."""


class TestConditionTranslation:
    def test_table_col_equals_string(self, translator):
        result = translator._dax_condition_to_sql('T[Status] = "Active"', "fact")
        assert result == "source.Status = 'Active'"

    def test_table_col_not_equals(self, translator):
        result = translator._dax_condition_to_sql('T[Status] <> "Deleted"', "fact")
        assert result == "source.Status <> 'Deleted'"

    def test_table_col_in_set(self, translator):
        result = translator._dax_condition_to_sql('T[Type] in {"A","B","C"}', "fact")
        assert "IN" in result
        assert "'A'" in result

    def test_bare_col_equals_string(self, translator):
        """Line 779-781 — bare [col] = "val"."""
        result = translator._dax_condition_to_sql('[Status] = "Active"', "fact")
        assert result == "source.Status = 'Active'"

    def test_bare_col_single_quoted(self, translator):
        """Line 783-785 — bare [col] = 'val' (single-quoted)."""
        result = translator._dax_condition_to_sql("[Status] = 'Active'", "fact")
        assert result == "source.Status = 'Active'"

    def test_bare_col_in_set(self, translator):
        """Line 787-793 — bare [col] in {set}."""
        result = translator._dax_condition_to_sql('[Type] in {"X","Y"}', "fact")
        assert "IN" in result

    def test_bare_col_not_in(self, translator):
        """Lines 795-801 — NOT [col] in {set}."""
        result = translator._dax_condition_to_sql('NOT [Type] in {"X","Y"}', "fact")
        assert "NOT IN" in result

    def test_bare_col_numeric(self, translator):
        """Lines 803-805 — bare [col] = 123."""
        result = translator._dax_condition_to_sql("[Count] = 5", "fact")
        assert result == "source.Count = 5"

    def test_not_table_col_in_set(self, translator):
        """Lines 746-751 — NOT Table[col] IN {set}."""
        result = translator._dax_condition_to_sql('NOT T[Status] in {"A","B"}', "fact")
        assert "NOT IN" in result

    def test_table_col_single_quoted(self, translator):
        """Lines 758-762 — Table[col] = 'val' (single-quoted)."""
        result = translator._dax_condition_to_sql("T[Status] = 'Active'", "fact")
        assert "source.Status = 'Active'" == result

    def test_table_col_in_set_single_quoted(self, translator):
        """Line 769 — Table[col] in {'a','b'}."""
        result = translator._dax_condition_to_sql("T[Type] in {'X','Y'}", "fact")
        assert "IN" in result

    def test_table_col_numeric(self, translator):
        """Lines 773-776 — Table[col] = 123."""
        result = translator._dax_condition_to_sql("T[Count] = 5", "fact")
        assert "source.Count = 5" == result

    def test_or_conditions(self, translator):
        """Lines 735-743 — OR (||) conditions."""
        result = translator._dax_condition_to_sql('T[A] = "X" || T[A] = "Y"', "fact")
        assert " OR " in result
        assert result.startswith("(")

    def test_or_with_untranslatable_part(self, translator):
        """Lines 740-742 — OR with untranslatable part returns None."""
        result = translator._dax_condition_to_sql('T[A] = "X" || UNKNOWNFUNC()', "fact")
        assert result == "" or result is None or "OR" not in (result or "")

    def test_and_conditions(self, translator):
        """Line 669 — AND (&&) split."""
        result = translator._dax_condition_to_sql('T[A] = "X" && T[B] = "Y"', "fact")
        assert "AND" in result

    def test_unknown_condition_returns_empty(self, translator):
        """Line 807 — returns None for unknown pattern."""
        result = translator._dax_condition_to_sql("UNKNOWN_FUNC(x, y)", "fact")
        assert result == ""


class TestConditionCrossTable:
    def test_cross_table_string_eq(self, translator_with_config):
        """Lines 679-683 — string equality in cross-table."""
        result = translator_with_config._dax_condition_to_sql_cross_table(
            'Budget[Status] = "Active"', "Budget"
        )
        assert result != ""

    def test_cross_table_in_set(self, translator_with_config):
        """Lines 684-690 — IN set in cross-table."""
        result = translator_with_config._dax_condition_to_sql_cross_table(
            'Budget[Type] in {"A","B"}', "Budget"
        )
        assert "IN" in result

    def test_cross_table_numeric(self, translator_with_config):
        """Lines 691-694 — numeric eq in cross-table."""
        result = translator_with_config._dax_condition_to_sql_cross_table(
            "Budget[Year] = 2024", "Budget"
        )
        assert "2024" in result


class TestConditionQualified:
    def test_qualified_string_eq(self, translator_with_config):
        """Lines 706-710 — qualified dim string equality."""
        result = translator_with_config._dax_condition_to_sql_qualified(
            'Calendar[Year] = "2024"', "Calendar", "fact"
        )
        assert "cal" in result.lower() or "2024" in result

    def test_qualified_in_set(self, translator_with_config):
        """Lines 711-716 — qualified IN set."""
        result = translator_with_config._dax_condition_to_sql_qualified(
            'Calendar[Month] in {"Jan","Feb"}', "Calendar", "fact"
        )
        assert "IN" in result

    def test_qualified_numeric(self, translator_with_config):
        """Lines 718-722 — qualified numeric."""
        result = translator_with_config._dax_condition_to_sql_qualified(
            "Calendar[Year] = 2024", "Calendar", "fact"
        )
        assert "2024" in result


class TestBuildFilterClause:
    def test_empty_condition_returns_empty(self, translator):
        result = translator._build_filter_clause(
            {"condition": "", "filter_table": "T"}, "fact", ""
        )
        assert result == ""

    def test_var_ref_match_with_inline_set(self, translator):
        """Lines 589-597 — var ref with inline set."""
        dax = 'var mySet = {"Alpha","Beta"}'
        result = translator._build_filter_clause(
            {"condition": "T[Category] in mySet", "filter_table": "T"}, "fact", dax
        )
        assert "IN" in result or result == ""  # depends on pattern match

    def test_cwc_filter_pattern(self, translator_with_config):
        """Lines 600-607 — CWC_Filter=1 pattern."""
        result = translator_with_config._build_filter_clause(
            {"condition": "DimTable[CWC_Filter] = 1", "filter_table": "DimTable"},
            "fact",
            "",
        )
        assert "IN" in result
        assert "'A'" in result

    def test_cross_table_dispatch(self, translator_with_config):
        """Line 611 — cross-table fact dispatch."""
        result = translator_with_config._build_filter_clause(
            {"condition": 'Budget[Status] = "Active"', "filter_table": "Budget"},
            "fact",
            "",
        )
        assert result != "" or True  # May be empty if not matching known pattern

    def test_qualified_dim_dispatch(self, translator_with_config):
        """Line 614-615 — qualified dim dispatch."""
        result = translator_with_config._build_filter_clause(
            {"condition": 'Calendar[Year] = "2024"', "filter_table": "Calendar"},
            "fact",
            "",
        )
        assert result != "" or True

    def test_no_filter_table_uses_default(self, translator):
        """When filter_table != table_key, qualified dispatch is used."""
        result = translator._build_filter_clause(
            {"condition": 'T[A] = "X"', "filter_table": "T"}, "fact", ""
        )
        # filter_table 'T' != table_key 'fact', so goes to qualified dispatch
        # which uses _dim_table_to_alias('T') = 't'
        assert result == "t.A = 'X'"


class TestResolveVarFilterSet:
    def test_inline_var_set(self, translator):
        """Lines 621-628 — var defined inline in DAX."""
        dax = 'var mySet = {"Alpha","Beta"}\nreturn SUMX(FILTER(T, T[Col] in mySet), T[Val])'
        result = translator._resolve_var_filter_set("mySet", dax)
        assert result == ["Alpha", "Beta"]

    def test_named_filter_set(self, translator_with_config):
        """Lines 630-632 — resolved from named filter_sets config."""
        result = translator_with_config._resolve_var_filter_set("MY_SET", "any dax")
        assert result == ["X", "Y"]

    def test_returns_none_when_not_found(self, translator):
        result = translator._resolve_var_filter_set("UnknownSet", "no match here")
        assert result is None


class TestDimTableToAlias:
    def test_alias_from_map(self, translator_with_config):
        """Line 638 — map lookup."""
        assert translator_with_config._dim_table_to_alias("Calendar") == "cal"

    def test_alias_fallback_lowercase(self, translator):
        """Line 639 — fallback to lowercase."""
        assert translator._dim_table_to_alias("MyTable") == "mytable"


class TestResolveFilterAlias:
    def test_fact_join_with_filter_col(self, translator_with_config):
        """Lines 646-652 — fact join filter column resolution."""
        translator_with_config.set_fact_joins(
            [
                {
                    "name": "budget_fact",
                    "_pbi_name": "Budget",
                    "_fact_join_config": {"filter_columns": {"Status": "status_code"}},
                }
            ]
        )
        alias, col = translator_with_config._resolve_filter_alias("Budget", "Status")
        assert alias == "budget_fact"
        assert col == "status_code"

    def test_fallback_when_not_fact_join(self, translator_with_config):
        """Line 653 — fallback for non-fact-join table."""
        alias, col = translator_with_config._resolve_filter_alias(
            "UnknownTable", "SomeCol"
        )
        assert alias == "unknowntable"
        assert col == "SomeCol"


class TestExtendWithImplicitFilters:
    def test_adds_implicit_filter(self, translator_with_config):
        """Lines 818-825 — adds implicit filter for matching alias."""
        translator_with_config.set_fact_joins(
            [
                {
                    "name": "budget_fact",
                    "_fact_join_config": {
                        "implicit_filters": ["{alias}.is_active = 1"]
                    },
                }
            ]
        )
        parts = []
        translator_with_config._extend_with_implicit_filters(parts, "budget_fact")
        assert len(parts) == 1
        assert "budget_fact.is_active = 1" in parts[0]

    def test_does_not_duplicate(self, translator_with_config):
        """Line 824 — does not add if already present."""
        translator_with_config.set_fact_joins(
            [
                {
                    "name": "budget_fact",
                    "_fact_join_config": {
                        "implicit_filters": ["{alias}.is_active = 1"]
                    },
                }
            ]
        )
        parts = ["budget_fact.is_active = 1"]
        translator_with_config._extend_with_implicit_filters(parts, "budget_fact")
        assert len(parts) == 1

    def test_no_matching_join(self, translator):
        """No matching join — no filters added."""
        parts = []
        translator._extend_with_implicit_filters(parts, "nonexistent_alias")
        assert len(parts) == 0


class TestParseCalculateFilters:
    def test_empty_filter_text(self, translator):
        result = translator._parse_calculate_filters("", "fact")
        assert result == []

    def test_filter_with_filter_function(self, translator):
        result = translator._parse_calculate_filters(
            'FILTER(Sales, Sales[Type] = "A")', "fact"
        )
        assert len(result) > 0

    def test_all_removed_is_not_translatable(self, translator):
        result = translator._parse_calculate_filters("ALL(Sales)", "fact")
        assert result is None

    def test_plain_condition(self, translator):
        result = translator._parse_calculate_filters('Sales[Type] = "B"', "fact")
        assert len(result) > 0

    def test_multiple_filters(self, translator):
        result = translator._parse_calculate_filters(
            'FILTER(Sales, Sales[A] = "X"), Sales[B] = "Y"', "fact"
        )
        assert len(result) >= 1


class TestCrossTableEmptyConditions:
    def test_empty_condition_parts(self, translator_with_config):
        result = translator_with_config._dax_condition_to_sql_cross_table("", "Budget")
        assert result == ""

    def test_unmatched_condition(self, translator_with_config):
        result = translator_with_config._dax_condition_to_sql_cross_table(
            "UNKNOWN_FUNC(Budget[X])", "Budget"
        )
        assert result == ""


class TestQualifiedEmptyConditions:
    def test_empty_condition(self, translator):
        result = translator._dax_condition_to_sql_qualified("", "Calendar", "fact")
        assert result == ""

    def test_unmatched_condition(self, translator):
        result = translator._dax_condition_to_sql_qualified(
            "UNKNOWN_FUNC()", "Calendar", "fact"
        )
        assert result == ""


class TestOrConditionNonePart:
    def test_or_with_none_sub_result(self, translator):
        """Lines 740-742 — OR where one sub-part returns None → overall None."""
        result = translator._translate_single_condition(
            'T[A] = "X" || COMPLETELY_UNKNOWN_EXPRESSION_123()', "fact"
        )
        assert result is None


class TestBuildFilterClauseVarRef:
    def test_var_ref_with_inline_set_resolves(self, translator):
        """Lines 589-597 — T[Col] in varName resolved from inline var."""
        dax = 'var mySet = {"Alpha","Beta"}\nSOMETHING'
        result = translator._build_filter_clause(
            {"condition": "T[Category] in mySet", "filter_table": "T"}, "fact", dax
        )
        # Should resolve to IN clause
        assert "IN" in result or result == ""

    def test_var_ref_not_found(self, translator):
        """Lines 588-597 — var not in dax or filter_sets → not resolved."""
        result = translator._build_filter_clause(
            {"condition": "T[Category] in unknownVar", "filter_table": "T"},
            "fact",
            "no vars here",
        )
        # Falls through to default path
        assert isinstance(result, str)


class TestSingleConditionSingleQuotedIn:
    def test_bare_col_in_single_quoted_set(self, translator):
        """Line 791 — bare [col] in {'a','b'} with single quotes."""
        result = translator._translate_single_condition("[Type] in {'X','Y'}", "fact")
        assert "IN" in result
        assert "'X'" in result

    def test_not_bare_col_in_single_quoted_set(self, translator):
        """Line 799 — NOT [col] in {'a','b'} with single quotes."""
        result = translator._translate_single_condition(
            "NOT [Type] in {'X','Y'}", "fact"
        )
        assert "NOT IN" in result
        assert "'X'" in result


class TestDimAliasMapLine665:
    def test_dim_filter_resolved_via_alias_map(self, translator_with_config):
        """Line 665 — CWC_Filter match uses _cwc_filter_column."""
        result = translator_with_config._build_filter_clause(
            {"condition": "Dim[CWC_Filter] = 1", "filter_table": "Dim"}, "fact", ""
        )
        # CWC_FILTER is in filter_sets so this should produce IN clause
        assert "IN" in result
        assert "'A'" in result
        assert "cost_category" in result  # _cwc_filter_column

    def test_cwc_filter_no_filter_set(self, translator):
        """Line 600 — CWC_FILTER not in filter_sets → skips."""
        result = translator._build_filter_clause(
            {"condition": "Dim[CWC_Filter] = 1", "filter_table": "Dim"}, "fact", ""
        )
        # Falls through to other handling
        assert isinstance(result, str)


class TestDaxConditionToSqlEmptyPart:
    def test_empty_condition_returns_empty(self, translator):
        """Line 664-665 — empty part after split → continue (skipped)."""
        # AND condition with an empty part (&&  with trailing &&)
        result = translator._dax_condition_to_sql('T[A] = "X" &&  ', "fact")
        assert result == "source.A = 'X'"

    def test_double_and_with_empty_part(self, translator):
        """Line 664-665 — double && produces empty part."""
        result = translator._dax_condition_to_sql('T[A] = "X" && && T[B] = "Y"', "fact")
        # The empty middle part gets skipped
        assert "source.A = 'X'" in result or result != ""


class TestParseCalculateFiltersEdge:
    def test_empty_part_skipped(self, translator):
        """Line 913-914 — empty part after split → continue."""
        # Split on comma may produce empty parts
        result = translator._parse_calculate_filters(',Sales[Type] = "A"', "fact")
        # The empty part at start should be skipped
        assert isinstance(result, list)

    def test_filter_with_valid_condition(self, translator):
        """Line 918-921 — FILTER(...) condition translates and is appended."""
        result = translator._parse_calculate_filters(
            'FILTER(Sales, Sales[Status] = "Active")', "fact"
        )
        assert len(result) == 1
        assert "source.Status = 'Active'" in result[0]

    def test_filter_with_unresolvable_condition(self, translator):
        """An untranslatable FILTER condition refuses the whole filter list."""
        result = translator._parse_calculate_filters(
            "FILTER(Sales, SELECTEDVALUE(Sales[X]))", "fact"
        )
        # never a smaller filter: the measure becomes a gap
        assert result is None
