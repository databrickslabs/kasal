"""The Markdown the measure conversion tool returns."""

from src.services.tools.measure_conversion_utils import (
    ConversionSummary,
    conversion_header,
    format_dax_measures,
    untranslated_sql,
)


def test_a_complete_conversion_says_how_many_measures_and_from_where():
    header = conversion_header(ConversionSummary("powerbi", "uc_metrics", 3, "m1"))
    assert header == (
        "# Power BI Measures → UC Metrics\n\n"
        "Converted 3 measures from Power BI source 'm1'\n\n"
    )


def test_a_partial_conversion_lists_its_gaps():
    gaps = [{"name": "avg_price", "reason": "unsupported DAX"}]
    header = conversion_header(ConversionSummary("powerbi", "sql", 2, "m1", gaps))
    assert header == (
        "# Power BI Measures → SQL\n\n"
        "**Partial conversion:** 1 of 2 measures from Power BI source 'm1' were "
        "translated. 1 gap(s) have no SQL and need a manual translation:\n"
        "- avg_price: unsupported DAX\n\n"
    )


def test_unknown_sources_and_formats_keep_their_names():
    header = conversion_header(ConversionSummary("looker", "lookml", 0, "s"))
    assert header.startswith("# looker Measures → lookml\n\n")


def test_dax_measures_show_formula_and_only_real_descriptions():
    text = format_dax_measures(
        [
            {"name": "Total", "expression": "SUM(T[A])", "description": "All of A"},
            {"name": "Count", "expression": "COUNTROWS(T)", "description": ""},
        ]
    )
    assert text == (
        "## Total\n\n```dax\nTotal = \nSUM(T[A])\n```\n\n*All of A*\n\n"
        "## Count\n\n```dax\nCount = \nCOUNTROWS(T)\n```\n\n"
    )


def test_an_untranslated_measure_names_why():
    assert untranslated_sql("no rule") == (
        "-- GAP: not translated (no rule). No SQL emitted."
    )
    assert untranslated_sql(None) == (
        "-- GAP: not translated (no SQL produced). No SQL emitted."
    )
