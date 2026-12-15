"""Visual titles from the report definition: PBIR (visual.json) and PBIR-Legacy (report.json).

The shapes follow the PBIR visual container schema (``visualConfiguration`` /
``visualContainerObjects`` -> ``title`` -> ``properties``) and the literal expression form
(``expr.Literal.Value``, strings single-quoted). Legacy visuals keep the same objects under
``singleVisual.vcObjects`` of their ``config``.
"""

from src.services.powerbi.visual_titles import (
    auto_title,
    explicit_title,
    resolve_title,
)


def _literal(value):
    return {"expr": {"Literal": {"Value": value}}}


def _pbir(show=None, text=None):
    props = {}
    if show is not None:
        props["show"] = _literal("true" if show else "false")
    if text is not None:
        props["text"] = _literal(f"'{text}'")
    return {"visual": {"visualContainerObjects": {"title": [{"properties": props}]}}}


def _legacy(show=None, text=None):
    props = {}
    if show is not None:
        props["show"] = _literal("true" if show else "false")
    if text is not None:
        props["text"] = _literal(f"'{text}'")
    return {"singleVisual": {"vcObjects": {"title": [{"properties": props}]}}}


def test_pbir_explicit_title_is_read_from_the_literal():
    title = explicit_title(_pbir(show=True, text="Sales by region"))
    assert (title.text, title.shown, title.source) == (
        "Sales by region",
        True,
        "explicit",
    )


def test_pbir_title_switched_off_has_no_title_even_with_text():
    title = resolve_title(_pbir(show=False, text="Hidden"), ["Sales"], ["Store.region"])
    assert (title.text, title.shown, title.source) == ("", False, "hidden")


def test_pbir_without_a_title_object_falls_back_to_the_automatic_title():
    title = resolve_title({"visual": {}}, ["Sales Amount"], ["Store.region"])
    assert (title.text, title.shown, title.source) == (
        "Sales Amount by region",
        True,
        "auto",
    )


def test_legacy_report_json_title_shape_is_read():
    # the legacy config carries the object under singleVisual.vcObjects
    title = explicit_title(_legacy(show=True, text="Year trend"))
    assert (title.text, title.shown) == ("Year trend", True)
    hidden = explicit_title(_legacy(show=False))
    assert (hidden.text, hidden.shown, hidden.source) == ("", False, "hidden")


def test_legacy_visual_without_title_uses_the_automatic_title():
    title = resolve_title(_legacy(show=True), ["Returned Units"], ["Product.category"])
    assert (title.text, title.source) == ("Returned Units by category", "auto")


def test_a_title_with_empty_text_is_not_an_explicit_title():
    title = resolve_title(_pbir(show=True, text=""), ["Sales"], [])
    assert title.source == "auto"
    assert title.text == "Sales"


def test_apostrophes_inside_a_quoted_title_are_undoubled():
    title = explicit_title(_pbir(show=True, text="Bob''s sales"))
    assert title.text == "Bob's sales"


def test_no_fields_and_no_title_leaves_the_text_empty_for_the_caller():
    title = resolve_title({}, [], [])
    assert (title.text, title.shown, title.source) == ("", True, "none")


def test_automatic_title_joins_measures_and_names_the_first_column():
    assert auto_title(["Sales Amount"], []) == "Sales Amount"
    assert auto_title(["Sales Amount", "Gross Margin"], ["Calendar.year"]) == (
        "Sales Amount and Gross Margin by year"
    )
    assert auto_title([], ["Product.category", "Product.name"]) == "category, name"


def test_three_measures_are_listed_with_commas_and_a_final_and():
    from src.services.powerbi.visual_titles import auto_title

    assert (
        auto_title(["Sales Amount", "Units Sold", "Gross Margin"], ["Product.product_name"])
        == "Sales Amount, Units Sold and Gross Margin by product_name"
    )
