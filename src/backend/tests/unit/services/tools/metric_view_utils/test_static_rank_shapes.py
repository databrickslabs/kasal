"""The DAX shapes of a static rank (``static_rank_shapes.py``): every accepted form and every refusal."""

import pytest

from src.services.tools.metric_view_utils.static_rank_shapes import (
    flag,
    parse_rank,
    parse_reader,
)


def test_plain_rank_desc_skip():
    shape, reason = parse_rank("RANKX(ALL('Store'[Store]),[Net Sales],,DESC)")
    assert reason == ""
    assert shape.measure == "Net Sales"
    assert shape.dimension.table == "Store" and shape.dimension.column == "Store"
    assert shape.descending and not shape.dense and shape.scope is None


def test_whole_table_and_dense_asc():
    shape, _ = parse_rank("RANKX(ALL('Store'),[Net Sales],,ASC,DENSE)")
    assert shape.dimension.column is None
    assert not shape.descending and shape.dense


def test_default_order_and_ties_are_desc_skip():
    shape, _ = parse_rank("RANKX(ALL(Store[Store]),[Returns])")
    assert shape.descending and not shape.dense


def test_switch_takes_the_finest_branch_and_counts_the_others():
    dax = (
        "SWITCH( TRUE(), ISINSCOPE('Product'[Product]), RANKX(ALL('Product'[Product]),[Net Sales],,DESC), "
        "ISINSCOPE('Product'[Segment]), RANKX(ALL('Product'[Segment]),[Net Sales],,DESC), "
        "RANKX(ALL('Product'[Category]),[Net Sales],,DESC) )"
    )
    shape, reason = parse_rank(dax)
    assert reason == ""
    assert shape.dimension.column == "Product"
    assert shape.scope == "Product"
    assert shape.other_branches == 3  # two more ISINSCOPE pairs and the default


@pytest.mark.parametrize(
    "dax, fragment",
    [
        ("RANKX(ALLSELECTED('Store'[Store]),[Net Sales])", "ALLSELECTED"),
        ("RANKX(ALL('Store'[Store]),[Net Sales]+1)", "expression, not a measure"),
        ("RANKX(ALL('Store'[Store]),[Net Sales],5)", "value argument"),
        ("RANKX(ALL('Store'[Store]),[Net Sales],,UP)", "order"),
        ("RANKX(ALL('Store'[Store]),[Net Sales],,DESC,TIES)", "tie rule"),
        ("RANKX(Store,[Net Sales])", "not ALL"),
        ("1 + RANKX(ALL('Store'[Store]),[Net Sales])", "larger expression"),
        ("SWITCH(SELECTEDVALUE(X[Y]), 1, RANKX(ALL('Store'[Store]),[Net Sales]))", "condition other than TRUE"),
    ],
)
def test_refused_rank_forms_name_the_reason(dax, fragment):
    shape, reason = parse_rank(dax)
    assert shape is None
    assert fragment in reason


@pytest.mark.parametrize(
    "dax, operator, number, measure",
    [
        ("IF([Product Top N]<4,[Net Sales],0)", "<", 4, "Net Sales"),
        ("IF([Product Top N]>3,[Net Sales],0)", ">", 3, "Net Sales"),
        ("IF([Store Top N]<4,[Net Sales],BLANK())", "<", 4, "Net Sales"),
        # the measure in the false branch: the condition is negated
        ("IF([Store Top N]<=3,0,[Net Sales])", ">", 3, "Net Sales"),
    ],
)
def test_if_readers(dax, operator, number, measure):
    reader, reason = parse_reader(dax)
    assert reason == ""
    assert reader.operator == operator
    assert reader.number == number
    assert reader.measure == measure
    assert reader.dimension is None and not reader.all_members


def test_calculate_filter_reader_over_all_is_flagged():
    reader, reason = parse_reader("CALCULATE([Net Sales], FILTER(ALL('Product'[Product]), [Top N] <= 3))")
    assert reason == ""
    assert reader.dimension.table == "Product"
    assert reader.all_members is True


def test_sumx_values_reader():
    reader, reason = parse_reader("SUMX(FILTER(VALUES('Store'[Store]), [Top N] <= 2), [Net Sales])")
    assert reason == ""
    assert reader.dimension.column == "Store"
    assert reader.operator == "<=" and reader.number == 2
    assert reader.all_members is False


def test_if_of_two_measures_is_refused():
    reader, reason = parse_reader("IF([Top N]<4,[Net Sales],[Returns])")
    assert reader is None and "two measures" in reason


def test_a_dax_that_reads_no_rank_is_not_a_reader():
    assert parse_reader("[Net Sales] - [Returns]") == (None, "")


@pytest.mark.parametrize("raw, expected", [(None, False), (True, True), ("true", True), ("0", False), ("off", False), ("", False)])
def test_flag_reads_booleans_and_text(raw, expected):
    assert flag(raw) is expected


def test_flag_refuses_other_values():
    with pytest.raises(ValueError):
        flag("maybe")


@pytest.mark.parametrize(
    ("dax", "zero"),
    [
        ("IF([Top N]<4,[Net Sales],0)", True),
        ("IF([Top N]<=3,0,[Net Sales])", True),
        ("IF([Top N]<4,[Net Sales],BLANK())", False),
        ("IF([Top N]<4,[Net Sales])", False),
    ],
)
def test_only_a_written_zero_makes_the_other_branch_zero(dax: str, zero: bool) -> None:
    """BLANK() and an omitted third argument stay blank, so the view's NULL is already right."""
    reader, reason = parse_reader(dax)
    assert reader is not None, reason
    assert reader.otherwise_zero is zero

