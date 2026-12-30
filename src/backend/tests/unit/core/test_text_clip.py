"""Shortened text says so, and several texts share a budget fairly."""

from src.core.text_clip import clip, fair_shares, overlapping_parts


def test_text_that_fits_is_unchanged():
    assert clip("abc", 3) == "abc"


def test_a_cut_names_both_sizes():
    clipped = clip("a" * 5_000, 1_000)
    assert clipped.startswith("a" * 1_000 + "\n\n[Shortened:")
    assert "first 1,000 of 5,000 characters" in clipped


def test_everything_fits_when_the_total_does():
    assert fair_shares([10, 20, 30], 60) == [10, 20, 30]


def test_what_a_small_text_leaves_goes_to_the_large_ones():
    assert fair_shares([1_000, 10, 1_000], 110) == [50, 10, 50]


def test_the_shares_never_pass_the_total():
    assert sum(fair_shares([7, 7, 7], 10)) <= 10
    assert fair_shares([5], -1) == [0]
    assert fair_shares([], 10) == []


def test_parts_cover_everything_and_overlap():
    assert overlapping_parts("abcdefghij", 4, 1) == ["abcd", "defg", "ghij"]
    assert overlapping_parts("abc", 4, 1) == ["abc"]


def test_a_sentence_on_a_boundary_is_whole_in_one_part():
    text = "x" * 95 + "SECRET" + "x" * 95
    assert any("SECRET" in part for part in overlapping_parts(text, 100, 10))
