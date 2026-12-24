"""The DAX token: its dictionary and JSON forms round-trip, and defaults fill the optional fields."""

from src.services.converters.formats.powerbi.dax_token import DaxToken


def test_a_token_round_trips_through_its_dictionary_form():
    token = DaxToken(
        type="column",
        value="Sales[Amount]",
        group=2,
        parent_group=1,
        sequence=7,
        group_type="comparison",
    )
    assert DaxToken.from_dict(token.to_dict()) == token


def test_a_token_round_trips_through_its_json_form():
    import json

    token = DaxToken(type="operator", value="+", sequence=3)
    assert DaxToken.from_dict(json.loads(token.to_json())) == token


def test_optional_fields_default_when_absent():
    token = DaxToken.from_dict({"type": "function", "value": "SUM"})
    assert (token.group, token.parent_group, token.sequence, token.group_type) == (
        0,
        0,
        0,
        "",
    )
