"""``spaceId`` / ``space_id``: the override first, then the base config."""

import logging

from src.services.tools.tool_factory_utils.config_aliases import pick_alias

NAMES = ("spaceId", "space_id")


def test_override_wins_over_base():
    found = pick_alias({"space_id": "o"}, {"spaceId": "b"}, NAMES)
    assert found == (True, "o")


def test_camel_case_before_snake_case():
    assert pick_alias({"space_id": "s", "spaceId": "c"}, {}, NAMES) == (True, "c")


def test_base_config_when_the_override_has_neither():
    assert pick_alias({"other": 1}, {"space_id": "b"}, NAMES) == (True, "b")
    assert pick_alias(None, {"spaceId": "b"}, NAMES) == (True, "b")


def test_a_key_set_to_none_is_found():
    assert pick_alias({"spaceId": None}, {"spaceId": "b"}, NAMES) == (True, None)


def test_not_found(caplog):
    with caplog.at_level(logging.WARNING):
        assert pick_alias(None, {"x": 1}, NAMES) == (False, None)
    assert "No spaceId or space_id found" in caplog.text


def test_a_secret_named_key_is_masked_in_the_log(caplog):
    with caplog.at_level(logging.INFO):
        found = pick_alias({"api_key": "sk-live-123"}, {}, ("api_key", "apiKey"))
    assert found == (True, "sk-live-123")
    assert "sk-live-123" not in caplog.text
